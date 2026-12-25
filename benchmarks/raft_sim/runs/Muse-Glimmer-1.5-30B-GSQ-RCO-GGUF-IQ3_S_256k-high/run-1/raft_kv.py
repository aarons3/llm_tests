"""Raft Consensus + MVCC Transactional Key-Value Store.

Stdlib only. Deterministic state machine: all apply() transitions depend
only on the Raft log (never on local now_ms), except volatile leader-only
lease deadlines which only trigger a replicated lease_expire log entry.
"""
from __future__ import annotations

import copy
import random
from typing import Any

from sim import DiskStorage, Message

HEARTBEAT_MS = 50
MIN_ELECTION_MS = 150
MAX_ELECTION_MS = 300
PREVOTE_MIN_CONTACT_MS = 150
TRANSFER_TIMEOUT_MS = 700


def _strict_eq(a: Any, b: Any) -> bool:
    if type(a) is not type(b):
        return False
    return a == b


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


class RaftKVNode:
    def __init__(self, node_id: str, cluster_members: list[str], storage: DiskStorage,
                 rng: random.Random, snapshot_threshold: int = 50) -> None:
        self.node_id = node_id
        self.storage = storage
        self.rng = rng
        self.snapshot_threshold = snapshot_threshold

        # Persistent
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[dict[str, Any]] = []  # entries after snapshot_index
        # Snapshot state
        self.snapshot_index = 0
        self.snapshot_term = 0
        self._snap_kv: dict[str, Any] = {}
        self._snap_revision = 0
        self._snap_leases: dict[str, Any] = {}  # lease_id -> {"ttl_ms":int,"keys":list}
        self._snap_dedup: dict[str, Any] = {}
        self._snap_members: list[str] = sorted(set(cluster_members))
        self._snap_joint_old: list[str] | None = None

        # Volatile state machine (applied)
        self.kv: dict[str, dict[str, Any]] = {}
        self.revision = 0
        self.leases: dict[str, dict[str, Any]] = {}  # lease_id -> {"ttl_ms":int,"keys":set}
        self.dedup: dict[str, Any] = {}

        # Volatile Raft
        self.role = "follower"
        self.leader_id: str | None = None
        self.commit_index = 0
        self.last_applied = 0
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.votes: set[str] = set()
        self.prevotes: set[str] = set()
        self.prevote_term: int | None = None
        self.committed_in_current_term = False

        self._initialized = False
        self.election_deadline: int | None = None
        self.next_heartbeat: int | None = None
        self.last_leader_contact: int | None = None

        self.pending: dict[str, dict[str, Any]] = {}          # generic mutating ops
        self.pending_reads: dict[str, dict[str, Any]] = {}    # read barriers
        self.pending_single_config: dict[str, dict[str, Any]] = {}
        self.pending_config_set: dict[str, dict[str, Any]] = {}
        self.responses: list[tuple[str, dict[str, Any]]] = []
        self.lease_deadlines: dict[str, int] = {}
        self.transfer_state: dict[str, Any] | None = None

        if storage.has_data():
            try:
                d = storage.read()
            except Exception:
                d = None
            if d:
                self.current_term = int(d.get("current_term", 0))
                self.voted_for = d.get("voted_for")
                self.log = copy.deepcopy(d.get("log", []))
                self.snapshot_index = int(d.get("snapshot_index", 0))
                self.snapshot_term = int(d.get("snapshot_term", 0))
                self._snap_kv = copy.deepcopy(d.get("snapshot_kv", {}))
                self._snap_revision = int(d.get("snapshot_revision", 0))
                self._snap_leases = copy.deepcopy(d.get("snapshot_leases", {}))
                self._snap_dedup = copy.deepcopy(d.get("snapshot_dedup", {}))
                self._snap_members = sorted(d.get("snapshot_members", sorted(set(cluster_members))))
                self._snap_joint_old = d.get("snapshot_joint_old")
                self.kv = copy.deepcopy(self._snap_kv)
                self.revision = self._snap_revision
                self.leases = {k: {"ttl_ms": v["ttl_ms"], "keys": set(v.get("keys", []))}
                               for k, v in self._snap_leases.items()}
                self.dedup = copy.deepcopy(self._snap_dedup)
                self.commit_index = self.snapshot_index
                self.last_applied = self.snapshot_index

    # ---------- helpers ----------
    def _init_timers(self, now_ms: int) -> None:
        if not self._initialized:
            self._initialized = True
            self.election_deadline = now_ms + self._rand_timeout()
            self.next_heartbeat = now_ms + HEARTBEAT_MS

    def _rand_timeout(self) -> int:
        return self.rng.randint(MIN_ELECTION_MS, MAX_ELECTION_MS)

    def _last_log_index(self) -> int:
        return self.snapshot_index + len(self.log)

    def _last_log_term(self) -> int:
        if not self.log:
            return self.snapshot_term
        return int(self.log[-1]["term"])

    def _entry_at(self, index: int) -> dict[str, Any] | None:
        if index <= self.snapshot_index:
            return None
        off = index - self.snapshot_index - 1
        if 0 <= off < len(self.log):
            return self.log[off]
        return None

    def _term_at(self, index: int) -> int | None:
        if index == self.snapshot_index:
            return self.snapshot_term
        if index < self.snapshot_index:
            return None
        e = self._entry_at(index)
        return int(e["term"]) if e else None

    def _config_as_of(self, up_to: int | None = None) -> tuple[list[str], list[str] | None]:
        members = list(self._snap_members)
        joint_old = list(self._snap_joint_old) if self._snap_joint_old else None
        for i, e in enumerate(self.log):
            idx = self.snapshot_index + i + 1
            if up_to is not None and idx > up_to:
                break
            op = e.get("op", {})
            t = op.get("type")
            if t == "config_joint":
                joint_old = sorted(op.get("old_members", []))
                members = sorted(op.get("new_members", []))
            elif t in ("config_new", "config_single"):
                joint_old = None
                members = sorted(op.get("members", []))
        return sorted(members), (sorted(joint_old) if joint_old else None)

    def _current_config(self) -> tuple[list[str], list[str] | None]:
        return self._config_as_of(None)

    def _peer_set(self) -> list[str]:
        members, joint_old = self._current_config()
        if joint_old:
            return sorted(set(members) | set(joint_old))
        return sorted(set(members))

    def _majority(self, s: list[str]) -> int:
        return len(s) // 2 + 1

    def _quorum_ok(self, votes: set[str]) -> bool:
        members, joint_old = self._current_config()
        if joint_old:
            return (sum(1 for v in votes if v in joint_old) >= self._majority(joint_old)
                    and sum(1 for v in votes if v in members) >= self._majority(members))
        return sum(1 for v in votes if v in members) >= self._majority(members)

    def _commit_quorum_ok(self, n: int) -> bool:
        members, joint_old = self._current_config()
        def cnt(s: list[str]) -> int:
            c = 0
            for p in s:
                if p == self.node_id:
                    if self._last_log_index() >= n:
                        c += 1
                elif self.match_index.get(p, 0) >= n:
                    c += 1
            return c
        if joint_old:
            return cnt(joint_old) >= self._majority(joint_old) and cnt(members) >= self._majority(members)
        return cnt(members) >= self._majority(members)

    def _serialize_kv(self) -> dict[str, Any]:
        return copy.deepcopy(self.kv)

    def _serialize_leases(self) -> dict[str, Any]:
        return {k: {"ttl_ms": v["ttl_ms"], "keys": sorted(v["keys"])} for k, v in self.leases.items()}

    def _persist(self) -> None:
        self.storage.write({
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": copy.deepcopy(self.log),
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "snapshot_kv": copy.deepcopy(self._snap_kv),
            "snapshot_revision": self._snap_revision,
            "snapshot_leases": copy.deepcopy(self._snap_leases),
            "snapshot_dedup": copy.deepcopy(self._snap_dedup),
            "snapshot_members": sorted(self._snap_members),
            "snapshot_joint_old": sorted(self._snap_joint_old) if self._snap_joint_old else None,
        })

    def _enqueue(self, req_id: str, resp: dict[str, Any]) -> None:
        self.responses.append((req_id, copy.deepcopy(resp)))

    # ---------- leader helpers ----------
    def _append_entry(self, now_ms: int, op: dict[str, Any]) -> list[Message]:
        entry = {"term": self.current_term, "op": copy.deepcopy(op)}
        self.log.append(entry)
        self._persist()
        return self._send_append_entries(now_ms)

    def _send_append_entries(self, now_ms: int, peers: list[str] | None = None) -> list[Message]:
        if self.role != "leader":
            return []
        out: list[Message] = []
        for peer in (peers if peers is not None else [p for p in self._peer_set() if p != self.node_id]):
            if peer == self.node_id:
                continue
            ni = self.next_index.get(peer, self._last_log_index() + 1)
            if ni <= self.snapshot_index:
                out.append(Message(src=self.node_id, dst=peer, kind="InstallSnapshot",
                                   payload=self._snapshot_payload()))
            else:
                prev = ni - 1
                prev_term = self._term_at(prev)
                if prev_term is None:
                    prev_term = self.snapshot_term if prev == self.snapshot_index else 0
                entries = [copy.deepcopy(e) for e in self.log[ni - self.snapshot_index - 1:]]
                out.append(Message(src=self.node_id, dst=peer, kind="AppendEntries",
                                   payload={"term": self.current_term, "prev_log_index": prev,
                                            "prev_log_term": prev_term, "entries": entries,
                                            "leader_commit": self.commit_index}))
        return out

    def _snapshot_payload(self) -> dict[str, Any]:
        return {"term": self.current_term, "snapshot_index": self.snapshot_index,
                "snapshot_term": self.snapshot_term, "kv": copy.deepcopy(self._snap_kv),
                "revision": self._snap_revision, "leases": copy.deepcopy(self._snap_leases),
                "dedup": copy.deepcopy(self._snap_dedup), "members": sorted(self._snap_members),
                "joint_old": sorted(self._snap_joint_old) if self._snap_joint_old else None}

    def _advance_commit(self, now_ms: int) -> list[Message]:
        out: list[Message] = []
        if self.role != "leader":
            return out
        for n in range(self._last_log_index(), self.commit_index, -1):
            t = self._term_at(n)
            if t is not None and t == self.current_term and self._commit_quorum_ok(n):
                if n > self.commit_index:
                    self.commit_index = n
                    self.committed_in_current_term = True
                break
        # Apply any newly committed entries
        out.extend(self._apply_committed(now_ms))
        # Joint consensus: append C_new once C_old,new committed
        members, joint_old = self._current_config()
        if joint_old is not None and self.role == "leader":
            joint_idx = self._last_config_entry_index("config_joint")
            if joint_idx is not None and joint_idx <= self.commit_index:
                rid = next(iter(self.pending_config_set), None)
                out.extend(self._append_final_config(now_ms, members, rid))
        return out

    def _last_config_entry_index(self, kind: str | None = None) -> int | None:
        for i in range(len(self.log) - 1, -1, -1):
            op = self.log[i].get("op", {})
            if op.get("type") in ("config_joint", "config_new", "config_single"):
                if kind is None or op.get("type") == kind:
                    return self.snapshot_index + i + 1
        return None

    def _has_uncommitted_config(self) -> bool:
        idx = self._last_config_entry_index()
        return idx is not None and idx > self.commit_index

    def _append_final_config(self, now_ms: int, new_members: list[str], req_id: str | None = None) -> list[Message]:
        if self.role != "leader":
            return []
        return self._append_entry(now_ms, {"type": "config_new", "members": sorted(new_members), "req_id": req_id})

    # ---------- apply ----------
    def _apply_committed(self, now_ms: int) -> list[Message]:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            e = self._entry_at(self.last_applied)
            if e is None:
                break
            self._apply_entry(now_ms, e.get("op", {}))
        if self.last_applied - self.snapshot_index >= self.snapshot_threshold and self.snapshot_threshold > 0:
            self._do_snapshot()
        return []

    def _do_snapshot(self) -> None:
        idx = self.last_applied
        term = self._term_at(idx)
        if term is None:
            return
        old_snapshot = self.snapshot_index
        members, joint_old = self._config_as_of(idx)
        self._snap_kv = copy.deepcopy(self.kv)
        self._snap_revision = self.revision
        self._snap_leases = self._serialize_leases()
        self._snap_dedup = copy.deepcopy(self.dedup)
        self._snap_members = sorted(members)
        self._snap_joint_old = sorted(joint_old) if joint_old else None
        drop = idx - old_snapshot
        self.log = self.log[drop:]
        self.snapshot_index = idx
        self.snapshot_term = term
        self._persist()

    def _apply_entry(self, now_ms: int, op: dict[str, Any]) -> None:
        t = op.get("type")
        if t == "noop":
            return
        if t == "read_barrier":
            rid = op.get("req_id")
            if rid in self.pending_reads:
                self.pending_reads.pop(rid)
                key = op.get("key")
                ent = self.kv.get(key)
                if ent:
                    self._enqueue(rid, {"ok": True, "found": True, "value": copy.deepcopy(ent["value"]),
                                        "revision": self.revision, "mod_revision": ent["mod_revision"],
                                        "version": ent["version"]})
                else:
                    self._enqueue(rid, {"ok": True, "found": False, "value": None, "revision": self.revision,
                                        "mod_revision": 0, "version": 0})
            return
        if t in ("config_joint", "config_new", "config_single"):
            self._apply_config(now_ms, op)
            return
        if t == "lease_expire":
            lid = op.get("lease_id")
            if lid in self.leases:
                keys = sorted(self.leases[lid]["keys"])
                del self.leases[lid]
                self.lease_deadlines.pop(lid, None)
                deleted = [k for k in keys if k in self.kv]
                for k in deleted:
                    del self.kv[k]
                if deleted:
                    self.revision += 1
            return
        rid = op.get("req_id")
        # Dedup: mutating ops only (lease_* / put / delete / cas / txn)
        if rid and rid in self.dedup and t in ("put", "delete", "cas", "txn",
                                               "lease_grant", "lease_keepalive", "lease_revoke"):
            if rid in self.pending:
                self.pending.pop(rid)
                self._enqueue(rid, copy.deepcopy(self.dedup[rid]))
            return
        resp = self._apply_op(now_ms, op)
        if rid and t in ("put", "delete", "cas", "txn", "lease_grant", "lease_keepalive", "lease_revoke"):
            self.dedup[rid] = copy.deepcopy(resp)
        if rid and rid in self.pending:
            self.pending.pop(rid)
            self._enqueue(rid, resp)

    def _apply_config(self, now_ms: int, op: dict[str, Any]) -> None:
        t = op.get("type")
        rid = op.get("req_id")
        if t == "config_joint":
            return
        if t == "config_new":
            if rid and rid in self.pending_config_set:
                info = self.pending_config_set.pop(rid)
                self._enqueue(rid, {"ok": True, "members": sorted(op.get("members", []))})
                if self.role == "leader" and self.node_id not in op.get("members", []):
                    self._step_down_clean(now_ms, fail_pending=True)
            return
        if t == "config_single":
            if rid and rid in self.pending_single_config:
                self.pending_single_config.pop(rid)
                self._enqueue(rid, {"ok": True, "members": sorted(op.get("members", []))})
                if self.role == "leader" and self.node_id not in op.get("members", []):
                    self._step_down_clean(now_ms, fail_pending=True)
            return

    def _detach_key(self, key: str) -> None:
        ent = self.kv.get(key)
        if ent and ent.get("lease_id"):
            lid = ent["lease_id"]
            if lid in self.leases:
                self.leases[lid]["keys"].discard(key)

    def _do_put(self, key: str, value: Any, lease_id: Any, planned_revision: int | None = None) -> dict[str, Any]:
        old = self.kv.get(key)
        new_rev = planned_revision if planned_revision is not None else self.revision + 1
        if planned_revision is None:
            self.revision = new_rev
        self._detach_key(key)
        version = (old["version"] + 1) if old else 1
        self.kv[key] = {"value": copy.deepcopy(value), "mod_revision": new_rev,
                        "version": version, "lease_id": lease_id}
        if lease_id:
            self.leases[lease_id]["keys"].add(key)
        return {"ok": True, "value": copy.deepcopy(value), "revision": new_rev,
                "mod_revision": new_rev, "version": version}

    def _apply_op(self, now_ms: int, op: dict[str, Any]) -> dict[str, Any]:
        t = op.get("type")
        if t == "put":
            key, value, lease_id = op["key"], op.get("value"), op.get("lease_id")
            if lease_id is not None and lease_id not in self.leases:
                return {"ok": False, "error": "lease_not_found"}
            return self._do_put(key, value, lease_id)
        if t == "delete":
            key = op["key"]
            existed = key in self.kv
            if existed:
                self._detach_key(key)
                del self.kv[key]
                self.revision += 1
            return {"ok": True, "existed": existed}
        if t == "cas":
            key = op["key"]
            prev_ent = self.kv.get(key)
            prev = copy.deepcopy(prev_ent["value"]) if prev_ent else None
            if _strict_eq(prev, op.get("expected")):
                self.revision += 1
                self._detach_key(key)
                self.kv[key] = {"value": copy.deepcopy(op.get("new")), "mod_revision": self.revision,
                                "version": (prev_ent["version"] + 1) if prev_ent else 1, "lease_id": None}
                return {"ok": True, "swapped": True, "previous": prev, "revision": self.revision,
                        "mod_revision": self.revision, "version": self.kv[key]["version"]}
            return {"ok": True, "swapped": False, "previous": prev}
        if t == "txn":
            return self._apply_txn(op)
        if t == "lease_grant":
            lid, ttl = op.get("lease_id"), op.get("ttl_ms")
            if lid in self.leases:
                return {"ok": False, "error": "lease_exists"}
            self.leases[lid] = {"ttl_ms": ttl, "keys": set()}
            if self.role == "leader":
                self.lease_deadlines[lid] = now_ms + int(ttl)
            return {"ok": True, "lease_id": lid, "ttl_ms": ttl}
        if t == "lease_keepalive":
            lid = op.get("lease_id")
            if lid not in self.leases:
                return {"ok": False, "error": "lease_not_found"}
            if self.role == "leader":
                self.lease_deadlines[lid] = now_ms + int(self.leases[lid]["ttl_ms"])
            return {"ok": True, "lease_id": lid, "ttl_ms": self.leases[lid]["ttl_ms"]}
        if t == "lease_revoke":
            lid = op.get("lease_id")
            if lid not in self.leases:
                return {"ok": True, "revoked": False, "deleted_keys": []}
            keys = sorted(self.leases[lid]["keys"])
            del self.leases[lid]
            self.lease_deadlines.pop(lid, None)
            deleted = [k for k in keys if k in self.kv]
            for k in deleted:
                del self.kv[k]
            if deleted:
                self.revision += 1
            return {"ok": True, "revoked": True, "deleted_keys": deleted}
        return {"ok": False, "error": "unknown_op"}

    def _eval_compare(self, cmp_: dict[str, Any]) -> bool:
        key = cmp_["key"]
        target = cmp_["target"]
        ent = self.kv.get(key)
        if target == "exists":
            cur: Any = ent is not None
        elif target == "version":
            cur = ent["version"] if ent else 0
        elif target == "mod_revision":
            cur = ent["mod_revision"] if ent else 0
        elif target == "value":
            cur = copy.deepcopy(ent["value"]) if ent else None
        else:
            return False
        val = cmp_.get("value")
        oper = cmp_["op"]
        if oper == "=":
            return _strict_eq(cur, val)
        if oper == "!=":
            return not _strict_eq(cur, val)
        if cur is None or val is None or isinstance(cur, bool) or isinstance(val, bool):
            return False
        if oper == "<":
            return cur < val
        if oper == "<=":
            return cur <= val
        if oper == ">":
            return cur > val
        if oper == ">=":
            return cur >= val
        return False

    def _apply_txn(self, op: dict[str, Any]) -> dict[str, Any]:
        ok = all(self._eval_compare(c) for c in op.get("compare", []))
        branch = op.get("success", []) if ok else op.get("failure", [])
        # Pre-validate leases for puts in chosen branch
        for sub in branch:
            if sub.get("type") == "put" and sub.get("lease_id") is not None and sub["lease_id"] not in self.leases:
                return {"ok": False, "error": "lease_not_found"}
        # Determine if any mutation will occur (put always mutates; delete if exists)
        will_mutate = False
        for sub in branch:
            if sub.get("type") == "put":
                will_mutate = True
            elif sub.get("type") == "delete" and sub.get("key") in self.kv:
                will_mutate = True
        planned = self.revision + 1 if will_mutate else None
        responses: list[dict[str, Any]] = []
        for sub in branch:
            st = sub.get("type")
            if st == "put":
                r = self._do_put(sub["key"], sub.get("value"), sub.get("lease_id"), planned_revision=planned)
                responses.append(r)
            elif st == "delete":
                key = sub["key"]
                existed = key in self.kv
                if existed:
                    self._detach_key(key)
                    del self.kv[key]
                responses.append({"ok": True, "existed": existed})
            elif st == "get":
                ent = self.kv.get(sub["key"])
                if ent:
                    responses.append({"ok": True, "found": True, "value": copy.deepcopy(ent["value"]),
                                      "revision": self.revision if planned is None else planned,
                                      "mod_revision": ent["mod_revision"], "version": ent["version"]})
                else:
                    responses.append({"ok": True, "found": False, "value": None, "revision": self.revision,
                                      "mod_revision": 0, "version": 0})
            else:
                responses.append({"ok": False, "error": "unknown_op"})
        if will_mutate:
            self.revision = planned  # type: ignore
        return {"ok": True, "succeeded": ok, "responses": responses}

    # ---------- role transitions ----------
    def _reset_election(self, now_ms: int) -> None:
        self.election_deadline = now_ms + self._rand_timeout()

    def _become_follower(self, now_ms: int, leader_id: str | None = None, fail_pending: bool = True) -> None:
        was_leader = self.role == "leader"
        self.role = "follower"
        self.leader_id = leader_id
        self.votes = set()
        self.prevotes = set()
        self.prevote_term = None
        self.lease_deadlines = {}
        if was_leader and fail_pending:
            self._fail_pending(leader_id)
        self._reset_election(now_ms)

    def _fail_pending(self, leader_id: str | None) -> None:
        # Transfer
        if self.transfer_state:
            ts = self.transfer_state
            self.transfer_state = None
            if leader_id is not None and leader_id == ts.get("target"):
                self._enqueue(ts["req_id"], {"ok": True, "new_leader": ts["target"]})
            else:
                self._enqueue(ts["req_id"], {"ok": False, "error": "not_leader", "leader_hint": leader_id})
        for rid in list(self.pending):
            self.pending.pop(rid)
            self._enqueue(rid, {"ok": False, "error": "not_leader", "leader_hint": leader_id})
        for rid in list(self.pending_reads):
            self.pending_reads.pop(rid)
            self._enqueue(rid, {"ok": False, "error": "not_leader", "leader_hint": leader_id})
        for rid in list(self.pending_single_config):
            self.pending_single_config.pop(rid)
            self._enqueue(rid, {"ok": False, "error": "not_leader", "leader_hint": leader_id})
        for rid in list(self.pending_config_set):
            self.pending_config_set.pop(rid)
            self._enqueue(rid, {"ok": False, "error": "not_leader", "leader_hint": leader_id})

    def _step_down_clean(self, now_ms: int, fail_pending: bool = True) -> None:
        # Used after self-exclusion config completes: response already enqueued.
        was_leader = self.role == "leader"
        self.role = "follower"
        self.leader_id = None
        self.votes = set()
        self.prevotes = set()
        self.prevote_term = None
        self.lease_deadlines = {}
        if was_leader and fail_pending:
            self._fail_pending(None)
        self._reset_election(now_ms)

    def _become_leader(self, now_ms: int) -> list[Message]:
        self.role = "leader"
        self.leader_id = self.node_id
        self.votes = set()
        self.prevotes = set()
        self.prevote_term = None
        self.committed_in_current_term = False
        self.transfer_state = None
        peers = [p for p in self._peer_set() if p != self.node_id]
        for p in peers:
            self.next_index[p] = self._last_log_index() + 1
            self.match_index[p] = 0
        self.match_index[self.node_id] = self._last_log_index()
        # Arm lease deadlines (volatile, leader-local)
        self.lease_deadlines = {lid: now_ms + int(v["ttl_ms"]) for lid, v in self.leases.items()}
        self.next_heartbeat = now_ms
        out: list[Message] = []
        out.extend(self._append_entry(now_ms, {"type": "noop"}))
        # If joint already committed, append final immediately
        members, joint_old = self._current_config()
        if joint_old is not None:
            ji = self._last_config_entry_index("config_joint")
            if ji is not None and ji <= self.commit_index:
                out.extend(self._append_final_config(now_ms, members))
        return out

    def _start_prevote(self, now_ms: int) -> list[Message]:
        if self.node_id not in self._peer_set():
            self._reset_election(now_ms)
            return []
        self.role = "candidate"
        self.leader_id = None
        self.prevote_term = self.current_term + 1
        self.prevotes = {self.node_id}
        self.votes = set()
        self._reset_election(now_ms)
        out: list[Message] = []
        for peer in self._peer_set():
            if peer == self.node_id:
                continue
            out.append(Message(src=self.node_id, dst=peer, kind="PreVote",
                               payload={"next_term": self.prevote_term, "candidate_id": self.node_id,
                                        "last_log_index": self._last_log_index(), "last_log_term": self._last_log_term()}))
        if self._quorum_ok(self.prevotes):
            return self._start_election(now_ms)
        return out

    def _start_election(self, now_ms: int, force_term: int | None = None) -> list[Message]:
        self.current_term = (force_term if force_term is not None else self.current_term + 1)
        self.voted_for = self.node_id
        self.role = "candidate"
        self.leader_id = None
        self.votes = {self.node_id}
        self.prevotes = set()
        self.prevote_term = None
        self._reset_election(now_ms)
        self._persist()
        out: list[Message] = []
        for peer in self._peer_set():
            if peer == self.node_id:
                continue
            out.append(Message(src=self.node_id, dst=peer, kind="RequestVote",
                               payload={"term": self.current_term, "candidate_id": self.node_id,
                                        "last_log_index": self._last_log_index(), "last_log_term": self._last_log_term()}))
        if self._quorum_ok(self.votes):
            out.extend(self._become_leader(now_ms))
        return out

    def _log_up_to_date(self, cand_idx: int, cand_term: int) -> bool:
        lt, li = self._last_log_term(), self._last_log_index()
        return cand_term > lt or (cand_term == lt and cand_idx >= li)

    # ---------- tick ----------
    def on_tick(self, now_ms: int) -> list[Message]:
        self._init_timers(now_ms)
        out: list[Message] = []
        if self.role == "leader":
            out.extend(self._advance_commit(now_ms))
            # Transfer timeout
            if self.transfer_state and now_ms - int(self.transfer_state["started_ms"]) >= TRANSFER_TIMEOUT_MS:
                ts = self.transfer_state
                self.transfer_state = None
                self._enqueue(ts["req_id"], {"ok": False, "error": "transfer_timeout"})
            # Lease expiry
            expired = sorted(lid for lid, dl in self.lease_deadlines.items()
                             if dl <= now_ms and lid in self.leases)
            for lid in expired:
                self.lease_deadlines.pop(lid, None)
                out.extend(self._append_entry(now_ms, {"type": "lease_expire", "lease_id": lid}))
            if self.transfer_state:
                # Catch-up target every tick
                out.extend(self._send_append_entries(now_ms, peers=[self.transfer_state["target"]]))
            if self.next_heartbeat is not None and now_ms >= self.next_heartbeat:
                self.next_heartbeat = now_ms + HEARTBEAT_MS
                out.extend(self._send_append_entries(now_ms))
        else:
            if self.election_deadline is not None and now_ms >= self.election_deadline:
                out.extend(self._start_prevote(now_ms))
        return out

    # ---------- messages ----------
    def on_message(self, now_ms: int, msg: Message) -> list[Message]:
        self._init_timers(now_ms)
        kind = msg.kind
        p = msg.payload or {}
        if kind == "PreVote":
            return self._handle_prevote(now_ms, msg)
        if kind == "PreVoteResp":
            return self._handle_prevote_resp(now_ms, msg)
        if kind == "RequestVote":
            return self._handle_request_vote(now_ms, msg)
        if kind == "RequestVoteResp":
            return self._handle_request_vote_resp(now_ms, msg)
        if kind == "AppendEntries":
            return self._handle_append_entries(now_ms, msg)
        if kind == "AppendEntriesResp":
            return self._handle_append_entries_resp(now_ms, msg)
        if kind == "InstallSnapshot":
            return self._handle_install_snapshot(now_ms, msg)
        if kind == "InstallSnapshotResp":
            return self._handle_install_snapshot_resp(now_ms, msg)
        if kind == "TimeoutNow":
            return self._handle_timeout_now(now_ms, msg)
        return []

    def _handle_prevote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        next_term = int(p.get("next_term", 0))
        granted = False
        if p.get("candidate_id") not in self._peer_set():
            return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp",
                            payload={"term": self.current_term, "granted": False, "candidate_id": p.get("candidate_id")})]
        if self.role != "leader" and next_term > self.current_term and self._log_up_to_date(int(p.get("last_log_index", 0)), int(p.get("last_log_term", 0))):
            if self.last_leader_contact is None or now_ms - self.last_leader_contact >= PREVOTE_MIN_CONTACT_MS:
                granted = True
        return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp",
                        payload={"term": self.current_term, "granted": granted, "candidate_id": p.get("candidate_id")})]

    def _handle_prevote_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            self.current_term = int(p["term"])
            self.voted_for = None
            self._persist()
            self._become_follower(now_ms, None)
            return []
        if self.role != "candidate" or self.prevote_term is None:
            return []
        if p.get("granted"):
            self.prevotes.add(msg.src)
            if self._quorum_ok(self.prevotes):
                return self._start_election(now_ms)
        return []

    def _handle_request_vote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        granted = False
        changed = False
        was_leader = self.role == "leader"
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.role = "follower"
            self.leader_id = None
            self.votes = set()
            changed = True
            if was_leader:
                self._fail_pending(p.get("candidate_id"))
        if p.get("candidate_id") not in self._peer_set():
            granted = False
        elif term == self.current_term and (self.voted_for is None or self.voted_for == p.get("candidate_id")):
            if self._log_up_to_date(int(p.get("last_log_index", 0)), int(p.get("last_log_term", 0))):
                if self.voted_for != p.get("candidate_id"):
                    changed = True
                self.voted_for = p.get("candidate_id")
                granted = True
        if changed:
            self._persist()
        if granted:
            self._reset_election(now_ms)
        return [Message(src=self.node_id, dst=msg.src, kind="RequestVoteResp",
                        payload={"term": self.current_term, "granted": granted, "candidate_id": p.get("candidate_id")})]

    def _handle_request_vote_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            self.current_term = int(p["term"])
            self.voted_for = None
            self._persist()
            self._become_follower(now_ms, None)
            return []
        if self.role == "candidate" and p.get("granted") and int(p.get("term", 0)) == self.current_term:
            self.votes.add(msg.src)
            if self._quorum_ok(self.votes):
                return self._become_leader(now_ms)
        return []

    def _handle_append_entries(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        success = False
        changed = False
        if term < self.current_term:
            return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp",
                            payload={"term": self.current_term, "success": False, "match_index": self._last_log_index()})]
        was_leader = self.role == "leader"
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            changed = True
        if was_leader or self.role == "candidate":
            # step down (pending handling if was leader)
            self._become_follower(now_ms, leader_id=msg.src, fail_pending=was_leader)
            if was_leader:
                changed = True
        self.leader_id = msg.src
        self.last_leader_contact = now_ms
        self._reset_election(now_ms)
        prev = int(p.get("prev_log_index", 0))
        prev_term = int(p.get("prev_log_term", 0))
        entries = p.get("entries", [])
        # prev check
        ok_prev = True
        if prev == self.snapshot_index:
            ok_prev = (prev_term == self.snapshot_term) or prev == 0
        elif prev < self.snapshot_index:
            ok_prev = True  # already compacted; skip entries <= snapshot
        elif prev > self._last_log_index():
            ok_prev = False
        else:
            ok_prev = self._term_at(prev) == prev_term
        if ok_prev:
            for i, e in enumerate(entries):
                idx = prev + 1 + i
                if idx <= self.snapshot_index:
                    continue
                existing = self._entry_at(idx)
                if existing is not None and int(existing["term"]) == int(e["term"]):
                    continue
                keep = idx - self.snapshot_index - 1
                self.log = self.log[:keep]
                for j in range(i, len(entries)):
                    self.log.append(copy.deepcopy(entries[j]))
                changed = True
                break
            success = True
            match_idx = prev + len(entries)
            if match_idx > self._last_log_index():
                match_idx = self._last_log_index()
            lc = int(p.get("leader_commit", 0))
            if lc > self.commit_index:
                self.commit_index = min(lc, self._last_log_index())
                self._apply_committed(now_ms)
        if changed:
            self._persist()
        return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp",
                        payload={"term": self.current_term, "success": success,
                                 "match_index": self._last_log_index() if success else self._last_log_index()})]

    def _handle_append_entries_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            hint = msg.src if self.transfer_state and self.transfer_state.get("target") == msg.src else None
            self.current_term = int(p["term"])
            self.voted_for = None
            self._persist()
            self._become_follower(now_ms, hint)
            return []
        if self.role != "leader":
            return []
        peer = msg.src
        if p.get("success"):
            mi = int(p.get("match_index", 0))
            if mi > self.match_index.get(peer, 0):
                self.match_index[peer] = mi
            self.next_index[peer] = mi + 1
            # Transfer: send TimeoutNow once caught up
            if self.transfer_state and peer == self.transfer_state["target"] and not self.transfer_state.get("timeout_sent"):
                if mi >= self._last_log_index():
                    self.transfer_state["timeout_sent"] = True
                    return [Message(src=self.node_id, dst=peer, kind="TimeoutNow",
                                    payload={"term": self.current_term, "force": True})]
            return self._advance_commit(now_ms)
        # failure: back off
        ni = self.next_index.get(peer, self._last_log_index() + 1) - 1
        self.next_index[peer] = max(self.snapshot_index + 1, ni)
        return self._send_append_entries(now_ms, peers=[peer])

    def _handle_install_snapshot(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                            payload={"term": self.current_term, "success": False, "match_index": self.snapshot_index})]
        changed = False
        was_leader = self.role == "leader"
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            changed = True
        if was_leader or self.role == "candidate":
            self._become_follower(now_ms, leader_id=msg.src, fail_pending=was_leader)
        self.leader_id = msg.src
        self.last_leader_contact = now_ms
        self._reset_election(now_ms)
        snap_idx = int(p.get("snapshot_index", 0))
        if snap_idx <= self.snapshot_index or snap_idx <= self.last_applied:
            if changed:
                self._persist()
            return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                            payload={"term": self.current_term, "success": True, "match_index": self.snapshot_index})]
        self.snapshot_index = snap_idx
        self.snapshot_term = int(p.get("snapshot_term", 0))
        self._snap_kv = copy.deepcopy(p.get("kv", {}))
        self._snap_revision = int(p.get("revision", 0))
        self._snap_leases = copy.deepcopy(p.get("leases", {}))
        self._snap_dedup = copy.deepcopy(p.get("dedup", {}))
        self._snap_members = sorted(p.get("members", []))
        self._snap_joint_old = p.get("joint_old")
        self.kv = copy.deepcopy(self._snap_kv)
        self.revision = self._snap_revision
        self.leases = {k: {"ttl_ms": v["ttl_ms"], "keys": set(v.get("keys", []))} for k, v in self._snap_leases.items()}
        self.dedup = copy.deepcopy(self._snap_dedup)
        self.log = []
        self.commit_index = max(self.commit_index, snap_idx)
        self.last_applied = max(self.last_applied, snap_idx)
        self.lease_deadlines = {}
        self._persist()
        return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                        payload={"term": self.current_term, "success": True, "match_index": snap_idx})]

    def _handle_install_snapshot_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            self.current_term = int(p["term"])
            self.voted_for = None
            self._persist()
            self._become_follower(now_ms, None)
            return []
        if self.role == "leader" and p.get("success"):
            mi = int(p.get("match_index", 0))
            if mi > self.match_index.get(msg.src, 0):
                self.match_index[msg.src] = mi
            self.next_index[msg.src] = mi + 1
            return self._advance_commit(now_ms)
        return []

    def _handle_timeout_now(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if self.role == "leader":
            return []
        if self.node_id not in self._peer_set():
            return []
        if term < self.current_term:
            return []
        force_term = max(self.current_term, term) + 1
        return self._start_election(now_ms, force_term=force_term)

    # ---------- client ----------
    def client_request(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        self._init_timers(now_ms)
        if self.role != "leader":
            return ({"ok": False, "error": "not_leader", "leader_hint": self.leader_id}, [])
        t = op.get("type")
        if req_id in self.dedup and t in ("put", "delete", "cas", "txn", "lease_grant", "lease_keepalive", "lease_revoke"):
            return (copy.deepcopy(self.dedup[req_id]), [])
        if req_id in self.pending or req_id in self.pending_reads or req_id in self.pending_config_set or req_id in self.pending_single_config:
            return (None, [])
        if self.transfer_state and t in ("put", "delete", "cas", "txn", "lease_grant", "lease_keepalive", "lease_revoke",
                                         "config_add", "config_remove", "config_set", "transfer_leader"):
            return ({"ok": False, "error": "transfer_in_progress"}, [])
        if t == "transfer_leader":
            return self._client_transfer(now_ms, req_id, op)
        if t == "config_add":
            return self._client_config_add(now_ms, req_id, op)
        if t == "config_remove":
            return self._client_config_remove(now_ms, req_id, op)
        if t == "config_set":
            return self._client_config_set(now_ms, req_id, op)
        if t == "get":
            self.pending_reads[req_id] = {"key": op.get("key")}
            out = self._append_entry(now_ms, {"type": "read_barrier", "req_id": req_id, "key": op.get("key")})
            return (None, out)
        if t == "lease_grant":
            if not _is_int(op.get("ttl_ms")) or int(op["ttl_ms"]) <= 0:
                return ({"ok": False, "error": "invalid_ttl"}, [])
            entry = {"type": "lease_grant", "req_id": req_id, "lease_id": op.get("lease_id"), "ttl_ms": int(op["ttl_ms"])}
            self.pending[req_id] = {"log_index": self._last_log_index() + 1}
            return (None, self._append_entry(now_ms, entry))
        if t in ("put", "delete", "cas", "txn", "lease_keepalive", "lease_revoke"):
            entry = copy.deepcopy(op)
            entry["req_id"] = req_id
            self.pending[req_id] = {"log_index": self._last_log_index() + 1}
            return (None, self._append_entry(now_ms, entry))
        return ({"ok": False, "error": "unknown_op"}, [])

    def _client_transfer(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        target = op.get("target")
        members, joint_old = self._current_config()
        all_members = set(members) | set(joint_old) if joint_old else set(members)
        if not target or target == self.node_id or target not in all_members:
            return ({"ok": False, "error": "invalid_target"}, [])
        self.transfer_state = {"target": target, "req_id": req_id, "started_ms": now_ms, "timeout_sent": False}
        return (None, self._send_append_entries(now_ms, peers=[target]))

    def _config_guard(self) -> dict[str, Any] | None:
        members, joint_old = self._current_config()
        if joint_old is not None or self._has_uncommitted_config():
            return {"ok": False, "error": "config_in_progress"}
        return None

    def _client_config_add(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        g = self._config_guard()
        if g:
            return (g, [])
        node_id = op.get("node_id")
        members, _ = self._current_config()
        if node_id in members:
            return ({"ok": True, "members": sorted(members)}, [])
        new_members = sorted(set(members) | {node_id})
        self.pending_single_config[req_id] = {"log_index": self._last_log_index() + 1}
        out = self._append_entry(now_ms, {"type": "config_single", "req_id": req_id, "members": new_members})
        return (None, out)

    def _client_config_remove(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        g = self._config_guard()
        if g:
            return (g, [])
        node_id = op.get("node_id")
        members, _ = self._current_config()
        if len(members) <= 1:
            return ({"ok": False, "error": "cannot_remove_last"}, [])
        if node_id not in members:
            return ({"ok": True, "members": sorted(members)}, [])
        new_members = sorted(set(members) - {node_id})
        if not new_members:
            return ({"ok": False, "error": "cannot_remove_last"}, [])
        self.pending_single_config[req_id] = {"log_index": self._last_log_index() + 1}
        out = self._append_entry(now_ms, {"type": "config_single", "req_id": req_id, "members": new_members})
        return (None, out)

    def _client_config_set(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        new_members = sorted(set(op.get("members", [])))
        if not new_members:
            return ({"ok": False, "error": "cannot_remove_last"}, [])
        g = self._config_guard()
        if g:
            return (g, [])
        if not self.committed_in_current_term:
            return ({"ok": False, "error": "config_in_progress"}, [])
        old_members, _ = self._current_config()
        if new_members == sorted(old_members):
            return ({"ok": True, "members": new_members}, [])
        self.pending_config_set[req_id] = {"old": sorted(old_members), "new": new_members,
                                           "joint_index": self._last_log_index() + 1}
        out = self._append_entry(now_ms, {"type": "config_joint", "req_id": req_id,
                                          "old_members": sorted(old_members), "new_members": new_members})
        return (None, out)

    def poll_responses(self) -> list[tuple[str, dict[str, Any]]]:
        r = self.responses
        self.responses = []
        return r

    def debug_state(self) -> dict[str, Any]:
        members, joint_old = self._current_config()
        return {
            "node_id": self.node_id,
            "role": self.role,
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "last_log_index": self._last_log_index(),
            "last_log_term": self._last_log_term(),
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "log_length": len(self.log),
            "members": sorted(set(members) | set(joint_old)) if joint_old else sorted(members),
            "in_joint": joint_old is not None,
            "leader_id": self.leader_id,
        }
