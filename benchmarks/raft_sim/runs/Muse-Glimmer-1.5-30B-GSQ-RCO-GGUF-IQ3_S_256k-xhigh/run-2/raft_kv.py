"""Raft Consensus + MVCC Transactional KV Store.

Stdlib only. Deterministic state machine from log alone; lease expiry
is driven only by leader-local deadlines translating into replicated
lease_expire log entries.
"""
from __future__ import annotations

import copy
import random
from typing import Any

from sim import DiskStorage, Message


def _strict_eq(a: Any, b: Any) -> bool:
    return type(a) is type(b) and a == b


class RaftKVNode:
    MIN_ELECTION_TIMEOUT = 150
    HEARTBEAT_MS = 50

    def __init__(self, node_id: str, cluster_members: list[str], storage: DiskStorage,
                 rng: random.Random, snapshot_threshold: int = 50) -> None:
        self.node_id = node_id
        self.cluster_members = list(cluster_members)
        self.storage = storage
        self.rng = rng
        self.snapshot_threshold = snapshot_threshold

        # Volatile
        self.role = "follower"
        self.leader_id: str | None = None
        self._initialized = False
        self._election_deadline = 0
        self._last_heartbeat = 0
        self._last_leader_contact: int | None = None
        self._prevoting = False
        self._prevote_term = 0
        self._prevote_deadline = 0
        self._prevote_votes: set[str] = set()
        self._votes: set[str] = set()
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self._lease_deadlines: dict[str, int] = {}
        self._pending: dict[str, dict[str, Any]] = {}  # req_id -> info
        self._pending_reads: dict[str, dict[str, Any]] = {}
        self._outbox: list[tuple[str, dict[str, Any]]] = []
        self._transfer: dict[str, Any] | None = None

        # Persistent defaults
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[dict[str, Any]] = []
        self.snapshot_index = 0
        self.snapshot_term = 0
        self.commit_index = 0
        self.last_applied = 0
        self.kv: dict[str, dict[str, Any]] = {}
        self.revision = 0
        self.leases: dict[str, dict[str, Any]] = {}  # ttl_ms, keys:set
        self.dedup: dict[str, dict[str, Any]] = {}
        init_cfg = {"kind": "single", "members": sorted(set(cluster_members))}
        self.applied_config: dict[str, Any] = copy.deepcopy(init_cfg)
        self.snapshot_config: dict[str, Any] = copy.deepcopy(init_cfg)

        data = None
        try:
            data = storage.read()
        except Exception:
            data = None
        if data:
            try:
                self.current_term = int(data.get("current_term", 0))
                self.voted_for = data.get("voted_for")
                self.log = list(data.get("log", []))
                self.snapshot_index = int(data.get("snapshot_index", 0))
                self.snapshot_term = int(data.get("snapshot_term", 0))
                self.commit_index = int(data.get("commit_index", self.snapshot_index))
                self.last_applied = int(data.get("last_applied", self.snapshot_index))
                self.kv = copy.deepcopy(data.get("kv", {}))
                self.revision = int(data.get("revision", 0))
                raw_leases = data.get("leases", {})
                self.leases = {}
                for lid, v in raw_leases.items():
                    self.leases[lid] = {"ttl_ms": int(v.get("ttl_ms", 0)), "keys": set(v.get("keys", []))}
                self.dedup = copy.deepcopy(data.get("dedup", {}))
                if data.get("applied_config"):
                    self.applied_config = copy.deepcopy(data["applied_config"])
                if data.get("snapshot_config"):
                    self.snapshot_config = copy.deepcopy(data["snapshot_config"])
                # sanity: commit/last_applied at least snapshot
                if self.commit_index < self.snapshot_index:
                    self.commit_index = self.snapshot_index
                if self.last_applied < self.snapshot_index:
                    self.last_applied = self.snapshot_index
            except Exception:
                pass

    # ---------- helpers ----------
    def _init_timers(self, now_ms: int) -> None:
        if self._initialized:
            return
        self._initialized = True
        self._election_deadline = now_ms + self._rand_election_timeout()
        self._last_heartbeat = now_ms

    def _rand_election_timeout(self) -> int:
        return self.rng.randint(150, 300)

    def _reset_election_timer(self, now_ms: int) -> None:
        self._election_deadline = now_ms + self._rand_election_timeout()

    def _last_log_index(self) -> int:
        return self.snapshot_index + len(self.log)

    def _last_log_term(self) -> int:
        if self.log:
            return int(self.log[-1].get("term", 0))
        return self.snapshot_term

    def _term_at(self, index: int) -> int:
        if index == 0:
            return 0
        if index == self.snapshot_index:
            return self.snapshot_term
        if index < self.snapshot_index:
            return self.snapshot_term
        off = index - self.snapshot_index - 1
        if 0 <= off < len(self.log):
            return int(self.log[off].get("term", 0))
        return 0

    def _entry_at(self, index: int) -> dict[str, Any] | None:
        off = index - self.snapshot_index - 1
        if 0 <= off < len(self.log):
            return self.log[off]
        return None

    def _latest_config(self) -> dict[str, Any]:
        cfg = copy.deepcopy(self.snapshot_config)
        for e in self.log:
            if e.get("type") == "config_joint":
                cfg = {"kind": "joint", "old": sorted(set(e.get("old", []))), "new": sorted(set(e.get("new", [])))}
            elif e.get("type") == "config_final":
                cfg = {"kind": "single", "members": sorted(set(e.get("members", [])))}
        return cfg

    def _config_members_union(self, cfg: dict[str, Any]) -> list[str]:
        if cfg.get("kind") == "joint":
            return sorted(set(cfg.get("old", [])) | set(cfg.get("new", [])))
        return sorted(cfg.get("members", []))

    def _has_quorum(self, votes: set[str], cfg: dict[str, Any]) -> bool:
        if cfg.get("kind") == "joint":
            old = cfg.get("old", [])
            new = cfg.get("new", [])
            if not old or not new:
                return False
            return (len([v for v in votes if v in old]) > len(old) // 2 and
                    len([v for v in votes if v in new]) > len(new) // 2)
        members = cfg.get("members", [])
        if not members:
            return False
        return len([v for v in votes if v in members]) > len(members) // 2

    def _serialize_leases(self) -> dict[str, Any]:
        return {lid: {"ttl_ms": int(v["ttl_ms"]), "keys": sorted(v.get("keys", set()))}
                for lid, v in self.leases.items()}

    def _persist(self) -> None:
        state = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": copy.deepcopy(self.log),
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "kv": copy.deepcopy(self.kv),
            "revision": self.revision,
            "leases": self._serialize_leases(),
            "dedup": copy.deepcopy(self.dedup),
            "applied_config": copy.deepcopy(self.applied_config),
            "snapshot_config": copy.deepcopy(self.snapshot_config),
        }
        self.storage.write(state)

    def _queue(self, req_id: str, resp: dict[str, Any]) -> None:
        self._outbox.append((req_id, copy.deepcopy(resp)))

    def _log_up_to_date(self, last_index: int, last_term: int) -> bool:
        my_term = self._last_log_term()
        my_index = self._last_log_index()
        return last_term > my_term or (last_term == my_term and last_index >= my_index)

    # ---------- snapshot ----------
    def _maybe_snapshot(self) -> None:
        if self.last_applied - self.snapshot_index >= self.snapshot_threshold and self.last_applied > self.snapshot_index:
            new_index = self.last_applied
            new_term = self._term_at(new_index)
            old_snapshot = self.snapshot_index
            self.snapshot_index = new_index
            self.snapshot_term = new_term
            self.snapshot_config = copy.deepcopy(self.applied_config)
            # trim entries <= new_index: count = new_index - old_snapshot
            drop = new_index - old_snapshot
            if drop > 0:
                self.log = self.log[drop:]
            self._persist()

    # ---------- apply ----------
    def _detach_key(self, key: str, old_lease: Any) -> None:
        if old_lease and old_lease in self.leases:
            self.leases[old_lease]["keys"].discard(key)

    def _apply_entry(self, entry: dict[str, Any], now_ms: int | None = None) -> None:
        t = entry.get("type")
        req_id = entry.get("req_id")
        if t == "noop":
            return
        if t == "config_joint":
            self.applied_config = {"kind": "joint",
                                   "old": sorted(set(entry.get("old", []))),
                                   "new": sorted(set(entry.get("new", [])))}
            return
        if t == "config_final":
            members = sorted(set(entry.get("members", [])))
            self.applied_config = {"kind": "single", "members": members}
            if req_id:
                resp = {"ok": True, "members": members}
                self.dedup[req_id] = copy.deepcopy(resp)
                self._pending.pop(req_id, None)
                self._queue(req_id, resp)
            return
        if t == "lease_expire":
            lid = entry.get("lease_id")
            if lid in self.leases:
                keys = sorted(self.leases[lid]["keys"])
                deleted = []
                for k in keys:
                    if k in self.kv and self.kv[k].get("lease_id") == lid:
                        del self.kv[k]
                        deleted.append(k)
                    elif k in self.kv:
                        # key listed but lease_id mismatch: still remove if listed?
                        del self.kv[k]
                        deleted.append(k)
                del self.leases[lid]
                if deleted:
                    self.revision += 1
            self._lease_deadlines.pop(lid, None)
            return
        # dedup check for client ops
        if req_id and req_id in self.dedup:
            self._pending.pop(req_id, None)
            return
        if t == "put":
            key = entry["key"]; value = entry.get("value"); lease_id = entry.get("lease_id")
            if lease_id is not None and lease_id not in self.leases:
                resp = {"ok": False, "error": "lease_not_found"}
                if req_id:
                    self.dedup[req_id] = copy.deepcopy(resp)
                    self._pending.pop(req_id, None)
                    self._queue(req_id, resp)
                return
            existed = key in self.kv
            old_lease = self.kv[key].get("lease_id") if existed else None
            if existed:
                self._detach_key(key, old_lease)
            self.revision += 1
            ver = (int(self.kv[key]["version"]) + 1) if existed else 1
            self.kv[key] = {"value": copy.deepcopy(value), "mod_revision": self.revision,
                            "version": ver, "lease_id": lease_id}
            if lease_id is not None and lease_id in self.leases:
                self.leases[lease_id]["keys"].add(key)
            resp = {"ok": True, "value": copy.deepcopy(value), "revision": self.revision,
                    "mod_revision": self.revision, "version": ver}
            if req_id:
                self.dedup[req_id] = copy.deepcopy(resp)
                self._pending.pop(req_id, None)
                self._queue(req_id, resp)
            return
        if t == "delete":
            key = entry["key"]
            existed = key in self.kv
            if existed:
                self._detach_key(key, self.kv[key].get("lease_id"))
                del self.kv[key]
                self.revision += 1
            resp = {"ok": True, "existed": existed}
            if req_id:
                self.dedup[req_id] = copy.deepcopy(resp)
                self._pending.pop(req_id, None)
                self._queue(req_id, resp)
            return
        if t == "cas":
            key = entry["key"]; expected = entry.get("expected"); new = entry.get("new")
            existed = key in self.kv
            prev = copy.deepcopy(self.kv[key]["value"]) if existed else None
            if _strict_eq(prev, expected):
                old_lease = self.kv[key].get("lease_id") if existed else None
                self.revision += 1
                ver = (int(self.kv[key]["version"]) + 1) if existed else 1
                self.kv[key] = {"value": copy.deepcopy(new), "mod_revision": self.revision,
                                "version": ver, "lease_id": old_lease}
                resp = {"ok": True, "swapped": True, "previous": prev}
            else:
                resp = {"ok": True, "swapped": False, "previous": prev}
            if req_id:
                self.dedup[req_id] = copy.deepcopy(resp)
                self._pending.pop(req_id, None)
                self._queue(req_id, resp)
            return
        if t == "txn":
            compares = entry.get("compare", [])
            succeeded = True
            for comp in compares:
                if not self._eval_compare(comp):
                    succeeded = False
                    break
            branch = entry.get("success", []) if succeeded else entry.get("failure", [])
            # lease pre-check on chosen branch
            for sub in branch:
                if sub.get("type") == "put" and sub.get("lease_id") is not None and sub["lease_id"] not in self.leases:
                    resp = {"ok": False, "error": "lease_not_found"}
                    if req_id:
                        self.dedup[req_id] = copy.deepcopy(resp)
                        self._pending.pop(req_id, None)
                        self._queue(req_id, resp)
                    return
            responses: list[dict[str, Any]] = []
            mutated = False
            prospective = self.revision + 1
            for sub in branch:
                st = sub.get("type")
                if st == "put":
                    key = sub["key"]; value = sub.get("value"); lease_id = sub.get("lease_id")
                    existed = key in self.kv
                    old_lease = self.kv[key].get("lease_id") if existed else None
                    if existed:
                        self._detach_key(key, old_lease)
                    ver = (int(self.kv[key]["version"]) + 1) if existed else 1
                    self.kv[key] = {"value": copy.deepcopy(value), "mod_revision": prospective,
                                    "version": ver, "lease_id": lease_id}
                    if lease_id is not None and lease_id in self.leases:
                        self.leases[lease_id]["keys"].add(key)
                    mutated = True
                    responses.append({"ok": True, "value": copy.deepcopy(value),
                                     "mod_revision": prospective, "version": ver})
                elif st == "delete":
                    key = sub["key"]
                    existed = key in self.kv
                    if existed:
                        self._detach_key(key, self.kv[key].get("lease_id"))
                        del self.kv[key]
                        mutated = True
                    responses.append({"ok": True, "existed": existed})
                elif st == "get":
                    key = sub["key"]
                    if key in self.kv:
                        responses.append({"ok": True, "found": True,
                                          "value": copy.deepcopy(self.kv[key]["value"]),
                                          "mod_revision": self.kv[key]["mod_revision"],
                                          "version": self.kv[key]["version"]})
                    else:
                        responses.append({"ok": True, "found": False, "value": None,
                                          "mod_revision": 0, "version": 0})
                else:
                    responses.append({"ok": False, "error": "unknown_sub_op"})
            if mutated:
                self.revision = prospective
            resp = {"ok": True, "succeeded": succeeded, "responses": responses}
            if req_id:
                self.dedup[req_id] = copy.deepcopy(resp)
                self._pending.pop(req_id, None)
                self._queue(req_id, resp)
            return
        if t == "lease_grant":
            lid = entry["lease_id"]; ttl = int(entry["ttl_ms"])
            if lid in self.leases:
                resp = {"ok": False, "error": "lease_exists"}
            else:
                self.leases[lid] = {"ttl_ms": ttl, "keys": set()}
                if self.role == "leader" and now_ms is not None and lid not in self._lease_deadlines:
                    self._lease_deadlines[lid] = now_ms + ttl
                resp = {"ok": True, "lease_id": lid, "ttl_ms": ttl}
            if req_id:
                self.dedup[req_id] = copy.deepcopy(resp)
                self._pending.pop(req_id, None)
                self._queue(req_id, resp)
            return
        if t == "lease_keepalive":
            lid = entry["lease_id"]
            if lid in self.leases:
                if self.role == "leader" and now_ms is not None:
                    self._lease_deadlines[lid] = now_ms + int(self.leases[lid]["ttl_ms"])
                resp = {"ok": True, "lease_id": lid, "ttl_ms": int(self.leases[lid]["ttl_ms"])}
            else:
                resp = {"ok": False, "error": "lease_not_found"}
            if req_id:
                self.dedup[req_id] = copy.deepcopy(resp)
                self._pending.pop(req_id, None)
                self._queue(req_id, resp)
            return
        if t == "lease_revoke":
            lid = entry["lease_id"]
            if lid in self.leases:
                keys = sorted(self.leases[lid]["keys"])
                deleted = []
                for k in keys:
                    if k in self.kv:
                        del self.kv[k]
                        deleted.append(k)
                del self.leases[lid]
                if deleted:
                    self.revision += 1
                resp = {"ok": True, "revoked": True, "deleted_keys": sorted(deleted)}
            else:
                resp = {"ok": True, "revoked": False, "deleted_keys": []}
            self._lease_deadlines.pop(lid, None)
            if req_id:
                self.dedup[req_id] = copy.deepcopy(resp)
                self._pending.pop(req_id, None)
                self._queue(req_id, resp)
            return

    def _eval_compare(self, comp: dict[str, Any]) -> bool:
        key = comp.get("key")
        target = comp.get("target")
        op = comp.get("op")
        cmp_val = comp.get("value")
        if key in self.kv:
            e = self.kv[key]
            if target == "value":
                actual = e["value"]
            elif target == "exists":
                actual = True
            elif target == "version":
                actual = e["version"]
            elif target == "mod_revision":
                actual = e["mod_revision"]
            else:
                return False
        else:
            if target == "value":
                actual = None
            elif target == "exists":
                actual = False
            elif target == "version":
                actual = 0
            elif target == "mod_revision":
                actual = 0
            else:
                return False
        if op == "=":
            return _strict_eq(actual, cmp_val)
        if op == "!=":
            return not _strict_eq(actual, cmp_val)
        # ordering: False if either None or bool
        if actual is None or cmp_val is None or isinstance(actual, bool) or isinstance(cmp_val, bool):
            return False
        try:
            if op == "<":
                return actual < cmp_val  # type: ignore
            if op == "<=":
                return actual <= cmp_val  # type: ignore
            if op == ">":
                return actual > cmp_val  # type: ignore
            if op == ">=":
                return actual >= cmp_val  # type: ignore
        except Exception:
            return False
        return False

    def _apply_up_to_commit(self, now_ms: int) -> list[Message]:
        """Apply committed entries; returns outgoing msgs (auto-final, read heartbeats)."""
        outgoing: list[Message] = []
        applied_any = False
        final_applied_excluding_self = False
        while self.last_applied < self.commit_index:
            nxt = self.last_applied + 1
            entry = self._entry_at(nxt)
            if entry is None:
                break
            self.last_applied = nxt
            applied_any = True
            if entry.get("type") == "config_final":
                members = sorted(set(entry.get("members", [])))
                if self.role == "leader" and self.node_id not in members:
                    final_applied_excluding_self = True
            self._apply_entry(entry, now_ms)
        if applied_any:
            # persist state after apply (snapshot may persist itself)
            self._maybe_snapshot()
            # _maybe_snapshot persists only if snapshot made; otherwise persist here
            if not (self.last_applied - self.snapshot_index >= self.snapshot_threshold and False):
                pass
            # Ensure persisted unless snapshot just persisted (snapshot persist covers state)
            # To be safe, persist if we didn't just snapshot: detect by checking?
            # Simpler: always persist after apply batch (idempotent)
            self._persist()
        # auto-final: leader, latest config joint, joint committed
        if self.role == "leader":
            cfg = self._latest_config()
            if cfg.get("kind") == "joint":
                # find most recent committed joint entry (scan backwards)
                appended_final = False
                for idx in range(self.commit_index, self.snapshot_index, -1):
                    e = self._entry_at(idx)
                    if e and e.get("type") == "config_joint":
                        final_entry = {"term": self.current_term, "type": "config_final",
                                       "members": sorted(set(cfg.get("new", []))),
                                       "req_id": e.get("req_id")}
                        self.log.append(final_entry)
                        self._persist()
                        outgoing.extend(self._replicate_to(self._config_members_union(cfg)))
                        appended_final = True
                        break
                if not appended_final and self.snapshot_config.get("kind") == "joint" and self.commit_index >= self.snapshot_index:
                    # joint was snapshotted before final; complete it without client req
                    final_entry = {"term": self.current_term, "type": "config_final",
                                   "members": sorted(set(cfg.get("new", []))), "req_id": None}
                    self.log.append(final_entry)
                    self._persist()
                    outgoing.extend(self._replicate_to(self._config_members_union(cfg)))
            # serve pending reads that became ready
            outgoing.extend(self._check_pending_reads(now_ms, outgoing))
        else:
            # followers: check reads not applicable (only leader serves)
            pass
        if final_applied_excluding_self and self.role == "leader":
            # success already queued by config_final apply
            self._step_down(now_ms, leader_id=None, persist_term=False)
        return outgoing

    def _check_pending_reads(self, now_ms: int, existing_out: list[Message] | None = None) -> list[Message]:
        out: list[Message] = []
        for req_id, pr in list(self._pending_reads.items()):
            if pr.get("phase") == "wait_commit":
                if self.last_applied >= pr["read_index"]:
                    pr["phase"] = "heartbeat"
                    pr["votes"] = {self.node_id}
                    pr["heartbeat_sent"] = True
                    out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
            elif pr.get("phase") == "heartbeat":
                if self.last_applied >= pr["read_index"] and self._has_quorum(pr["votes"], self._latest_config()):
                    key = pr["key"]
                    if key in self.kv:
                        resp = {"ok": True, "found": True, "value": copy.deepcopy(self.kv[key]["value"]),
                                "revision": self.revision, "mod_revision": self.kv[key]["mod_revision"],
                                "version": self.kv[key]["version"]}
                    else:
                        resp = {"ok": True, "found": False, "value": None,
                                "revision": self.revision, "mod_revision": 0, "version": 0}
                    del self._pending_reads[req_id]
                    self._queue(req_id, resp)
        return out

    def _step_down(self, now_ms: int, leader_id: str | None = None, persist_term: bool = False,
                   transfer_success: bool = False, preserve_transfer: bool = False) -> None:
        was_leader = self.role == "leader"
        self.role = "follower"
        self.leader_id = leader_id
        self._prevoting = False
        self._votes = set()
        self._lease_deadlines = {}
        self.next_index = {}
        self.match_index = {}
        # fail pending reads
        for req_id in list(self._pending_reads.keys()):
            self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": leader_id})
        self._pending_reads = {}
        # fail pending log requests (transfer success handled by caller before calling)
        if was_leader:
            for req_id in list(self._pending.keys()):
                self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": leader_id})
            self._pending = {}
        if self._transfer and not transfer_success and not preserve_transfer:
            tr = self._transfer
            self._transfer = None
            if tr.get("req_id"):
                self._queue(tr["req_id"], {"ok": False, "error": "transfer_timeout"})
        self._reset_election_timer(now_ms)
        if persist_term:
            self._persist()

    # ---------- replication ----------
    def _build_ae_for(self, peer: str) -> Message | None:
        if self.role != "leader":
            return None
        ni = self.next_index.get(peer, self._last_log_index() + 1)
        if ni <= self.snapshot_index:
            payload = {
                "term": self.current_term,
                "snapshot_index": self.snapshot_index,
                "snapshot_term": self.snapshot_term,
                "kv": copy.deepcopy(self.kv),
                "revision": self.revision,
                "leases": self._serialize_leases(),
                "dedup": copy.deepcopy(self.dedup),
                "applied_config": copy.deepcopy(self.snapshot_config),
            }
            return Message(src=self.node_id, dst=peer, kind="InstallSnapshot", payload=payload)
        prev_idx = ni - 1
        entries = []
        for idx in range(ni, self._last_log_index() + 1):
            e = self._entry_at(idx)
            if e:
                entries.append(copy.deepcopy(e))
        payload = {
            "term": self.current_term,
            "prev_log_index": prev_idx,
            "prev_log_term": self._term_at(prev_idx) if prev_idx >= 0 else 0,
            "entries": entries,
            "leader_commit": self.commit_index,
        }
        return Message(src=self.node_id, dst=peer, kind="AppendEntries", payload=payload)

    def _replicate_to(self, peers: list[str]) -> list[Message]:
        out: list[Message] = []
        for p in peers:
            if p == self.node_id:
                continue
            m = self._build_ae_for(p)
            if m:
                out.append(m)
        return out

    def _append_entry(self, entry: dict[str, Any]) -> None:
        entry["term"] = self.current_term
        self.log.append(entry)
        self.match_index[self.node_id] = self._last_log_index()

    def _try_advance_commit(self, now_ms: int) -> list[Message]:
        if self.role != "leader":
            return []
        # find largest N > commit with term==current and quorum
        for n in range(self._last_log_index(), self.commit_index, -1):
            e = self._entry_at(n)
            if not e or int(e.get("term", 0)) != self.current_term:
                continue
            votes: set[str] = set()
            for m in self._config_members_union(self._latest_config()):
                if m == self.node_id:
                    if self._last_log_index() >= n:
                        votes.add(m)
                elif self.match_index.get(m, 0) >= n:
                    votes.add(m)
            if self._has_quorum(votes, self._latest_config()):
                if n > self.commit_index:
                    self.commit_index = n
                    return self._apply_up_to_commit(now_ms)
                break
        return []


    def _self_commit(self, now_ms: int) -> list[Message]:
        """Advance commit immediately if self alone forms a quorum (single-node)."""
        if self.role == "leader" and self._has_quorum({self.node_id}, self._latest_config()):
            return self._try_advance_commit(now_ms)
        return []

    def _become_leader(self, now_ms: int) -> list[Message]:
        if self.node_id not in self._config_members_union(self._latest_config()):
            self.role = "follower"
            return []
        self.role = "leader"
        self.leader_id = self.node_id
        self._prevoting = False
        self._votes = set()
        self._last_heartbeat = now_ms
        cfg = self._latest_config()
        for m in self._config_members_union(cfg):
            if m == self.node_id:
                self.match_index[m] = self._last_log_index()
            else:
                self.next_index[m] = self._last_log_index() + 1
                self.match_index[m] = 0
        # arm lease deadlines
        for lid, lv in self.leases.items():
            self._lease_deadlines[lid] = now_ms + int(lv["ttl_ms"])
        # append noop
        self._append_entry({"type": "noop", "req_id": None})
        self._persist()
        out = self._try_advance_commit(now_ms)
        out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
        return out

    def _start_election(self, now_ms: int) -> list[Message]:
        if self.node_id not in self._config_members_union(self._latest_config()):
            self._prevoting = False
            self.role = "follower"
            self._reset_election_timer(now_ms)
            return []
        self.current_term += 1
        self.voted_for = self.node_id
        self.role = "candidate"
        self.leader_id = None
        self._prevoting = False
        self._votes = {self.node_id}
        self._reset_election_timer(now_ms)
        self._persist()
        if self._has_quorum(self._votes, self._latest_config()):
            return self._become_leader(now_ms)
        peers = self._config_members_union(self._latest_config())
        out = []
        for p in peers:
            if p == self.node_id:
                continue
            out.append(Message(src=self.node_id, dst=p, kind="RequestVote",
                               payload={"term": self.current_term,
                                        "last_log_index": self._last_log_index(),
                                        "last_log_term": self._last_log_term()}))
        return out

    def _start_prevote(self, now_ms: int) -> list[Message]:
        if self.node_id not in self._config_members_union(self._latest_config()):
            self._prevoting = False
            self._reset_election_timer(now_ms)
            return []
        self._prevoting = True
        self.role = "follower"
        self._prevote_term = self.current_term + 1
        self._prevote_deadline = now_ms + self._rand_election_timeout()
        votes: set[str] = set()
        if self.node_id in self._config_members_union(self._latest_config()):
            votes.add(self.node_id)
        self._prevote_votes = votes
        if self._has_quorum(votes, self._latest_config()):
            return self._start_election(now_ms)
        peers = self._config_members_union(self._latest_config())
        out = []
        for p in peers:
            if p == self.node_id:
                continue
            out.append(Message(src=self.node_id, dst=p, kind="PreVote",
                               payload={"term": self._prevote_term,
                                        "last_log_index": self._last_log_index(),
                                        "last_log_term": self._last_log_term()}))
        return out

    def _committed_in_current_term(self) -> bool:
        for idx in range(max(self.snapshot_index, 1), self.commit_index + 1):
            if idx == self.snapshot_index:
                if self.snapshot_term == self.current_term:
                    return True
            else:
                e = self._entry_at(idx)
                if e and int(e.get("term", 0)) == self.current_term:
                    return True
        return False

    def _config_in_progress(self) -> bool:
        cfg = self._latest_config()
        if cfg.get("kind") == "joint":
            return True
        for idx in range(self.snapshot_index + 1, self._last_log_index() + 1):
            if idx > self.commit_index:
                e = self._entry_at(idx)
                if e and e.get("type") in ("config_joint", "config_final"):
                    return True
        if not self._committed_in_current_term():
            return True
        return False

    def _lease_live_check(self, lease_id: str, now_ms: int) -> bool:
        # applied lease
        if lease_id in self.leases:
            dl = self._lease_deadlines.get(lease_id)
            if dl is not None and dl <= now_ms:
                return False
            return True
        # pending grant in unapplied log
        for idx in range(self.last_applied + 1, self._last_log_index() + 1):
            e = self._entry_at(idx)
            if e and e.get("type") == "lease_grant" and e.get("lease_id") == lease_id:
                return True
        return False

    def _lease_pending_grant(self, lease_id: str) -> bool:
        for idx in range(self.last_applied + 1, self._last_log_index() + 1):
            e = self._entry_at(idx)
            if e and e.get("type") == "lease_grant" and e.get("lease_id") == lease_id:
                return True
        return False

    def _maybe_timeout_now(self, now_ms: int) -> list[Message]:
        if not self._transfer or self._transfer.get("timeout_now_sent"):
            return []
        target = self._transfer.get("target")
        if target and self.match_index.get(target, 0) >= self._last_log_index():
            self._transfer["timeout_now_sent"] = True
            return [Message(src=self.node_id, dst=target, kind="TimeoutNow",
                            payload={"term": self.current_term})]
        return []

    # ---------- main API ----------
    def on_tick(self, now_ms: int) -> list[Message]:
        self._init_timers(now_ms)
        out: list[Message] = []
        if self.role != "leader" and self._transfer and now_ms - int(self._transfer.get("start_ms", now_ms)) >= 700:
            tr = self._transfer
            self._transfer = None
            self._queue(tr["req_id"], {"ok": False, "error": "transfer_timeout"})
        if self.role == "leader":
            # transfer handling
            if self._transfer:
                if now_ms - int(self._transfer.get("start_ms", now_ms)) >= 700:
                    tr = self._transfer
                    self._transfer = None
                    self._queue(tr["req_id"], {"ok": False, "error": "transfer_timeout"})
                else:
                    # drive target catch-up frequently
                    if now_ms - int(self._transfer.get("last_send_ms", 0)) >= 10:
                        self._transfer["last_send_ms"] = now_ms
                        m = self._build_ae_for(self._transfer["target"])
                        if m:
                            out.append(m)
                    out.extend(self._maybe_timeout_now(now_ms))
            # lease expiry
            if not self._transfer:
                for lid, dl in list(self._lease_deadlines.items()):
                    if dl <= now_ms and lid in self.leases:
                        # append expire entry
                        self._lease_deadlines.pop(lid, None)
                        self._append_entry({"type": "lease_expire", "req_id": None, "lease_id": lid})
                        self._persist()
                        out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
            # pending reads timeout
            for req_id, pr in list(self._pending_reads.items()):
                if now_ms - int(pr.get("start_ms", now_ms)) > 600:
                    del self._pending_reads[req_id]
                    self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": self.leader_id})
            if now_ms - self._last_heartbeat >= self.HEARTBEAT_MS:
                self._last_heartbeat = now_ms
                out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
        else:
            if self._prevoting:
                if now_ms >= self._prevote_deadline:
                    self._prevoting = False
                    self._reset_election_timer(now_ms)
            elif self.role == "candidate":
                if now_ms >= self._election_deadline:
                    out.extend(self._start_prevote(now_ms))
            else:  # follower
                if now_ms >= self._election_deadline:
                    out.extend(self._start_prevote(now_ms))
        return out

    def on_message(self, now_ms: int, msg: Message) -> list[Message]:
        self._init_timers(now_ms)
        kind = msg.kind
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
        next_term = int(p.get("term", 0))
        granted = False
        if msg.src not in self._config_members_union(self._latest_config()):
            return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp",
                            payload={"term": self.current_term, "vote_granted": False})]
        if self.role != "leader" and next_term > self.current_term:
            if self._last_leader_contact is not None and (now_ms - self._last_leader_contact) < self.MIN_ELECTION_TIMEOUT:
                granted = False
            elif self._log_up_to_date(int(p.get("last_log_index", 0)), int(p.get("last_log_term", 0))):
                granted = True
                self._reset_election_timer(now_ms)
        return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp",
                        payload={"term": self.current_term, "vote_granted": granted})]

    def _handle_prevote_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            self.current_term = int(p["term"])
            self.voted_for = None
            self._prevoting = False
            self.role = "follower"
            self.leader_id = None
            self._persist()
            self._reset_election_timer(now_ms)
            return []
        if not self._prevoting:
            return []
        if p.get("vote_granted"):
            self._prevote_votes.add(msg.src)
            if self._has_quorum(self._prevote_votes, self._latest_config()):
                return self._start_election(now_ms)
        return []

    def _handle_request_vote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        cand_term = int(p.get("term", 0))
        granted = False
        changed = False
        was_leader = self.role == "leader"
        if cand_term < self.current_term:
            granted = False
        else:
            if cand_term > self.current_term:
                # Keep transfer pending until target actually becomes leader (AE)
                # so success is reported only on handoff.
                if was_leader and not (self._transfer and self._transfer.get("target") == msg.src):
                    for req_id in list(self._pending.keys()):
                        self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": None})
                    self._pending = {}
                    for req_id in list(self._pending_reads.keys()):
                        self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": None})
                    self._pending_reads = {}
                    if self._transfer:
                        tr = self._transfer
                        self._transfer = None
                        self._queue(tr["req_id"], {"ok": False, "error": "transfer_timeout"})
                self.current_term = cand_term
                self.voted_for = None
                self.role = "follower"
                self.leader_id = None
                self._prevoting = False
                self._lease_deadlines = {}
                changed = True
            if msg.src in self._config_members_union(self._latest_config()) and \
               (self.voted_for is None or self.voted_for == msg.src) and \
               self._log_up_to_date(int(p.get("last_log_index", 0)), int(p.get("last_log_term", 0))):
                self.voted_for = msg.src
                granted = True
                changed = True
                self._reset_election_timer(now_ms)
                self._prevoting = False
                if self.role == "leader":
                    self.role = "follower"
                    self.leader_id = None
            else:
                if self.role == "leader":
                    # leader denies, no step down unless term higher (handled)
                    pass
                elif self.role == "candidate":
                    # candidate with same term denies
                    pass
        if changed:
            # persist before RPC (resp)
            self._persist()
        # If we stepped down from leader due to higher term, fail pending (but resp still sent)
        if cand_term > 0 and self.role == "follower" and self._transfer is None:
            pass
        return [Message(src=self.node_id, dst=msg.src, kind="RequestVoteResp",
                        payload={"term": self.current_term, "vote_granted": granted})]

    def _handle_request_vote_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            preserve = bool(self._transfer and self._transfer.get("target") == msg.src)
            self.current_term = int(p["term"])
            self.voted_for = None
            self._persist()
            self._step_down(now_ms, leader_id=None, preserve_transfer=preserve)
            return []
        if self.role != "candidate":
            return []
        if p.get("vote_granted"):
            self._votes.add(msg.src)
            if self._has_quorum(self._votes, self._latest_config()):
                return self._become_leader(now_ms)
        return []

    def _handle_timeout_now(self, now_ms: int, msg: Message) -> list[Message]:
        if self.role == "leader" or self.node_id not in self._config_members_union(self._latest_config()):
            return []
        sender_term = int(msg.payload.get("term", 0))
        # force election: new term = max(current+1, sender+1)
        new_term = max(self.current_term + 1, sender_term + 1)
        self.current_term = new_term
        self.voted_for = self.node_id
        self.role = "candidate"
        self.leader_id = None
        self._prevoting = False
        self._votes = {self.node_id}
        self._reset_election_timer(now_ms)
        self._persist()
        if self._has_quorum(self._votes, self._latest_config()):
            return self._become_leader(now_ms)
        out = []
        for peer in self._config_members_union(self._latest_config()):
            if peer == self.node_id:
                continue
            out.append(Message(src=self.node_id, dst=peer, kind="RequestVote",
                               payload={"term": self.current_term,
                                        "last_log_index": self._last_log_index(),
                                        "last_log_term": self._last_log_term()}))
        return out

    def _handle_append_entries(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp",
                            payload={"term": self.current_term, "success": False,
                                     "match_index": self._last_log_index(),
                                     "last_log_index": self._last_log_index(),
                                     "last_log_term": self._last_log_term()})]
        # term >=
        was_leader = self.role == "leader"
        term_changed = term > self.current_term
        if term_changed:
            self.current_term = term
            self.voted_for = None
        if was_leader or self.role == "candidate" or self._prevoting:
            # stepping down due to leader contact
            # preserve transfer success detection: if sender is transfer target, queue success
            transfer_success = False
            if was_leader and self._transfer and self._transfer.get("target") == msg.src:
                tr = self._transfer
                self._transfer = None
                self._queue(tr["req_id"], {"ok": True, "new_leader": msg.src})
                transfer_success = True
            self.role = "follower"
            self.leader_id = msg.src
            self._prevoting = False
            self._votes = set()
            self._lease_deadlines = {}
            if not transfer_success and was_leader:
                # fail pending
                for req_id in list(self._pending.keys()):
                    self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": msg.src})
                self._pending = {}
                for req_id in list(self._pending_reads.keys()):
                    self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": msg.src})
                self._pending_reads = {}
                if self._transfer:
                    tr = self._transfer
                    self._transfer = None
                    self._queue(tr["req_id"], {"ok": False, "error": "transfer_timeout"})
            self.next_index = {}
            self.match_index = {}
        else:
            if self._transfer and self._transfer.get("target") == msg.src:
                tr = self._transfer
                self._transfer = None
                self._queue(tr["req_id"], {"ok": True, "new_leader": msg.src})
            self.role = "follower"
            self.leader_id = msg.src
            self._prevoting = False
        self._last_leader_contact = now_ms
        self._reset_election_timer(now_ms)

        prev_idx = int(p.get("prev_log_index", 0))
        prev_term = int(p.get("prev_log_term", 0))
        entries = p.get("entries", [])
        # consistency check
        ok = True
        if prev_idx < self.snapshot_index:
            # accept if entries after snapshot can be checked; if prev_idx < snapshot, skip overlapping
            ok = True
        elif prev_idx == self.snapshot_index:
            if self.snapshot_term != prev_term and prev_idx != 0:
                ok = False
            # if prev_idx==0 snapshot_term 0 fine
        elif prev_idx > self._last_log_index():
            ok = False
        else:
            if self._term_at(prev_idx) != prev_term:
                ok = False
        if not ok:
            if term_changed:
                self._persist()
            return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp",
                            payload={"term": self.current_term, "success": False,
                                     "match_index": self._last_log_index(),
                                     "last_log_index": self._last_log_index(),
                                     "last_log_term": self._last_log_term()})]
        log_changed = False
        # apply entries
        for i, e in enumerate(entries):
            idx = prev_idx + 1 + i
            if idx <= self.snapshot_index:
                continue
            off = idx - self.snapshot_index - 1
            if off < len(self.log):
                if int(self.log[off].get("term", 0)) != int(e.get("term", 0)):
                    # truncate from idx onward
                    self.log = self.log[:off]
                    self.log.extend(copy.deepcopy(entries[i:]))
                    log_changed = True
                    break
                # else same term: assume same entry, skip
            else:
                # append remaining
                self.log.extend(copy.deepcopy(entries[i:]))
                log_changed = True
                break
        leader_commit = int(p.get("leader_commit", 0))
        commit_changed = False
        if leader_commit > self.commit_index:
            new_commit = min(leader_commit, self._last_log_index())
            if new_commit > self.commit_index:
                self.commit_index = new_commit
                commit_changed = True
        if term_changed or log_changed or commit_changed:
            # apply if commit advanced
            if commit_changed:
                self._apply_up_to_commit(now_ms)
                # _apply_up_to_commit persists
            else:
                self._persist()
        # resp after persist
        return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp",
                        payload={"term": self.current_term, "success": True,
                                 "match_index": self._last_log_index(),
                                 "last_log_index": self._last_log_index(),
                                 "last_log_term": self._last_log_term()})]

    def _handle_append_entries_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            preserve = bool(self._transfer and self._transfer.get("target") == msg.src)
            self.current_term = int(p["term"])
            self.voted_for = None
            self._persist()
            self._step_down(now_ms, leader_id=None, preserve_transfer=preserve)
            return []
        if self.role != "leader":
            return []
        if p.get("success"):
            self.match_index[msg.src] = int(p.get("match_index", 0))
            self.next_index[msg.src] = int(p.get("match_index", 0)) + 1
            out = self._try_advance_commit(now_ms)
            # pending read votes
            for pr in list(self._pending_reads.values()):
                if pr.get("phase") == "heartbeat":
                    pr["votes"].add(msg.src)
            out.extend(self._check_pending_reads(now_ms))
            out.extend(self._maybe_timeout_now(now_ms))
            return out
        else:
            # failure: backtrack using hint
            hint = int(p.get("last_log_index", self.next_index.get(msg.src, 1) - 1))
            new_next = min(self.next_index.get(msg.src, hint + 1) - 1, hint + 1)
            if new_next < 1:
                new_next = 1
            self.next_index[msg.src] = new_next
            m = self._build_ae_for(msg.src)
            return [m] if m else []
        return []

    def _handle_install_snapshot(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                            payload={"term": self.current_term, "success": False,
                                     "match_index": self._last_log_index(),
                                     "last_log_index": self._last_log_index()})]
        was_leader = self.role == "leader"
        term_changed = term > self.current_term
        if term_changed:
            self.current_term = term
            self.voted_for = None
        # step down to follower
        if was_leader:
            transfer_success = False
            if self._transfer and self._transfer.get("target") == msg.src:
                tr = self._transfer
                self._transfer = None
                self._queue(tr["req_id"], {"ok": True, "new_leader": msg.src})
                transfer_success = True
            self.role = "follower"
            self.leader_id = msg.src
            if not transfer_success:
                for req_id in list(self._pending.keys()):
                    self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": msg.src})
                self._pending = {}
                for req_id in list(self._pending_reads.keys()):
                    self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": msg.src})
                self._pending_reads = {}
                if self._transfer:
                    tr = self._transfer
                    self._transfer = None
                    self._queue(tr["req_id"], {"ok": False, "error": "transfer_timeout"})
            self._lease_deadlines = {}
        else:
            self.role = "follower"
            self.leader_id = msg.src
        self._prevoting = False
        self._last_leader_contact = now_ms
        self._reset_election_timer(now_ms)
        snap_idx = int(p.get("snapshot_index", 0))
        if snap_idx <= self.commit_index or snap_idx <= self.snapshot_index:
            if term_changed:
                self._persist()
            return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                            payload={"term": self.current_term, "success": True,
                                     "match_index": self.snapshot_index,
                                     "last_log_index": self._last_log_index()})]
        old_snapshot = self.snapshot_index
        # decide keep log entries after snap_idx if term matches
        keep_entries: list[dict[str, Any]] = []
        if snap_idx <= self._last_log_index() and self._term_at(snap_idx) == int(p.get("snapshot_term", 0)):
            # entries after snap_idx
            start_off = snap_idx - old_snapshot
            if start_off < len(self.log):
                keep_entries = self.log[start_off:]
            # note log[start_off] corresponds to index snap_idx+1? Check: old_snapshot+len... off for idx = idx-old-1, so idx=snap+1 => off=snap-old . correct
        self.snapshot_index = snap_idx
        self.snapshot_term = int(p.get("snapshot_term", 0))
        self.kv = copy.deepcopy(p.get("kv", {}))
        self.revision = int(p.get("revision", 0))
        raw_leases = p.get("leases", {})
        self.leases = {}
        for lid, v in raw_leases.items():
            self.leases[lid] = {"ttl_ms": int(v.get("ttl_ms", 0)), "keys": set(v.get("keys", []))}
        self.dedup = copy.deepcopy(p.get("dedup", {}))
        cfg = copy.deepcopy(p.get("applied_config", {"kind": "single", "members": sorted(self.cluster_members)}))
        self.snapshot_config = copy.deepcopy(cfg)
        self.applied_config = copy.deepcopy(cfg)
        self.log = keep_entries
        self.commit_index = snap_idx
        self.last_applied = snap_idx
        self._persist()
        return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                        payload={"term": self.current_term, "success": True,
                                 "match_index": snap_idx, "last_log_index": self._last_log_index()})]

    def _handle_install_snapshot_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            preserve = bool(self._transfer and self._transfer.get("target") == msg.src)
            self.current_term = int(p["term"])
            self.voted_for = None
            self._persist()
            self._step_down(now_ms, leader_id=None, preserve_transfer=preserve)
            return []
        if self.role != "leader":
            return []
        if p.get("success"):
            self.match_index[msg.src] = int(p.get("match_index", 0))
            self.next_index[msg.src] = int(p.get("match_index", 0)) + 1
            out = self._try_advance_commit(now_ms)
            for pr in self._pending_reads.values():
                if pr.get("phase") == "heartbeat":
                    pr["votes"].add(msg.src)
            out.extend(self._check_pending_reads(now_ms))
            out.extend(self._maybe_timeout_now(now_ms))
            # retry AE to follower
            m = self._build_ae_for(msg.src)
            if m:
                out.append(m)
            return out
        return []

    # ---------- client ----------
    def client_request(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        self._init_timers(now_ms)
        if self.role != "leader":
            return ({"ok": False, "error": "not_leader", "leader_hint": self.leader_id}, [])
        op_type = op.get("type")
        mutating = op_type in ("put", "delete", "cas", "txn", "lease_grant", "lease_keepalive",
                               "lease_revoke", "config_add", "config_remove", "config_set", "transfer_leader")
        if self._transfer and mutating:
            return ({"ok": False, "error": "transfer_in_progress"}, [])
        # dedup for log ops
        if op_type != "get" and req_id in self.dedup:
            return (copy.deepcopy(self.dedup[req_id]), [])
        if req_id in self._pending:
            return (None, [])
        # scan unapplied log for duplicate req_id
        if op_type != "get":
            for idx in range(self.last_applied + 1, self._last_log_index() + 1):
                e = self._entry_at(idx)
                if e and e.get("req_id") == req_id:
                    self._pending[req_id] = {"entry_index": idx, "op_type": op_type}
                    return (None, [])
        if op_type == "get":
            return self._handle_get(now_ms, req_id, op)
        if op_type == "put":
            lease_id = op.get("lease_id")
            if lease_id is not None and not self._lease_live_check(lease_id, now_ms):
                return ({"ok": False, "error": "lease_not_found"}, [])
            entry = {"type": "put", "req_id": req_id, "key": op["key"],
                     "value": copy.deepcopy(op.get("value")), "lease_id": lease_id}
            self._pending[req_id] = {"entry_index": self._last_log_index() + 1, "op_type": op_type}
            self._append_entry(entry)
            self._persist()
            out = self._self_commit(now_ms)
            out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
            return (None, out)
        if op_type == "delete":
            entry = {"type": "delete", "req_id": req_id, "key": op["key"]}
            self._pending[req_id] = {"entry_index": self._last_log_index() + 1, "op_type": op_type}
            self._append_entry(entry)
            self._persist()
            out = self._self_commit(now_ms)
            out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
            return (None, out)
        if op_type == "cas":
            entry = {"type": "cas", "req_id": req_id, "key": op["key"],
                     "expected": copy.deepcopy(op.get("expected")), "new": copy.deepcopy(op.get("new"))}
            self._pending[req_id] = {"entry_index": self._last_log_index() + 1, "op_type": op_type}
            self._append_entry(entry)
            self._persist()
            out = self._self_commit(now_ms)
            out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
            return (None, out)
        if op_type == "txn":
            entry = {"type": "txn", "req_id": req_id,
                     "compare": copy.deepcopy(op.get("compare", [])),
                     "success": copy.deepcopy(op.get("success", [])),
                     "failure": copy.deepcopy(op.get("failure", []))}
            self._pending[req_id] = {"entry_index": self._last_log_index() + 1, "op_type": op_type}
            self._append_entry(entry)
            self._persist()
            out = self._self_commit(now_ms)
            out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
            return (None, out)
        if op_type == "lease_grant":
            lid = op["lease_id"]; ttl = op.get("ttl_ms")
            if not isinstance(ttl, int) or isinstance(ttl, bool) or ttl <= 0:
                return ({"ok": False, "error": "invalid_ttl"}, [])
            if lid in self.leases or self._lease_pending_grant(lid):
                return ({"ok": False, "error": "lease_exists"}, [])
            entry = {"type": "lease_grant", "req_id": req_id, "lease_id": lid, "ttl_ms": ttl}
            self._pending[req_id] = {"entry_index": self._last_log_index() + 1, "op_type": op_type}
            self._append_entry(entry)
            self._lease_deadlines[lid] = now_ms + ttl
            self._persist()
            out = self._self_commit(now_ms)
            out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
            return (None, out)
        if op_type == "lease_keepalive":
            lid = op["lease_id"]
            if not self._lease_live_check(lid, now_ms):
                return ({"ok": False, "error": "lease_not_found"}, [])
            ttl = int(self.leases[lid]["ttl_ms"]) if lid in self.leases else None
            entry = {"type": "lease_keepalive", "req_id": req_id, "lease_id": lid}
            self._pending[req_id] = {"entry_index": self._last_log_index() + 1, "op_type": op_type}
            self._append_entry(entry)
            if ttl is not None:
                self._lease_deadlines[lid] = now_ms + ttl
            self._persist()
            out = self._self_commit(now_ms)
            out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
            return (None, out)
        if op_type == "lease_revoke":
            entry = {"type": "lease_revoke", "req_id": req_id, "lease_id": op["lease_id"]}
            self._pending[req_id] = {"entry_index": self._last_log_index() + 1, "op_type": op_type}
            self._append_entry(entry)
            self._lease_deadlines.pop(op["lease_id"], None)
            self._persist()
            out = self._self_commit(now_ms)
            out.extend(self._replicate_to(self._config_members_union(self._latest_config())))
            return (None, out)
        if op_type == "config_add":
            return self._handle_config_add(now_ms, req_id, op)
        if op_type == "config_remove":
            return self._handle_config_remove(now_ms, req_id, op)
        if op_type == "config_set":
            return self._handle_config_set(now_ms, req_id, op)
        if op_type == "transfer_leader":
            return self._handle_transfer(now_ms, req_id, op)
        return ({"ok": False, "error": "unknown_op"}, [])

    def _handle_get(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        key = op["key"]
        # if already pending read duplicate
        if req_id in self._pending_reads:
            return (None, [])
        if not self._committed_in_current_term():
            # append noop barrier
            entry = {"type": "noop", "req_id": None}
            self._append_entry(entry)
            self._persist()
            noop_index = self._last_log_index()
            self._self_commit(now_ms)
            if self.last_applied >= noop_index and self._has_quorum({self.node_id}, self._latest_config()):
                if key in self.kv:
                    return ({"ok": True, "found": True, "value": copy.deepcopy(self.kv[key]["value"]),
                             "revision": self.revision, "mod_revision": self.kv[key]["mod_revision"],
                             "version": self.kv[key]["version"]}, [])
                return ({"ok": True, "found": False, "value": None, "revision": self.revision,
                         "mod_revision": 0, "version": 0}, [])
            self._pending_reads[req_id] = {"key": key, "read_index": noop_index,
                                           "phase": "wait_commit", "votes": set(), "start_ms": now_ms,
                                           "heartbeat_sent": False}
            return (None, self._replicate_to(self._config_members_union(self._latest_config())))
        read_index = self.commit_index
        # single-node / quorum already self?
        pr = {"key": key, "read_index": read_index, "phase": "heartbeat",
              "votes": {self.node_id}, "start_ms": now_ms, "heartbeat_sent": True}
        if self._has_quorum(pr["votes"], self._latest_config()) and self.last_applied >= read_index:
            if key in self.kv:
                return ({"ok": True, "found": True, "value": copy.deepcopy(self.kv[key]["value"]),
                         "revision": self.revision, "mod_revision": self.kv[key]["mod_revision"],
                         "version": self.kv[key]["version"]}, [])
            return ({"ok": True, "found": False, "value": None, "revision": self.revision,
                     "mod_revision": 0, "version": 0}, [])
        self._pending_reads[req_id] = pr
        return (None, self._replicate_to(self._config_members_union(self._latest_config())))

    def _append_joint(self, now_ms: int, req_id: str, old: list[str], new: list[str]) -> tuple[dict[str, Any] | None, list[Message]]:
        # initialize next_index for new peers not previously known
        for m in new:
            if m != self.node_id and m not in self.next_index:
                self.next_index[m] = self.snapshot_index + 1
                self.match_index[m] = 0
        entry = {"type": "config_joint", "req_id": req_id, "old": sorted(set(old)), "new": sorted(set(new))}
        self._pending[req_id] = {"entry_index": self._last_log_index() + 1, "op_type": "config"}
        self._append_entry(entry)
        self._persist()
        out = self._self_commit(now_ms)
        out.extend(self._replicate_to(sorted(set(old) | set(new))))
        return (None, out)

    def _handle_config_add(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        target = op["node_id"]
        cfg = self._latest_config()
        if cfg.get("kind") == "joint" or self._config_in_progress():
            return ({"ok": False, "error": "config_in_progress"}, [])
        old = sorted(set(cfg.get("members", [])))
        if target in old:
            return ({"ok": True, "members": old}, [])
        new = sorted(set(old) | {target})
        return self._append_joint(now_ms, req_id, old, new)

    def _handle_config_remove(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        target = op["node_id"]
        cfg = self._latest_config()
        if cfg.get("kind") == "joint" or self._config_in_progress():
            return ({"ok": False, "error": "config_in_progress"}, [])
        old = sorted(set(cfg.get("members", [])))
        if target not in old:
            return ({"ok": True, "members": old}, [])
        if len(old) <= 1:
            return ({"ok": False, "error": "cannot_remove_last"}, [])
        new = sorted(set(old) - {target})
        if not new:
            return ({"ok": False, "error": "cannot_remove_last"}, [])
        return self._append_joint(now_ms, req_id, old, new)

    def _handle_config_set(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        new_raw = op.get("members", [])
        if not new_raw:
            return ({"ok": False, "error": "cannot_remove_last"}, [])
        new = sorted(set(new_raw))
        if not new:
            return ({"ok": False, "error": "cannot_remove_last"}, [])
        cfg = self._latest_config()
        if cfg.get("kind") == "joint" or self._config_in_progress():
            return ({"ok": False, "error": "config_in_progress"}, [])
        old = sorted(set(cfg.get("members", [])))
        if new == old:
            return ({"ok": True, "members": old}, [])
        return self._append_joint(now_ms, req_id, old, new)

    def _handle_transfer(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        target = op.get("target")
        cfg = self._latest_config()
        members = self._config_members_union(cfg)
        if not target or target == self.node_id or target not in members:
            return ({"ok": False, "error": "invalid_target"}, [])
        self._transfer = {"target": target, "req_id": req_id, "start_ms": now_ms,
                          "timeout_now_sent": False, "last_send_ms": 0}
        out: list[Message] = []
        m = self._build_ae_for(target)
        if m:
            out.append(m)
        out.extend(self._maybe_timeout_now(now_ms))
        return (None, out)

    def poll_responses(self) -> list[tuple[str, dict[str, Any]]]:
        out = self._outbox
        self._outbox = []
        return out

    def debug_state(self) -> dict[str, Any]:
        cfg = self._latest_config()
        in_joint = cfg.get("kind") == "joint"
        members = self._config_members_union(cfg)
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
            "members": members,
            "in_joint": in_joint,
            "leader_id": self.leader_id,
        }
