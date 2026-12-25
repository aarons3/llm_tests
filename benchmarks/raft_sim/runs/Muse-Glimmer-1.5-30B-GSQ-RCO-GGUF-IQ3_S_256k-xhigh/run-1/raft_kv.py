"""Raft Consensus + MVCC Transactional KV Store.

Design notes
------------
* All state-machine transitions are deterministic functions of the Raft log.
  Lease expiration is leader-local timing only; the leader appends a
  ``lease_expire`` log entry, and replicas delete keys only when applying
  that entry.  This makes replicas identical under clock skew.
* Persistence (``storage.write``) always happens before returning RPCs
  that depend on durable state.
* Membership is derived from the log (snapshot config + config entries
  in the log).  Truncating an uncommitted config entry therefore rolls
  the configuration back automatically.  Joint consensus requires dual
  quorums for votes, commit advancement and ReadIndex.
"""
from __future__ import annotations

import copy
import random
from typing import Any

from sim import DiskStorage, Message


def _strict_eq(a: Any, b: Any) -> bool:
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        if set(a.keys()) != set(b.keys()):
            return False
        return all(_strict_eq(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(_strict_eq(x, y) for x, y in zip(a, b))
    return a == b


class RaftKVNode:
    def __init__(self, node_id: str, cluster_members: list[str], storage: DiskStorage,
                 rng: random.Random, snapshot_threshold: int = 50) -> None:
        self.node_id = node_id
        self.storage = storage
        self.rng = rng
        self.snapshot_threshold = max(1, int(snapshot_threshold))
        self._initialized = False

        # Volatile / durable state
        self.role = "follower"
        self.current_term = 0
        self.voted_for: str | None = None
        self.leader_id: str | None = None
        self.commit_index = 0
        self.last_applied = 0
        self.log: list[dict[str, Any]] = []  # entries with index > snapshot_index
        self.snapshot_index = 0
        self.snapshot_term = 0
        # snapshot_state: SM state at snapshot_index
        self.snapshot_state: dict[str, Any] = {
            "kv": {},
            "revision": 0,
            "leases": {},
            "dedup": {},
            "config": {"kind": "single", "members": sorted(set(cluster_members))},
        }
        # Live state machine (applied up to last_applied)
        self.kv: dict[str, dict[str, Any]] = {}
        self.revision = 0
        self.leases: dict[str, dict[str, Any]] = {}  # lease_id -> {ttl_ms, keys:set}
        self.dedup: dict[str, dict[str, Any]] = {}

        # Timers (initialized on first tick/message)
        self.election_deadline = 0
        self.last_leader_contact = 0
        self.last_heartbeat = 0

        # Election / pre-vote state
        self._pre_voting = False
        self._pre_vote_term = 0
        self._pre_vote_votes: set[str] = set()
        self._votes: set[str] = set()

        # Leader state
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.committed_in_current_term = False
        self.lease_deadlines: dict[str, int] = {}  # leader-local only
        self._pending_expire: set[str] = set()

        # Pending client requests
        self._pending: dict[str, dict[str, Any]] = {}
        self._read_pending: dict[str, dict[str, Any]] = {}
        self._completed: list[tuple[str, dict[str, Any]]] = []
        self._read_counter = 0

        # Transfer state
        self._transfer: dict[str, Any] | None = None

        if storage.has_data():
            try:
                blob = storage.read()
            except Exception:
                blob = None
            if blob:
                self._restore(blob)
        else:
            # Initial state is durable; persist it so crashes keep config.
            self._persist()

    # ------------------------------------------------------------------
    # Persistence / recovery
    # ------------------------------------------------------------------
    def _persist(self) -> None:
        try:
            self.storage.write({
                "current_term": self.current_term,
                "voted_for": self.voted_for,
                "snapshot_index": self.snapshot_index,
                "snapshot_term": self.snapshot_term,
                "snapshot_state": copy.deepcopy(self.snapshot_state),
                "log": copy.deepcopy(self.log),
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
            })
        except Exception:
            pass

    def _restore(self, blob: dict[str, Any]) -> None:
        self.current_term = int(blob.get("current_term", 0))
        self.voted_for = blob.get("voted_for")
        self.snapshot_index = int(blob.get("snapshot_index", 0))
        self.snapshot_term = int(blob.get("snapshot_term", 0))
        self.snapshot_state = blob.get("snapshot_state") or {
            "kv": {}, "revision": 0, "leases": {}, "dedup": {},
            "config": {"kind": "single", "members": []},
        }
        self.log = list(blob.get("log", []))
        self.commit_index = int(blob.get("commit_index", self.snapshot_index))
        self.last_applied = int(blob.get("last_applied", self.snapshot_index))
        # Rebuild live SM from snapshot, then replay committed entries.
        ss = self.snapshot_state
        self.kv = copy.deepcopy(ss.get("kv", {}))
        self.revision = int(ss.get("revision", 0))
        self.dedup = copy.deepcopy(ss.get("dedup", {}))
        self.leases = {}
        for lid, l in (ss.get("leases", {}) or {}).items():
            self.leases[lid] = {"ttl_ms": int(l.get("ttl_ms", 0)),
                                "keys": set(l.get("keys", []) or [])}
        if self.last_applied < self.snapshot_index:
            self.last_applied = self.snapshot_index
        if self.commit_index < self.snapshot_index:
            self.commit_index = self.snapshot_index
        # Replay committed entries after snapshot deterministically.
        while self.last_applied < self.commit_index:
            idx = self.last_applied + 1
            entry = self._entry_at(idx)
            if entry is None:
                break
            self.last_applied = idx
            self._apply_state_machine(entry)

    # ------------------------------------------------------------------
    # Helpers: log / config
    # ------------------------------------------------------------------
    def _ensure_init(self, now_ms: int) -> None:
        if not self._initialized:
            self._initialized = True
            self.last_leader_contact = now_ms
            self.election_deadline = now_ms + self._rand_timeout()

    def _rand_timeout(self) -> int:
        return int(self.rng.randint(150, 300))

    def _last_log_index(self) -> int:
        return self.snapshot_index + len(self.log)

    def _last_log_term(self) -> int:
        return self.log[-1]["term"] if self.log else self.snapshot_term

    def _entry_at(self, index: int) -> dict[str, Any] | None:
        if index == self.snapshot_index:
            return {"index": index, "term": self.snapshot_term, "kind": "__snapshot__"}
        if self.snapshot_index < index <= self._last_log_index():
            return self.log[index - self.snapshot_index - 1]
        return None

    def _config(self) -> dict[str, Any]:
        cfg = copy.deepcopy(self.snapshot_state.get("config") or
                            {"kind": "single", "members": []})
        for e in self.log:
            if e.get("kind") == "config_joint":
                cfg = {"kind": "joint", "old": sorted(e.get("old", [])),
                       "new": sorted(e.get("new", []))}
            elif e.get("kind") == "config_single":
                cfg = {"kind": "single", "members": sorted(e.get("members", []))}
        return cfg

    def _config_at(self, up_to_index: int) -> dict[str, Any]:
        cfg = copy.deepcopy(self.snapshot_state.get("config") or
                            {"kind": "single", "members": []})
        for e in self.log:
            if e.get("index", 0) > up_to_index:
                break
            if e.get("kind") == "config_joint":
                cfg = {"kind": "joint", "old": sorted(e.get("old", [])),
                       "new": sorted(e.get("new", []))}
            elif e.get("kind") == "config_single":
                cfg = {"kind": "single", "members": sorted(e.get("members", []))}
        return cfg

    def _last_config_entry(self) -> tuple[int, dict[str, Any] | None]:
        # Return (index, entry) of last config entry in log, or snapshot config.
        for e in reversed(self.log):
            if e.get("kind") in ("config_joint", "config_single"):
                return e.get("index", 0), e
        return self.snapshot_index, None

    def _members_union(self) -> list[str]:
        cfg = self._config()
        if cfg.get("kind") == "joint":
            return sorted(set(cfg.get("old", [])) | set(cfg.get("new", [])))
        return sorted(cfg.get("members", []))

    def _in_joint(self) -> bool:
        return self._config().get("kind") == "joint"

    def _quorum_ok(self, members_set: set[str], cfg: dict[str, Any] | None = None) -> bool:
        cfg = cfg or self._config()
        if cfg.get("kind") == "joint":
            old = cfg.get("old", [])
            new = cfg.get("new", [])
            return (sum(1 for m in old if m in members_set) * 2 > len(old)
                    and sum(1 for m in new if m in members_set) * 2 > len(new))
        members = cfg.get("members", [])
        return sum(1 for m in members if m in members_set) * 2 > len(members)

    def _majority_of(self, members: list[str], matched: set[str]) -> bool:
        return sum(1 for m in members if m in matched) * 2 > len(members)

    # ------------------------------------------------------------------
    # State machine (deterministic, log-only)
    # ------------------------------------------------------------------
    def _detach(self, key: str) -> None:
        e = self.kv.get(key)
        if e and e.get("lease_id") is not None:
            l = self.leases.get(e["lease_id"])
            if l:
                l["keys"].discard(key)

    def _attach(self, key: str, lease_id: str | None) -> None:
        if lease_id is not None and lease_id in self.leases:
            self.leases[lease_id]["keys"].add(key)

    def _kv_entry(self, key: str) -> dict[str, Any] | None:
        return self.kv.get(key)

    def _get_resp(self, key: str) -> dict[str, Any]:
        e = self.kv.get(key)
        if e is None:
            return {"ok": True, "found": False, "value": None,
                    "revision": self.revision, "mod_revision": 0, "version": 0}
        return {"ok": True, "found": True, "value": copy.deepcopy(e["value"]),
                "revision": self.revision, "mod_revision": e["mod_revision"],
                "version": e["version"]}

    def _apply_put(self, key: str, value: Any, lease_id: Any,
                   txn_revision: list | None = None) -> dict[str, Any] | None:
        """Return response, or None if lease invalid (caller handles)."""
        if lease_id is not None and lease_id not in self.leases:
            return None
        existed = key in self.kv
        if txn_revision is not None:
            if txn_revision[0] is None:
                self.revision += 1
                txn_revision[0] = self.revision
            rev = txn_revision[0]
        else:
            self.revision += 1
            rev = self.revision
        self._detach(key)
        self.kv[key] = {"value": copy.deepcopy(value), "mod_revision": rev,
                        "version": (self.kv[key]["version"] + 1 if existed else 1),
                        "lease_id": lease_id if lease_id is not None else None}
        if lease_id is not None:
            self._attach(key, lease_id)
        return {"ok": True, "value": copy.deepcopy(value),
                "revision": self.revision, "mod_revision": rev,
                "version": self.kv[key]["version"]}

    def _apply_delete(self, key: str, txn_revision: list | None = None) -> dict[str, Any]:
        existed = key in self.kv
        if existed:
            if txn_revision is not None:
                if txn_revision[0] is None:
                    self.revision += 1
                    txn_revision[0] = self.revision
            else:
                self.revision += 1
            self._detach(key)
            del self.kv[key]
        return {"ok": True, "existed": existed}

    def _apply_cas(self, key: str, expected: Any, new: Any,
                   txn_revision: list | None = None) -> dict[str, Any]:
        prev = self.kv[key]["value"] if key in self.kv else None
        if _strict_eq(prev, expected):
            existed = key in self.kv
            lease_id = self.kv[key]["lease_id"] if existed else None
            if txn_revision is not None:
                if txn_revision[0] is None:
                    self.revision += 1
                    txn_revision[0] = self.revision
                rev = txn_revision[0]
            else:
                self.revision += 1
                rev = self.revision
            self.kv[key] = {"value": copy.deepcopy(new), "mod_revision": rev,
                            "version": (self.kv[key]["version"] + 1 if existed else 1),
                            "lease_id": lease_id}
            return {"ok": True, "swapped": True, "previous": copy.deepcopy(prev)}
        return {"ok": True, "swapped": False, "previous": copy.deepcopy(prev)}

    def _eval_compare(self, compares: list) -> bool:
        for c in compares:
            key = c.get("key")
            e = self.kv.get(key)
            if e is None:
                vals = {"value": None, "exists": False, "version": 0, "mod_revision": 0}
            else:
                vals = {"value": e["value"], "exists": True,
                        "version": e["version"], "mod_revision": e["mod_revision"]}
            target = vals.get(c.get("target"), None)
            op = c.get("op")
            cmp_val = c.get("value")
            if op == "=":
                if not _strict_eq(target, cmp_val):
                    return False
            elif op == "!=":
                if _strict_eq(target, cmp_val):
                    return False
            else:
                if target is None or cmp_val is None or isinstance(target, bool) or isinstance(cmp_val, bool):
                    return False
                try:
                    ok = {"<": target < cmp_val, "<=": target <= cmp_val,
                          ">": target > cmp_val, ">=": target >= cmp_val}.get(op)
                    if not ok:
                        return False
                except Exception:
                    return False
        return True

    def _apply_txn(self, entry: dict[str, Any]) -> dict[str, Any]:
        succeeded = self._eval_compare(entry.get("compare", []) or [])
        branch = entry.get("success", []) if succeeded else entry.get("failure", [])
        # Lease pre-check over whole chosen branch (atomic abort).
        for sub in branch:
            if sub.get("type") == "put":
                lid = sub.get("lease_id", None)
                if lid is not None and lid not in self.leases:
                    return {"ok": False, "error": "lease_not_found"}
        txn_revision: list = [None]
        responses: list[dict[str, Any]] = []
        for sub in branch:
            t = sub.get("type")
            if t == "put":
                r = self._apply_put(sub.get("key"), sub.get("value"),
                                    sub.get("lease_id", None), txn_revision)
                responses.append(r if r is not None else {"ok": False, "error": "lease_not_found"})
            elif t == "delete":
                responses.append(self._apply_delete(sub.get("key"), txn_revision))
            elif t == "get":
                responses.append(self._get_resp(sub.get("key")))
            elif t == "cas":
                responses.append(self._apply_cas(sub.get("key"), sub.get("expected"),
                                                 sub.get("new"), txn_revision))
            else:
                responses.append({"ok": False, "error": "unknown_op"})
        return {"ok": True, "succeeded": succeeded, "responses": responses}

    def _apply_state_machine(self, entry: dict[str, Any]) -> dict[str, Any] | None:
        kind = entry.get("kind")
        req_id = entry.get("req_id")
        if req_id and req_id in self.dedup:
            return copy.deepcopy(self.dedup[req_id])
        resp: dict[str, Any] | None = None
        if kind == "put":
            r = self._apply_put(entry.get("key"), entry.get("value"),
                                entry.get("lease_id", None))
            resp = r if r is not None else {"ok": False, "error": "lease_not_found"}
        elif kind == "delete":
            resp = self._apply_delete(entry.get("key"))
        elif kind == "cas":
            resp = self._apply_cas(entry.get("key"), entry.get("expected"), entry.get("new"))
        elif kind == "txn":
            resp = self._apply_txn(entry)
        elif kind == "lease_grant":
            lid = entry.get("lease_id")
            if lid in self.leases:
                resp = {"ok": False, "error": "lease_exists"}
            else:
                self.leases[lid] = {"ttl_ms": int(entry.get("ttl_ms", 0)), "keys": set()}
                resp = {"ok": True, "lease_id": lid, "ttl_ms": int(entry.get("ttl_ms", 0))}
        elif kind == "lease_keepalive":
            lid = entry.get("lease_id")
            if lid in self.leases:
                resp = {"ok": True, "lease_id": lid, "ttl_ms": self.leases[lid]["ttl_ms"]}
            else:
                resp = {"ok": False, "error": "lease_not_found"}
        elif kind in ("lease_revoke", "lease_expire"):
            lid = entry.get("lease_id")
            if lid in self.leases:
                deleted = sorted(self.leases[lid]["keys"])
                for k in deleted:
                    if k in self.kv:
                        del self.kv[k]
                del self.leases[lid]
                if deleted:
                    self.revision += 1
                if kind == "lease_revoke":
                    resp = {"ok": True, "revoked": True, "deleted_keys": deleted}
                else:
                    resp = None
            else:
                if kind == "lease_revoke":
                    resp = {"ok": True, "revoked": False, "deleted_keys": []}
                else:
                    resp = None
        elif kind in ("config_joint", "config_single"):
            if kind == "config_single":
                members = sorted(entry.get("members", []))
                if entry.get("op_type") in ("config_add", "config_remove", "config_set_final"):
                    resp = {"ok": True, "members": members}
                else:
                    resp = None
            else:
                resp = None
        elif kind == "noop":
            resp = None
        else:
            resp = None
        if req_id and resp is not None:
            self.dedup[req_id] = copy.deepcopy(resp)
        return resp

    # ------------------------------------------------------------------
    # Apply / commit / snapshot
    # ------------------------------------------------------------------
    def _complete_pending(self, req_id: str, resp: dict[str, Any]) -> None:
        self._pending.pop(req_id, None)
        self._completed.append((req_id, copy.deepcopy(resp)))

    def _apply_committed(self, now_ms: int) -> list[Message]:
        msgs: list[Message] = []
        while self.last_applied < self.commit_index:
            idx = self.last_applied + 1
            entry = self._entry_at(idx)
            if entry is None or entry.get("kind") == "__snapshot__":
                break
            self.last_applied = idx
            resp = self._apply_state_machine(entry)
            # Pending completion
            pend = self._pending.get(entry.get("req_id") or "")
            if pend is not None:
                if entry.get("kind") == "config_joint":
                    pend["stage"] = "awaiting_final"
                    pend["joint_index"] = idx
                elif entry.get("kind") == "noop" and pend.get("op_type") == "get":
                    # barrier get: serve from state machine now
                    self._complete_pending(pend["req_id"],
                                           self._get_resp(pend["op"].get("key")))
                elif resp is not None:
                    self._complete_pending(pend["req_id"], resp)
                elif entry.get("kind") == "config_single":
                    # config completion even if resp handling above missed
                    self._complete_pending(pend["req_id"], resp or {"ok": True})
            if entry.get("kind") == "lease_expire" and entry.get("lease_id") in self._pending_expire:
                self._pending_expire.discard(entry.get("lease_id"))
        # Snapshot compaction
        if self.last_applied - self.snapshot_index >= self.snapshot_threshold:
            self._take_snapshot()
        # Self-exclusion: once a single config excluding us is applied, step down.
        if self.role == "leader":
            cfg_now = self._config()
            if cfg_now.get("kind") == "single" and self.node_id not in cfg_now.get("members", []):
                last_idx, _lc = self._last_config_entry()
                if last_idx <= self.last_applied:
                    self._step_down_after_self_removal(now_ms)
                    return msgs
        # Leader: auto-append C_new after C_old,new committed.
        if self.role == "leader":
            last_idx, last_cfg = self._last_config_entry()
            if last_cfg is not None and last_cfg.get("kind") == "config_joint" \
                    and last_idx <= self.commit_index:
                # Only append if no C_new already appended after it (last_cfg is joint => none)
                final_entry = {"kind": "config_single", "members": sorted(last_cfg.get("new", [])),
                               "req_id": last_cfg.get("req_id"), "op_type": "config_set_final"}
                msgs.extend(self._append_entry(final_entry, now_ms,
                                               peers=sorted(set(last_cfg.get("old", [])) | set(last_cfg.get("new", [])))))
                # Single-node / already-quorum case: try to commit it now.
                msgs.extend(self._try_advance_commit(now_ms))
            self._check_read_pending()
        return msgs

    def _take_snapshot(self) -> None:
        new_index = self.last_applied
        if new_index <= self.snapshot_index:
            return
        term_entry = self._entry_at(new_index)
        new_term = term_entry["term"] if term_entry else self.snapshot_term
        cfg_at = self._config_at(new_index)
        self.snapshot_state = {
            "kv": copy.deepcopy(self.kv),
            "revision": self.revision,
            "leases": {lid: {"ttl_ms": l["ttl_ms"], "keys": sorted(l["keys"])}
                       for lid, l in self.leases.items()},
            "dedup": copy.deepcopy(self.dedup),
            "config": copy.deepcopy(cfg_at),
        }
        self.snapshot_index = new_index
        self.snapshot_term = new_term
        # Trim log entries <= new_index
        self.log = [e for e in self.log if e.get("index", 0) > new_index]
        self._persist()

    def _try_advance_commit(self, now_ms: int) -> list[Message]:
        if self.role != "leader":
            return []
        last = self._last_log_index()
        # Find largest N > commit_index with term == current_term and quorum match.
        for n in range(last, self.commit_index, -1):
            e = self._entry_at(n)
            if e is None or e.get("term") != self.current_term:
                continue
            matched = {self.node_id} if self.node_id in self._members_union() else set()
            # Build matched set from match_index
            matched = set()
            for peer, mi in self.match_index.items():
                if mi >= n:
                    matched.add(peer)
            if self.node_id in self._members_union() and self.match_index.get(self.node_id, 0) >= n:
                matched.add(self.node_id)
            # match_index for self is maintained; ensure present
            if self.match_index.get(self.node_id, 0) >= n:
                matched.add(self.node_id)
            if self._quorum_ok(matched):
                self.commit_index = n
                self.committed_in_current_term = True
                self._persist()
                return self._apply_committed(now_ms)
        return []

    # ------------------------------------------------------------------
    # Replication helpers
    # ------------------------------------------------------------------
    def _build_append(self, peer: str, read_round_id: str | None = None) -> Message:
        nxt = self.next_index.get(peer, self._last_log_index() + 1)
        if nxt <= self.snapshot_index:
            return Message(src=self.node_id, dst=peer, kind="InstallSnapshot",
                           payload={"term": self.current_term, "leader_id": self.node_id,
                                    "snapshot_index": self.snapshot_index,
                                    "snapshot_term": self.snapshot_term,
                                    "state": copy.deepcopy(self.snapshot_state)})
        prev = nxt - 1
        prev_entry = self._entry_at(prev) if prev > 0 else None
        prev_term = prev_entry["term"] if prev_entry else 0
        entries = [copy.deepcopy(e) for e in self.log if e.get("index", 0) > prev]
        payload: dict[str, Any] = {"term": self.current_term, "leader_id": self.node_id,
                                   "prev_log_index": prev, "prev_log_term": prev_term,
                                   "entries": entries, "leader_commit": self.commit_index}
        if read_round_id is not None:
            payload["read_round_id"] = read_round_id
        return Message(src=self.node_id, dst=peer, kind="AppendEntries", payload=payload)

    def _replicate_to_all(self, now_ms: int, read_round_id: str | None = None,
                          peers: list[str] | None = None) -> list[Message]:
        if self.role != "leader":
            return []
        targets = [p for p in (peers if peers is not None else self._members_union()) if p != self.node_id]
        msgs = []
        for p in targets:
            if p not in self.next_index:
                self.next_index[p] = self._last_log_index() + 1
            if p not in self.match_index:
                self.match_index[p] = 0
            msgs.append(self._build_append(p, read_round_id))
        return msgs

    def _append_entry(self, entry: dict[str, Any], now_ms: int, peers: list[str] | None = None) -> list[Message]:
        entry = dict(entry)
        entry["index"] = self._last_log_index() + 1
        entry["term"] = self.current_term
        self.log.append(entry)
        self.match_index[self.node_id] = entry["index"]
        self._persist()  # persistence before RPC
        return self._replicate_to_all(now_ms, peers=peers)

    def _send_vote_requests(self, now_ms: int, kind: str, force: bool = False) -> list[Message]:
        msgs = []
        for peer in self._members_union():
            if peer == self.node_id:
                continue
            payload = {"term": self.current_term if kind == "RequestVote" else self.current_term + 1,
                       "candidate_id": self.node_id,
                       "last_log_index": self._last_log_index(),
                       "last_log_term": self._last_log_term()}
            if kind == "RequestVote":
                payload["force"] = bool(force)
                payload["term"] = self.current_term
            msgs.append(Message(src=self.node_id, dst=peer, kind=kind, payload=payload))
        return msgs

    # ------------------------------------------------------------------
    # Role transitions
    # ------------------------------------------------------------------
    def _fail_pending(self, leader_hint: str | None) -> None:
        for req_id, pend in list(self._pending.items()):
            self._completed.append((req_id, {"ok": False, "error": "not_leader",
                                             "leader_hint": leader_hint}))
        self._pending.clear()
        for req_id in list(self._read_pending.keys()):
            self._completed.append((req_id, {"ok": False, "error": "not_leader",
                                             "leader_hint": leader_hint}))
        self._read_pending.clear()

    def _step_down(self, now_ms: int, new_term: int | None = None,
                   leader_hint: str | None = None, src: str | None = None) -> None:
        # Handle transfer success when stepping down due to target.
        if self._transfer is not None and self._transfer.get("state") == "awaiting_handoff" \
                and src is not None and src == self._transfer.get("target"):
            tr = self._transfer
            self._transfer = None
            self._completed.append((tr["req_id"], {"ok": True, "new_leader": tr["target"]}))
        elif self._transfer is not None and self.role == "leader":
            # Stepping down for other reasons while transfer active: fail it
            # unless it was just completed above.
            tr = self._transfer
            self._transfer = None
            self._completed.append((tr["req_id"], {"ok": False, "error": "not_leader",
                                                   "leader_hint": leader_hint}))
        was_leader = self.role == "leader"
        if new_term is not None and new_term > self.current_term:
            self.current_term = new_term
            self.voted_for = None
        self.role = "follower"
        self._pre_voting = False
        self._votes.clear()
        self._pre_vote_votes.clear()
        self.committed_in_current_term = False
        self.lease_deadlines.clear()
        self._pending_expire.clear()
        if leader_hint is not None:
            self.leader_id = leader_hint
        elif src is not None:
            self.leader_id = src
        if was_leader:
            self._fail_pending(self.leader_id)
        self.election_deadline = now_ms + self._rand_timeout()
        self.last_leader_contact = now_ms

    def _adopt_term(self, now_ms: int, term: int) -> bool:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.role = "follower"
            self._pre_voting = False
            self._votes.clear()
            self.committed_in_current_term = False
            self.lease_deadlines.clear()
            self._pending_expire.clear()
            self._persist()
            return True
        return False

    def _start_pre_vote(self, now_ms: int) -> list[Message]:
        self._pre_voting = True
        self._pre_vote_term = self.current_term + 1
        self._pre_vote_votes = {self.node_id}
        self.role = "follower"
        self.election_deadline = now_ms + self._rand_timeout()
        # Single-node quorum?
        if self._quorum_ok({self.node_id}):
            return self._start_election(now_ms, force=False)
        return self._send_vote_requests(now_ms, "PreVote")

    def _start_election(self, now_ms: int, force: bool = False) -> list[Message]:
        self.current_term += 1
        self.voted_for = self.node_id
        self.role = "candidate"
        self._pre_voting = False
        self._votes = {self.node_id}
        self.leader_id = None
        self.election_deadline = now_ms + self._rand_timeout()
        self._persist()  # before RequestVote RPCs
        if self._quorum_ok({self.node_id}):
            return self._become_leader(now_ms)
        return self._send_vote_requests(now_ms, "RequestVote", force=force)

    def _become_leader(self, now_ms: int) -> list[Message]:
        self.role = "leader"
        self.leader_id = self.node_id
        self._pre_voting = False
        self._votes.clear()
        self.committed_in_current_term = False
        self.lease_deadlines = {}
        self._pending_expire.clear()
        self.next_index = {}
        self.match_index = {}
        for m in self._members_union():
            if m == self.node_id:
                self.match_index[m] = self._last_log_index()
            else:
                self.next_index[m] = self._last_log_index() + 1
                self.match_index[m] = 0
        # Arm lease deadlines (leader-local only)
        for lid, l in self.leases.items():
            self.lease_deadlines[lid] = now_ms + int(l["ttl_ms"])
        self.last_heartbeat = now_ms
        msgs = []
        msgs.extend(self._append_entry({"kind": "noop"}, now_ms))
        msgs.extend(self._try_advance_commit(now_ms))
        return msgs

    # ------------------------------------------------------------------
    # ReadIndex
    # ------------------------------------------------------------------
    def _check_read_pending(self) -> None:
        if self.role != "leader":
            return
        for req_id, rp in list(self._read_pending.items()):
            if rp.get("term") != self.current_term:
                self._read_pending.pop(req_id, None)
                self._completed.append((req_id, {"ok": False, "error": "not_leader",
                                                 "leader_hint": self.leader_id}))
                continue
            if self._quorum_ok(set(rp.get("acks", []))) and self.last_applied >= rp.get("read_index", 0):
                self._read_pending.pop(req_id, None)
                self._completed.append((req_id, self._get_resp(rp["op"].get("key"))))

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------
    def on_tick(self, now_ms: int) -> list[Message]:
        self._ensure_init(now_ms)
        msgs: list[Message] = []
        if self.role == "leader":
            # Lease expiry (leader-local deadlines only)
            for lid in list(self.leases.keys()):
                dl = self.lease_deadlines.get(lid)
                if dl is not None and now_ms >= dl and lid not in self._pending_expire:
                    self._pending_expire.add(lid)
                    msgs.extend(self._append_entry({"kind": "lease_expire", "lease_id": lid,
                                                    "req_id": None}, now_ms))
                    msgs.extend(self._try_advance_commit(now_ms))
            # Transfer handling
            if self._transfer is not None:
                tr = self._transfer
                if tr.get("state") == "catching_up":
                    if now_ms > tr.get("deadline", 0):
                        self._transfer = None
                        self._completed.append((tr["req_id"], {"ok": False,
                                                               "error": "transfer_timeout"}))
                    else:
                        # Force replication to target
                        if self.match_index.get(tr["target"], 0) >= tr.get("last_index", 0):
                            msgs.append(Message(src=self.node_id, dst=tr["target"],
                                                kind="TimeoutNow",
                                                payload={"term": self.current_term,
                                                         "leader_id": self.node_id}))
                            tr["state"] = "awaiting_handoff"
                            tr["deadline"] = now_ms + 700
                        else:
                            msgs.extend(self._replicate_to_all(now_ms, peers=[tr["target"]]))
                elif tr.get("state") == "awaiting_handoff" and now_ms > tr.get("deadline", 0):
                    self._transfer = None
                    self._completed.append((tr["req_id"], {"ok": False,
                                                           "error": "transfer_timeout"}))
            # Heartbeat
            if now_ms - self.last_heartbeat >= 50:
                self.last_heartbeat = now_ms
                msgs.extend(self._replicate_to_all(now_ms))
            self._check_read_pending()
            return msgs
        else:
            if now_ms >= self.election_deadline:
                msgs.extend(self._start_pre_vote(now_ms))
            return msgs

    def on_message(self, now_ms: int, msg: Message) -> list[Message]:
        self._ensure_init(now_ms)
        kind = msg.kind
        p = msg.payload or {}
        if kind == "PreVote":
            return self._handle_pre_vote(now_ms, msg)
        if kind == "PreVoteResp":
            return self._handle_pre_vote_resp(now_ms, msg)
        if kind == "RequestVote":
            return self._handle_request_vote(now_ms, msg)
        if kind == "RequestVoteResp":
            return self._handle_request_vote_resp(now_ms, msg)
        if kind == "AppendEntries":
            return self._handle_append_entries(now_ms, msg)
        if kind == "AppendEntriesResp":
            return self._handle_append_resp(now_ms, msg)
        if kind == "InstallSnapshot":
            return self._handle_install_snapshot(now_ms, msg)
        if kind == "InstallSnapshotResp":
            return self._handle_install_snapshot_resp(now_ms, msg)
        if kind == "TimeoutNow":
            return self._handle_timeout_now(now_ms, msg)
        return []

    # ---- voting handlers ----
    def _handle_pre_vote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        next_term = int(p.get("term", 0))
        granted = False
        if next_term > self.current_term:
            # No fresh leader contact within min election timeout (150ms)
            if now_ms - self.last_leader_contact >= 150:
                cand_last_term = int(p.get("last_log_term", 0))
                cand_last_index = int(p.get("last_log_index", 0))
                my_term, my_index = self._last_log_term(), self._last_log_index()
                if cand_last_term > my_term or (cand_last_term == my_term and cand_last_index >= my_index):
                    granted = True
        if granted:
            self.election_deadline = now_ms + self._rand_timeout()
        return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp",
                        payload={"term": self.current_term, "vote_granted": granted,
                                 "voter_id": self.node_id})]

    def _handle_pre_vote_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            self._adopt_term(now_ms, int(p["term"]))
            return []
        if self._pre_voting and p.get("vote_granted"):
            self._pre_vote_votes.add(msg.src)
            if self._quorum_ok(set(self._pre_vote_votes)):
                return self._start_election(now_ms, force=False)
        return []

    def _handle_request_vote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        was_leader = self.role == "leader"
        granted = False
        if term > self.current_term:
            self._adopt_term(now_ms, term)
            if was_leader:
                if self._transfer is not None and msg.src != self._transfer.get("target"):
                    tr = self._transfer
                    self._transfer = None
                    self._completed.append((tr["req_id"], {"ok": False, "error": "not_leader",
                                                           "leader_hint": msg.src}))
                self._fail_pending(msg.src)
            # _adopt_term persists before RPC; role now follower
        if term < self.current_term:
            granted = False
        else:
            if self.voted_for is None or self.voted_for == msg.src:
                cand_last_term = int(p.get("last_log_term", 0))
                cand_last_index = int(p.get("last_log_index", 0))
                my_term, my_index = self._last_log_term(), self._last_log_index()
                if cand_last_term > my_term or (cand_last_term == my_term and cand_last_index >= my_index):
                    granted = True
        if granted:
            self.voted_for = msg.src
            self.role = "follower"
            self._pre_voting = False
            self.election_deadline = now_ms + self._rand_timeout()
            self._persist()  # before vote_granted RPC
        return [Message(src=self.node_id, dst=msg.src, kind="RequestVoteResp",
                        payload={"term": self.current_term, "vote_granted": granted,
                                 "voter_id": self.node_id})]

    def _handle_request_vote_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            self._step_down(now_ms, new_term=int(p["term"]), leader_hint=None, src=msg.src)
            return []
        if self.role == "candidate" and p.get("vote_granted"):
            self._votes.add(msg.src)
            if self._quorum_ok(set(self._votes)):
                return self._become_leader(now_ms)
        return []

    # ---- AppendEntries ----
    def _handle_append_entries(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp",
                            payload={"term": self.current_term, "success": False,
                                     "match_index": self._last_log_index(),
                                     "read_round_id": p.get("read_round_id")})]
        was_leader = self.role == "leader"
        if term > self.current_term:
            self._adopt_term(now_ms, term)
        # Valid leader contact
        self.leader_id = msg.src
        self.last_leader_contact = now_ms
        self.election_deadline = now_ms + self._rand_timeout()
        # Transfer handoff: target is now leader sending AppendEntries
        if self._transfer is not None and self._transfer.get("state") == "awaiting_handoff" \
                and msg.src == self._transfer.get("target"):
            tr = self._transfer
            self._transfer = None
            self._completed.append((tr["req_id"], {"ok": True, "new_leader": tr["target"]}))
        if was_leader or self.role != "follower":
            self.role = "follower"
            self._pre_voting = False
            self._votes.clear()
            self.committed_in_current_term = False
            self.lease_deadlines.clear()
            self._pending_expire.clear()
            if was_leader:
                if self._transfer is not None:
                    tr = self._transfer
                    self._transfer = None
                    self._completed.append((tr["req_id"], {"ok": False, "error": "not_leader",
                                                           "leader_hint": msg.src}))
                self._fail_pending(msg.src)

        prev = int(p.get("prev_log_index", 0))
        prev_term = int(p.get("prev_log_term", 0))
        entries = p.get("entries", []) or []
        success = True
        changed = False
        # Consistency check
        if prev > self._last_log_index():
            success = False
        elif prev == self.snapshot_index:
            if prev_term != self.snapshot_term:
                success = False
        elif prev > self.snapshot_index:
            e = self._entry_at(prev)
            if e is None or e.get("term") != prev_term:
                success = False
        # prev < snapshot_index: entries overlapping snapshot are skipped below
        if success:
            for i, entry in enumerate(entries):
                idx = prev + 1 + i
                if idx <= self.snapshot_index:
                    continue
                existing = self._entry_at(idx) if idx <= self._last_log_index() else None
                if existing and existing.get("term") == entry.get("term"):
                    continue
                if existing and existing.get("term") != entry.get("term"):
                    # Truncate from idx onward, then append this and rest
                    self.log = self.log[:idx - self.snapshot_index - 1]
                    changed = True
                    self.log.append(copy.deepcopy(entry))
                    # append remaining entries in loop iterations below via flag
                    # Mark by continuing loop normally: subsequent entries have no existing
                    continue
                if not existing:
                    self.log.append(copy.deepcopy(entry))
                    changed = True
            new_commit = min(int(p.get("leader_commit", 0)), self._last_log_index())
            if new_commit > self.commit_index:
                self.commit_index = new_commit
                changed = True  # commit is durable in our design
            if changed:
                self._persist()  # before AppendEntriesResp(success=True) when log changed
            # Apply committed entries (may need persistence for snapshot)
            msgs = self._apply_committed(now_ms)
            return msgs + [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp",
                                   payload={"term": self.current_term, "success": True,
                                            "match_index": self._last_log_index(),
                                            "read_round_id": p.get("read_round_id")})]
        return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp",
                        payload={"term": self.current_term, "success": False,
                                 "match_index": self._last_log_index(),
                                 "read_round_id": p.get("read_round_id")})]

    def _handle_append_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            self._step_down(now_ms, new_term=int(p["term"]), leader_hint=None, src=msg.src)
            return []
        if self.role != "leader":
            return []
        peer = msg.src
        if p.get("success"):
            mi = int(p.get("match_index", 0))
            self.match_index[peer] = max(self.match_index.get(peer, 0), mi)
            self.next_index[peer] = mi + 1
            # ReadIndex ack
            rr = p.get("read_round_id")
            if rr:
                for rp in self._read_pending.values():
                    if rp.get("round_id") == rr:
                        rp["acks"].add(peer)
            msgs = self._try_advance_commit(now_ms)
            self._check_read_pending()
            # Push commit update if commit advanced (heartbeat will also do)
            return msgs
        else:
            self.next_index[peer] = max(1, self.next_index.get(peer, self._last_log_index() + 1) - 1)
            return [self._build_append(peer)]

    # ---- InstallSnapshot ----
    def _handle_install_snapshot(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                            payload={"term": self.current_term, "success": False,
                                     "match_index": self._last_log_index()})]
        was_leader = self.role == "leader"
        if term > self.current_term:
            self._adopt_term(now_ms, term)
        self.leader_id = msg.src
        self.last_leader_contact = now_ms
        self.election_deadline = now_ms + self._rand_timeout()
        if was_leader or self.role != "follower":
            self.role = "follower"
            self._pre_voting = False
            self._votes.clear()
            self.committed_in_current_term = False
            self.lease_deadlines.clear()
            self._pending_expire.clear()
            if was_leader:
                if self._transfer is not None and self._transfer.get("state") == "awaiting_handoff" \
                        and msg.src == self._transfer.get("target"):
                    tr = self._transfer
                    self._transfer = None
                    self._completed.append((tr["req_id"], {"ok": True, "new_leader": tr["target"]}))
                elif self._transfer is not None:
                    tr = self._transfer
                    self._transfer = None
                    self._completed.append((tr["req_id"], {"ok": False, "error": "not_leader",
                                                           "leader_hint": msg.src}))
                self._fail_pending(msg.src)
        snap_idx = int(p.get("snapshot_index", 0))
        snap_term = int(p.get("snapshot_term", 0))
        state = p.get("state") or {}
        if snap_idx <= self.snapshot_index or snap_idx <= self.commit_index:
            # Already beyond: acknowledge so leader can advance next_index
            return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                            payload={"term": self.current_term, "success": True,
                                     "match_index": self._last_log_index()})]
        # Keep suffix if entry at snap_idx matches
        keep_suffix = False
        if snap_idx <= self._last_log_index() and snap_idx > self.snapshot_index:
            e = self._entry_at(snap_idx)
            if e and e.get("term") == snap_term:
                keep_suffix = True
        new_log = [copy.deepcopy(e) for e in self.log if e.get("index", 0) > snap_idx] if keep_suffix else []
        self.snapshot_index = snap_idx
        self.snapshot_term = snap_term
        self.snapshot_state = copy.deepcopy(state)
        self.log = new_log
        self.commit_index = snap_idx
        self.last_applied = snap_idx
        # Restore live SM from snapshot state
        self.kv = copy.deepcopy(state.get("kv", {}))
        self.revision = int(state.get("revision", 0))
        self.dedup = copy.deepcopy(state.get("dedup", {}))
        self.leases = {}
        for lid, l in (state.get("leases", {}) or {}).items():
            self.leases[lid] = {"ttl_ms": int(l.get("ttl_ms", 0)), "keys": set(l.get("keys", []) or [])}
        self._persist()  # before InstallSnapshotResp
        return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                        payload={"term": self.current_term, "success": True,
                                 "match_index": snap_idx})]

    def _handle_install_snapshot_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            self._step_down(now_ms, new_term=int(p["term"]), leader_hint=None, src=msg.src)
            return []
        if self.role != "leader" or not p.get("success"):
            return []
        peer = msg.src
        mi = int(p.get("match_index", 0))
        self.match_index[peer] = max(self.match_index.get(peer, 0), mi)
        self.next_index[peer] = mi + 1
        return self._try_advance_commit(now_ms)

    def _handle_timeout_now(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term or self.role == "leader":
            return []
        # Bypass Pre-Vote: start election in next term, force RequestVote
        if term > self.current_term:
            self.current_term = term
        return self._start_election(now_ms, force=True)

    # ------------------------------------------------------------------
    # Client API
    # ------------------------------------------------------------------
    def client_request(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        self._ensure_init(now_ms)
        if req_id in self.dedup:
            return copy.deepcopy(self.dedup[req_id]), []
        if req_id in self._pending or req_id in self._read_pending:
            return None, []
        if self.role != "leader":
            return {"ok": False, "error": "not_leader", "leader_hint": self.leader_id}, []
        op_type = op.get("type")
        mutating = {"put", "delete", "cas", "txn", "lease_grant", "lease_keepalive",
                    "lease_revoke", "config_add", "config_remove", "config_set"}
        if self._transfer is not None and op_type in mutating:
            return {"ok": False, "error": "transfer_in_progress"}, []
        if op_type == "get":
            return self._handle_get(now_ms, req_id, op)
        if op_type == "transfer_leader":
            return self._handle_transfer(now_ms, req_id, op)
        if op_type == "lease_keepalive":
            lid = op.get("lease_id")
            if lid not in self.leases:
                return {"ok": False, "error": "lease_not_found"}, []
            # Refresh leader-local deadline immediately
            self.lease_deadlines[lid] = now_ms + int(self.leases[lid]["ttl_ms"])
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": op_type}
            msgs = self._append_entry({"kind": "lease_keepalive", "lease_id": lid,
                                       "req_id": req_id}, now_ms)
            msgs += self._try_advance_commit(now_ms)
            return None, msgs
        if op_type == "lease_grant":
            ttl = op.get("ttl_ms")
            if not isinstance(ttl, int) or isinstance(ttl, bool) or ttl <= 0:
                return {"ok": False, "error": "invalid_ttl"}, []
            lid = op.get("lease_id")
            if lid in self.leases:
                return {"ok": False, "error": "lease_exists"}, []
            self.lease_deadlines[lid] = now_ms + ttl
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": op_type}
            msgs = self._append_entry({"kind": "lease_grant", "lease_id": lid,
                                       "ttl_ms": ttl, "req_id": req_id}, now_ms)
            msgs += self._try_advance_commit(now_ms)
            return None, msgs
        if op_type == "put":
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": op_type}
            msgs = self._append_entry({"kind": "put", "key": op.get("key"),
                                       "value": copy.deepcopy(op.get("value")),
                                       "lease_id": op.get("lease_id", None),
                                       "req_id": req_id}, now_ms)
            msgs += self._try_advance_commit(now_ms)
            return None, msgs
        if op_type == "delete":
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": op_type}
            msgs = self._append_entry({"kind": "delete", "key": op.get("key"),
                                       "req_id": req_id}, now_ms)
            msgs += self._try_advance_commit(now_ms)
            return None, msgs
        if op_type == "cas":
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": op_type}
            msgs = self._append_entry({"kind": "cas", "key": op.get("key"),
                                       "expected": copy.deepcopy(op.get("expected")),
                                       "new": copy.deepcopy(op.get("new")),
                                       "req_id": req_id}, now_ms)
            msgs += self._try_advance_commit(now_ms)
            return None, msgs
        if op_type == "txn":
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": op_type}
            msgs = self._append_entry({"kind": "txn", "compare": copy.deepcopy(op.get("compare", [])),
                                       "success": copy.deepcopy(op.get("success", [])),
                                       "failure": copy.deepcopy(op.get("failure", [])),
                                       "req_id": req_id}, now_ms)
            msgs += self._try_advance_commit(now_ms)
            return None, msgs
        if op_type == "lease_revoke":
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": op_type}
            msgs = self._append_entry({"kind": "lease_revoke", "lease_id": op.get("lease_id"),
                                       "req_id": req_id}, now_ms)
            msgs += self._try_advance_commit(now_ms)
            return None, msgs
        if op_type == "config_add":
            nid = op.get("node_id")
            if nid in self._members_union():
                return {"ok": True, "members": sorted(self._members_union())}, []
            if self._in_joint() or self._uncommitted_config():
                return {"ok": False, "error": "config_in_progress"}, []
            new_members = sorted(set(self._members_union()) | {nid})
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": op_type}
            msgs = self._append_entry({"kind": "config_single", "members": new_members,
                                       "req_id": req_id, "op_type": "config_add"}, now_ms)
            msgs += self._try_advance_commit(now_ms)
            # If we added ourselves? not possible. No step-down.
            return None, msgs
        if op_type == "config_remove":
            nid = op.get("node_id")
            if nid not in self._members_union():
                return {"ok": True, "members": sorted(self._members_union())}, []
            if self._in_joint() or self._uncommitted_config():
                return {"ok": False, "error": "config_in_progress"}, []
            new_members = sorted(set(self._members_union()) - {nid})
            if not new_members:
                return {"ok": False, "error": "cannot_remove_last"}, []
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": op_type,
                                     "remove_self": nid == self.node_id}
            msgs = self._append_entry({"kind": "config_single", "members": new_members,
                                       "req_id": req_id, "op_type": "config_remove"}, now_ms,
                                      peers=sorted(set(self._members_union())))
            msgs += self._try_advance_commit(now_ms)
            return None, msgs
        if op_type == "config_set":
            members = op.get("members")
            if not members:
                return {"ok": False, "error": "cannot_remove_last"}, []
            if self._in_joint() or self._uncommitted_config() or not self.committed_in_current_term:
                return {"ok": False, "error": "config_in_progress"}, []
            if self._pending_config_exists():
                return {"ok": False, "error": "config_in_progress"}, []
            new_members = sorted(set(members))
            old_members = sorted(self._members_union())
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": op_type,
                                     "stage": "awaiting_joint"}
            msgs = self._append_entry({"kind": "config_joint", "old": old_members,
                                       "new": new_members, "req_id": req_id,
                                       "op_type": "config_set"}, now_ms)
            msgs += self._try_advance_commit(now_ms)
            return None, msgs
        return {"ok": False, "error": "unknown_op"}, []

    def _step_down_after_self_removal(self, now_ms: int) -> None:
        # Called after pending completion for self-removal; step down cleanly.
        # _fail_pending would fail remaining pending; that's acceptable.
        self.role = "follower"
        self.leader_id = None
        self.committed_in_current_term = False
        self.lease_deadlines.clear()
        self._pending_expire.clear()
        self.election_deadline = now_ms + self._rand_timeout()
        self.last_leader_contact = now_ms
        self._fail_pending(None)

    def _uncommitted_config(self) -> bool:
        last_idx, _ = self._last_config_entry()
        return last_idx > self.commit_index

    def _pending_config_exists(self) -> bool:
        return any(p.get("op_type") in ("config_add", "config_remove", "config_set")
                   for p in self._pending.values())

    def _handle_get(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        if not self.committed_in_current_term:
            # Log barrier: no-op entry, serve after applied.
            self._pending[req_id] = {"req_id": req_id, "op": op, "op_type": "get"}
            msgs = self._append_entry({"kind": "noop", "req_id": req_id}, now_ms)
            # record log_index for pending completion
            self._pending[req_id]["log_index"] = self._last_log_index()
            msgs += self._try_advance_commit(now_ms)
            return None, msgs
        # ReadIndex
        self._read_counter += 1
        round_id = f"{self.node_id}-{self.current_term}-{self._read_counter}"
        self._read_pending[req_id] = {"req_id": req_id, "op": op, "round_id": round_id,
                                      "read_index": self.commit_index,
                                      "term": self.current_term, "acks": {self.node_id}}
        if self._quorum_ok({self.node_id}) and self.last_applied >= self.commit_index:
            self._read_pending.pop(req_id, None)
            return self._get_resp(op.get("key")), []
        msgs = self._replicate_to_all(now_ms, read_round_id=round_id)
        return None, msgs

    def _handle_transfer(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        target = op.get("target")
        if target == self.node_id or target not in self._members_union():
            return {"ok": False, "error": "invalid_target"}, []
        if self._transfer is not None:
            return {"ok": False, "error": "transfer_in_progress"}, []
        self._transfer = {"req_id": req_id, "target": target, "state": "catching_up",
                          "last_index": self._last_log_index(), "deadline": now_ms + 700}
        # If already caught up, TimeoutNow immediately; else replicate.
        if self.match_index.get(target, 0) >= self._transfer["last_index"]:
            self._transfer["state"] = "awaiting_handoff"
            self._transfer["deadline"] = now_ms + 700
            return None, [Message(src=self.node_id, dst=target, kind="TimeoutNow",
                                  payload={"term": self.current_term, "leader_id": self.node_id})]
        return None, self._replicate_to_all(now_ms, peers=[target])

    def poll_responses(self) -> list[tuple[str, dict[str, Any]]]:
        out = self._completed
        self._completed = []
        return out

    def debug_state(self) -> dict[str, Any]:
        cfg = self._config()
        if cfg.get("kind") == "joint":
            members = sorted(set(cfg.get("old", [])) | set(cfg.get("new", [])))
            in_joint = True
        else:
            members = sorted(cfg.get("members", []))
            in_joint = False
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
