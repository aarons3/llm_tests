from __future__ import annotations

import copy
import random
from typing import Any

from sim import DiskStorage, Message


def _strict_equal(a: Any, b: Any) -> bool:
    return type(a) is type(b) and a == b


class RaftKVNode:
    def __init__(
        self,
        node_id: str,
        cluster_members: list[str],
        storage: DiskStorage,
        rng: random.Random,
        snapshot_threshold: int = 50,
    ) -> None:
        self.node_id = node_id
        self.cluster_members = list(cluster_members)
        self.storage = storage
        self.rng = rng
        self.snapshot_threshold = snapshot_threshold if snapshot_threshold and snapshot_threshold > 0 else 50

        # Persistent state
        self.current_term: int = 0
        self.voted_for: str | None = None
        self.log: list[dict[str, Any]] = []  # entries after snapshot_index
        self.snapshot_index: int = 0
        self.snapshot_term: int = 0
        self.snap_kv: dict[str, Any] = {}
        self.snap_revision: int = 0
        self.snap_leases: dict[str, Any] = {}  # lease_id -> {"ttl_ms":int,"keys":set[str]}
        self.snap_dedup: dict[str, Any] = {}
        self.snap_members: list[str] = sorted(set(cluster_members))
        self.snap_joint_old: list[str] | None = None
        self.snap_joint_new: list[str] | None = None

        # Volatile state machine (applied)
        self.kv: dict[str, Any] = {}
        self.revision: int = 0
        self.leases: dict[str, Any] = {}
        self.dedup: dict[str, Any] = {}
        self.applied_members: list[str] = sorted(set(cluster_members))
        self.applied_joint_old: list[str] | None = None
        self.applied_joint_new: list[str] | None = None

        self.role: str = "follower"
        self.leader_id: str | None = None
        self.commit_index: int = 0
        self.last_applied: int = 0

        self._timers_initialized: bool = False
        self.election_deadline: int = 0
        self.heartbeat_deadline: int = 0
        self.last_leader_contact: int | None = None

        self.votes: set[str] = set()
        self.prevoting: bool = False
        self.prevote_votes: set[str] = set()
        self.prevote_deadline: int = 0

        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.has_committed_current_term: bool = False

        self.pending: dict[str, dict[str, Any]] = {}  # req_id -> info
        self.pending_reads: dict[str, dict[str, Any]] = {}
        self.responses: list[tuple[str, dict[str, Any]]] = []
        self.lease_deadlines: dict[str, int] = {}
        self.transfer_pending: dict[str, Any] | None = None

        self._restore()

    # ---------- persistence ----------
    def _restore(self) -> None:
        try:
            data = self.storage.read() if hasattr(self.storage, "read") else None
        except Exception:
            data = None
        if not data:
            self._reset_applied_from_snap()
            self.commit_index = self.snapshot_index
            self.last_applied = self.snapshot_index
            return
        self.current_term = int(data.get("current_term", 0))
        self.voted_for = data.get("voted_for")
        self.snapshot_index = int(data.get("snapshot_index", 0))
        self.snapshot_term = int(data.get("snapshot_term", 0))
        self.log = copy.deepcopy(data.get("log", []) or [])
        self.snap_kv = copy.deepcopy(data.get("snap_kv", {}) or {})
        self.snap_revision = int(data.get("snap_revision", 0))
        raw_leases = data.get("snap_leases", {}) or {}
        self.snap_leases = {}
        for lid, v in raw_leases.items():
            self.snap_leases[lid] = {"ttl_ms": int(v.get("ttl_ms", 0)), "keys": set(v.get("keys", []) or [])}
        self.snap_dedup = copy.deepcopy(data.get("snap_dedup", {}) or {})
        self.snap_members = sorted(list(data.get("snap_members", self.cluster_members) or self.cluster_members))
        self.snap_joint_old = list(data["snap_joint_old"]) if data.get("snap_joint_old") else None
        self.snap_joint_new = list(data["snap_joint_new"]) if data.get("snap_joint_new") else None
        self._reset_applied_from_snap()
        self.commit_index = self.snapshot_index
        self.last_applied = self.snapshot_index

    def _reset_applied_from_snap(self) -> None:
        self.kv = copy.deepcopy(self.snap_kv)
        self.revision = int(self.snap_revision)
        self.leases = {}
        for lid, v in self.snap_leases.items():
            self.leases[lid] = {"ttl_ms": int(v["ttl_ms"]), "keys": set(v.get("keys", set()))}
        self.dedup = copy.deepcopy(self.snap_dedup)
        self.applied_members = sorted(list(self.snap_members))
        self.applied_joint_old = list(self.snap_joint_old) if self.snap_joint_old else None
        self.applied_joint_new = list(self.snap_joint_new) if self.snap_joint_new else None

    def _persist(self) -> None:
        snap_leases_ser = {}
        for lid, v in self.snap_leases.items():
            snap_leases_ser[lid] = {"ttl_ms": int(v["ttl_ms"]), "keys": sorted(list(v.get("keys", set())))}
        state = {
            "current_term": int(self.current_term),
            "voted_for": self.voted_for,
            "snapshot_index": int(self.snapshot_index),
            "snapshot_term": int(self.snapshot_term),
            "log": copy.deepcopy(self.log),
            "snap_kv": copy.deepcopy(self.snap_kv),
            "snap_revision": int(self.snap_revision),
            "snap_leases": snap_leases_ser,
            "snap_dedup": copy.deepcopy(self.snap_dedup),
            "snap_members": sorted(list(self.snap_members)),
            "snap_joint_old": list(self.snap_joint_old) if self.snap_joint_old else None,
            "snap_joint_new": list(self.snap_joint_new) if self.snap_joint_new else None,
        }
        self.storage.write(state)

    # ---------- helpers ----------
    def _ensure_timers(self, now_ms: int) -> None:
        if not self._timers_initialized:
            self._timers_initialized = True
            self.election_deadline = now_ms + self.rng.randint(150, 300)
            self.heartbeat_deadline = now_ms + 50
            self.last_leader_contact = None

    def _reset_election_timer(self, now_ms: int) -> None:
        self.election_deadline = now_ms + self.rng.randint(150, 300)

    def _last_log_index(self) -> int:
        return self.snapshot_index + len(self.log)

    def _last_log_term(self) -> int:
        if self.log:
            return int(self.log[-1].get("term", 0))
        return int(self.snapshot_term)

    def _term_at_index(self, idx: int) -> int:
        if idx == 0:
            return 0
        if idx == self.snapshot_index:
            return int(self.snapshot_term)
        if idx < self.snapshot_index:
            return int(self.snapshot_term)  # approximate for old indices
        pos = idx - self.snapshot_index - 1
        if 0 <= pos < len(self.log):
            return int(self.log[pos].get("term", 0))
        return int(self.snapshot_term)

    def _entry_at_index(self, idx: int) -> dict[str, Any] | None:
        if idx <= self.snapshot_index or idx > self._last_log_index():
            return None
        return self.log[idx - self.snapshot_index - 1]

    def _config_sets(self, up_to: int | None = None) -> list[list[str]]:
        # start from snapshot base
        if self.snap_joint_new is not None:
            sets = [sorted(list(self.snap_joint_old or [])), sorted(list(self.snap_joint_new or []))]
        else:
            sets = [sorted(list(self.snap_members))]
        limit = self._last_log_index() if up_to is None else up_to
        # iterate log entries with index <= limit
        for pos, e in enumerate(self.log):
            idx = self.snapshot_index + pos + 1
            if idx > limit:
                break
            t = e.get("type")
            if t == "config_joint":
                sets = [sorted(list(e.get("old_members", []) or [])), sorted(list(e.get("new_members", []) or []))]
            elif t == "config":
                sets = [sorted(list(e.get("members", []) or []))]
        return sets

    def _current_sets(self) -> list[list[str]]:
        return self._config_sets(None)

    def _union_members(self) -> list[str]:
        u: set[str] = set()
        for s in self._current_sets():
            u.update(s)
        return sorted(u)

    def _single_members_from_log(self) -> list[str]:
        sets = self._current_sets()
        if len(sets) == 1:
            return sorted(sets[0])
        # joint: return old (should be rejected elsewhere)
        return sorted(sets[0])

    def _is_joint(self) -> bool:
        return len(self._current_sets()) == 2

    def _quorum_ok(self, votes: set[str], sets: list[list[str]]) -> bool:
        for s in sets:
            if len(set(s)) == 0:
                continue
            need = len(set(s)) // 2 + 1
            cnt = sum(1 for v in votes if v in set(s))
            if cnt < need:
                return False
        return True

    def _match_quorum(self, n: int) -> bool:
        votes: set[str] = set()
        if self._last_log_index() >= n:
            votes.add(self.node_id)
        for peer, mi in self.match_index.items():
            if mi >= n:
                votes.add(peer)
        sets = self._config_sets(n)
        return self._quorum_ok(votes, sets)

    def _has_uncommitted_config(self) -> bool:
        for pos, e in enumerate(self.log):
            idx = self.snapshot_index + pos + 1
            if idx > self.commit_index and e.get("type") in ("config_joint", "config"):
                return True
        return False

    def _log_up_to_date(self, cand_last_term: int, cand_last_index: int) -> bool:
        my_term = self._last_log_term()
        my_idx = self._last_log_index()
        if cand_last_term > my_term:
            return True
        if cand_last_term == my_term and cand_last_index >= my_idx:
            return True
        return False

    def _queue_response(self, req_id: str, resp: dict[str, Any]) -> None:
        self.responses.append((req_id, copy.deepcopy(resp)))

    def _fail_pending(self) -> None:
        hint = self.leader_id
        for req_id in list(self.pending.keys()):
            self._queue_response(req_id, {"ok": False, "error": "not_leader", "leader_hint": hint})
        self.pending.clear()
        for req_id in list(self.pending_reads.keys()):
            self._queue_response(req_id, {"ok": False, "error": "not_leader", "leader_hint": hint})
        self.pending_reads.clear()

    def _step_down(self, leader_id: str | None = None, preserve_transfer: bool = False) -> None:
        was_leader_or_candidate = self.role in ("leader", "candidate")
        self.role = "follower"
        self.leader_id = leader_id
        self.votes = set()
        self.prevoting = False
        self.prevote_votes = set()
        if was_leader_or_candidate:
            # fail pending client work (transfer preserved separately)
            self._fail_pending()
        # lease deadlines are leader-only; clear when stepping down
        # keep them? New leader re-arms. Clear to avoid stale.
        if not preserve_transfer:
            # transfer_pending is handled separately by caller; do not clear here
            pass

    # ---------- replication ----------
    def _ensure_next_index(self, peer: str) -> None:
        if peer not in self.next_index:
            self.next_index[peer] = self.snapshot_index + 1

    def _send_append_entries(self, peer: str) -> Message | None:
        if peer == self.node_id:
            return None
        self._ensure_next_index(peer)
        ni = self.next_index[peer]
        if ni <= self.snapshot_index:
            return self._send_install_snapshot(peer)
        prev_idx = ni - 1
        prev_term = self._term_at_index(prev_idx)
        entries: list[dict[str, Any]] = []
        for pos in range(max(0, ni - self.snapshot_index - 1), len(self.log)):
            entries.append(copy.deepcopy(self.log[pos]))
        payload = {
            "term": int(self.current_term),
            "leader_id": self.node_id,
            "prev_log_index": int(prev_idx),
            "prev_log_term": int(prev_term),
            "entries": entries,
            "leader_commit": int(self.commit_index),
        }
        return Message(src=self.node_id, dst=peer, kind="AppendEntries", payload=payload)

    def _send_install_snapshot(self, peer: str) -> Message:
        snap_leases_ser = {}
        for lid, v in self.snap_leases.items():
            snap_leases_ser[lid] = {"ttl_ms": int(v["ttl_ms"]), "keys": sorted(list(v.get("keys", set())))}
        payload = {
            "term": int(self.current_term),
            "leader_id": self.node_id,
            "snapshot_index": int(self.snapshot_index),
            "snapshot_term": int(self.snapshot_term),
            "snapshot_kv": copy.deepcopy(self.snap_kv),
            "snapshot_revision": int(self.snap_revision),
            "snapshot_leases": snap_leases_ser,
            "snapshot_dedup": copy.deepcopy(self.snap_dedup),
            "snapshot_members": sorted(list(self.snap_members)),
            "snapshot_joint_old": list(self.snap_joint_old) if self.snap_joint_old else None,
            "snapshot_joint_new": list(self.snap_joint_new) if self.snap_joint_new else None,
        }
        return Message(src=self.node_id, dst=peer, kind="InstallSnapshot", payload=payload)

    def _replicate_to_all(self) -> list[Message]:
        msgs: list[Message] = []
        for peer in self._union_members():
            if peer == self.node_id:
                continue
            m = self._send_append_entries(peer)
            if m is not None:
                msgs.append(m)
        return msgs

    def _append_entry(self, entry: dict[str, Any], now_ms: int | None = None, auto_commit: bool = False) -> list[Message]:
        prev_union = self._union_members()
        entry = copy.deepcopy(entry)
        entry["term"] = int(self.current_term)
        self.log.append(entry)
        idx = self._last_log_index()
        self.match_index[self.node_id] = idx
        if entry.get("req_id"):
            self.pending[entry["req_id"]] = {"entry": copy.deepcopy(entry), "index": idx}
        # ensure next_index for new members
        for peer in self._union_members():
            if peer != self.node_id and peer not in self.next_index:
                self.next_index[peer] = self.snapshot_index + 1
        self._persist()
        # replicate to both old and new unions so removed/old nodes learn config changes
        msgs: list[Message] = []
        seen: set[str] = set()
        for peer in sorted(set(prev_union) | set(self._union_members())):
            if peer == self.node_id or peer in seen:
                continue
            seen.add(peer)
            m = self._send_append_entries(peer)
            if m is not None:
                msgs.append(m)
        if auto_commit and now_ms is not None and self.role == "leader" and self._match_quorum(idx):
            msgs.extend(self._try_advance_commit(now_ms))
        return msgs

    # ---------- commit / apply ----------
    def _try_advance_commit(self, now_ms: int) -> list[Message]:
        if self.role != "leader":
            return []
        msgs: list[Message] = []
        # find largest N
        found: int | None = None
        for n in range(self._last_log_index(), self.commit_index, -1):
            e = self._entry_at_index(n)
            if e is None:
                continue
            if int(e.get("term", 0)) != int(self.current_term):
                continue
            if self._match_quorum(n):
                found = n
                break
        if found is not None and found > self.commit_index:
            self.commit_index = found
            if self._entry_at_index(found) is not None and int(self._entry_at_index(found).get("term", 0)) == int(self.current_term):
                self.has_committed_current_term = True
            msgs.extend(self._apply_entries(now_ms))
        return msgs

    def _apply_entries(self, now_ms: int) -> list[Message]:
        msgs: list[Message] = []
        self_excluded = False
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            if self.last_applied <= self.snapshot_index:
                continue
            entry = self._entry_at_index(self.last_applied)
            if entry is None:
                break
            resp = self._apply_entry(entry)
            req_id = entry.get("req_id")
            if resp is not None and req_id:
                self.dedup[req_id] = copy.deepcopy(resp)
                self._queue_response(req_id, resp)
                if req_id in self.pending:
                    del self.pending[req_id]
            # joint finalization by leader
            if entry.get("type") == "config_joint" and self.role == "leader":
                # check if there is already a config entry after this joint in log
                has_final = False
                for pos, e2 in enumerate(self.log):
                    idx2 = self.snapshot_index + pos + 1
                    if idx2 > self.last_applied and e2.get("type") == "config":
                        has_final = True
                        break
                if not has_final:
                    final_entry = {
                        "type": "config",
                        "members": sorted(list(entry.get("new_members", []) or [])),
                        "req_id": req_id,
                        "is_final": True,
                    }
                    # Append final (this persists and replicates)
                    msgs.extend(self._append_entry(final_entry))
            if entry.get("type") == "config" and self.role == "leader":
                members = list(entry.get("members", []) or [])
                if self.node_id not in members:
                    self_excluded = True
        # snapshot compaction
        if self.last_applied - self.snapshot_index >= self.snapshot_threshold:
            self._create_snapshot()
        # arm missing lease deadlines (volatile only)
        if self.role == "leader":
            self._arm_missing_leases(now_ms)
        # reads that were waiting for commit
        msgs.extend(self._check_reads(now_ms))
        if self_excluded and self.role == "leader":
            # step down cleanly after applying config removing self
            self._step_down(leader_id=None)
        return msgs

    def _create_snapshot(self) -> None:
        if self.last_applied <= self.snapshot_index:
            return
        snap_term = self._term_at_index(self.last_applied)
        old_snapshot = self.snapshot_index
        self.snap_kv = copy.deepcopy(self.kv)
        self.snap_revision = int(self.revision)
        self.snap_leases = {}
        for lid, v in self.leases.items():
            self.snap_leases[lid] = {"ttl_ms": int(v["ttl_ms"]), "keys": set(v.get("keys", set()))}
        self.snap_dedup = copy.deepcopy(self.dedup)
        if self.applied_joint_new is not None:
            self.snap_joint_old = list(self.applied_joint_old or [])
            self.snap_joint_new = list(self.applied_joint_new or [])
            self.snap_members = sorted(list(self.applied_joint_old or []))
        else:
            self.snap_joint_old = None
            self.snap_joint_new = None
            self.snap_members = sorted(list(self.applied_members))
        # trim log entries <= last_applied
        # log[pos] corresponds to old_snapshot+pos+1; keep pos where index > last_applied
        keep_start = self.last_applied - old_snapshot  # number of entries to drop
        if keep_start < 0:
            keep_start = 0
        if keep_start > len(self.log):
            keep_start = len(self.log)
        self.log = self.log[keep_start:]
        self.snapshot_index = int(self.last_applied)
        self.snapshot_term = int(snap_term)
        self._persist()

    def _arm_missing_leases(self, now_ms: int) -> None:
        if self.role != "leader":
            return
        for lid, v in list(self.leases.items()):
            if lid not in self.lease_deadlines:
                self.lease_deadlines[lid] = now_ms + int(v["ttl_ms"])

    def _check_reads(self, now_ms: int) -> list[Message]:
        msgs: list[Message] = []
        if self.role != "leader":
            return msgs
        for req_id, rd in list(self.pending_reads.items()):
            if rd.get("stage") == "commit":
                if self.has_committed_current_term:
                    rd["stage"] = "quorum"
                    rd["read_index"] = int(self.commit_index)
                    rd["acks"] = {self.node_id}
                    # send heartbeats
                    msgs.extend(self._replicate_to_all())
                    # single-node case
                    if self._quorum_ok(set(rd["acks"]), self._current_sets()) and self.last_applied >= rd["read_index"]:
                        self._complete_read(req_id, rd)
            elif rd.get("stage") == "quorum":
                if self._quorum_ok(set(rd.get("acks", set())), self._current_sets()) and self.last_applied >= rd.get("read_index", 0):
                    self._complete_read(req_id, rd)
        return msgs

    def _complete_read(self, req_id: str, rd: dict[str, Any]) -> None:
        if req_id not in self.pending_reads:
            return
        del self.pending_reads[req_id]
        key = rd.get("key")
        if key in self.kv:
            ent = self.kv[key]
            resp = {
                "ok": True,
                "found": True,
                "value": copy.deepcopy(ent["value"]),
                "revision": int(self.revision),
                "mod_revision": int(ent["mod_revision"]),
                "version": int(ent["version"]),
            }
        else:
            resp = {
                "ok": True,
                "found": False,
                "value": None,
                "revision": int(self.revision),
                "mod_revision": 0,
                "version": 0,
            }
        self._queue_response(req_id, resp)

    # ---------- state machine apply (deterministic, no now) ----------
    def _apply_entry(self, entry: dict[str, Any]) -> dict[str, Any] | None:
        t = entry.get("type")
        if t == "noop":
            return None
        if t == "put":
            return self._sm_put(entry.get("key"), entry.get("value"), entry.get("lease_id"))
        if t == "delete":
            return self._sm_delete(entry.get("key"))
        if t == "cas":
            return self._sm_cas(entry.get("key"), entry.get("expected"), entry.get("new"))
        if t == "get":
            # logged get (fallback) - read current state
            key = entry.get("key")
            if key in self.kv:
                ent = self.kv[key]
                return {"ok": True, "found": True, "value": copy.deepcopy(ent["value"]), "revision": int(self.revision), "mod_revision": int(ent["mod_revision"]), "version": int(ent["version"])}
            return {"ok": True, "found": False, "value": None, "revision": int(self.revision), "mod_revision": 0, "version": 0}
        if t == "txn":
            return self._sm_txn(entry)
        if t == "lease_grant":
            lid = entry.get("lease_id")
            ttl = entry.get("ttl_ms")
            if lid in self.leases:
                return {"ok": False, "error": "lease_exists"}
            self.leases[lid] = {"ttl_ms": int(ttl), "keys": set()}
            return {"ok": True, "lease_id": lid, "ttl_ms": int(ttl)}
        if t == "lease_keepalive":
            lid = entry.get("lease_id")
            if lid not in self.leases:
                return {"ok": False, "error": "lease_not_found"}
            return {"ok": True, "lease_id": lid, "ttl_ms": int(self.leases[lid]["ttl_ms"])}
        if t == "lease_revoke":
            lid = entry.get("lease_id")
            if lid not in self.leases:
                return {"ok": True, "revoked": False, "deleted_keys": []}
            keys = sorted(list(self.leases[lid].get("keys", set())))
            deleted: list[str] = []
            for k in keys:
                if k in self.kv:
                    del self.kv[k]
                    deleted.append(k)
            del self.leases[lid]
            if deleted:
                self.revision += 1
            return {"ok": True, "revoked": True, "deleted_keys": sorted(deleted)}
        if t == "lease_expire":
            lid = entry.get("lease_id")
            if lid not in self.leases:
                return None
            keys = sorted(list(self.leases[lid].get("keys", set())))
            deleted: list[str] = []
            for k in keys:
                if k in self.kv:
                    del self.kv[k]
                    deleted.append(k)
            del self.leases[lid]
            if deleted:
                self.revision += 1
            return None
        if t == "config_joint":
            self.applied_joint_old = sorted(list(entry.get("old_members", []) or []))
            self.applied_joint_new = sorted(list(entry.get("new_members", []) or []))
            self.applied_members = sorted(list(entry.get("old_members", []) or []))
            return None
        if t == "config":
            self.applied_members = sorted(list(entry.get("members", []) or []))
            self.applied_joint_old = None
            self.applied_joint_new = None
            return {"ok": True, "members": sorted(list(entry.get("members", []) or []))}
        return None

    def _detach_key(self, key: str) -> None:
        if key in self.kv:
            old_lease = self.kv[key].get("lease_id")
            if old_lease and old_lease in self.leases:
                self.leases[old_lease]["keys"].discard(key)

    def _sm_put(self, key: str, value: Any, lease_id: Any) -> dict[str, Any]:
        if lease_id is not None and lease_id not in self.leases:
            return {"ok": False, "error": "lease_not_found"}
        existed = key in self.kv
        prev_version = int(self.kv[key]["version"]) if existed else 0
        self._detach_key(key)
        new_rev = self.revision + 1
        self.kv[key] = {"value": copy.deepcopy(value), "mod_revision": int(new_rev), "version": int(prev_version + 1), "lease_id": lease_id}
        if lease_id is not None:
            self.leases[lease_id]["keys"].add(key)
        self.revision = int(new_rev)
        return {"ok": True, "value": copy.deepcopy(value), "revision": int(new_rev), "mod_revision": int(new_rev), "version": int(prev_version + 1)}

    def _sm_delete(self, key: str) -> dict[str, Any]:
        existed = key in self.kv
        if existed:
            self._detach_key(key)
            del self.kv[key]
            self.revision += 1
        return {"ok": True, "existed": bool(existed)}

    def _sm_cas(self, key: str, expected: Any, new: Any) -> dict[str, Any]:
        if key in self.kv:
            prev = self.kv[key]["value"]
            prev_version = int(self.kv[key]["version"])
        else:
            prev = None
            prev_version = 0
        if _strict_equal(prev, expected):
            self._detach_key(key)
            new_rev = self.revision + 1
            self.kv[key] = {"value": copy.deepcopy(new), "mod_revision": int(new_rev), "version": int(prev_version + 1), "lease_id": None}
            self.revision = int(new_rev)
            return {"ok": True, "swapped": True, "previous": copy.deepcopy(prev), "revision": int(new_rev), "mod_revision": int(new_rev), "version": int(prev_version + 1)}
        return {"ok": True, "swapped": False, "previous": copy.deepcopy(prev)}

    def _sm_txn(self, entry: dict[str, Any]) -> dict[str, Any]:
        compare = entry.get("compare", []) or []
        all_pass = True
        for cmp in compare:
            key = cmp.get("key")
            target = cmp.get("target")
            op = cmp.get("op")
            cval = cmp.get("value")
            if key in self.kv:
                ent = self.kv[key]
                exists = True
                version = int(ent["version"])
                mod_rev = int(ent["mod_revision"])
                val = ent["value"]
            else:
                exists = False
                version = 0
                mod_rev = 0
                val = None
            if target == "value":
                actual = val
            elif target == "exists":
                actual = exists
            elif target == "version":
                actual = version
            elif target == "mod_revision":
                actual = mod_rev
            else:
                actual = None
            ok = False
            if op == "=":
                ok = _strict_equal(actual, cval)
            elif op == "!=":
                ok = not _strict_equal(actual, cval)
            elif op in ("<", "<=", ">", ">="):
                if actual is None or cval is None or isinstance(actual, bool) or isinstance(cval, bool):
                    ok = False
                else:
                    try:
                        if op == "<":
                            ok = actual < cval
                        elif op == "<=":
                            ok = actual <= cval
                        elif op == ">":
                            ok = actual > cval
                        elif op == ">=":
                            ok = actual >= cval
                    except Exception:
                        ok = False
            else:
                ok = False
            if not ok:
                all_pass = False
                break
        branch = entry.get("success", []) if all_pass else entry.get("failure", [])
        # pre-validate leases for put sub-ops
        for sub in branch:
            if isinstance(sub, dict) and sub.get("type") == "put":
                lid = sub.get("lease_id")
                if lid is not None and lid not in self.leases:
                    return {"ok": False, "error": "lease_not_found"}
        responses: list[dict[str, Any]] = []
        mutated = False
        # prospective revision for mutating sub-ops
        prospective_rev = self.revision + 1
        for sub in branch:
            if not isinstance(sub, dict):
                continue
            st = sub.get("type")
            if st == "put":
                key = sub.get("key")
                value = sub.get("value")
                lid = sub.get("lease_id")
                existed = key in self.kv
                prev_version = int(self.kv[key]["version"]) if existed else 0
                self._detach_key(key)
                self.kv[key] = {"value": copy.deepcopy(value), "mod_revision": int(prospective_rev), "version": int(prev_version + 1), "lease_id": lid}
                if lid is not None:
                    self.leases[lid]["keys"].add(key)
                mutated = True
                responses.append({"ok": True, "value": copy.deepcopy(value), "revision": int(prospective_rev), "mod_revision": int(prospective_rev), "version": int(prev_version + 1)})
            elif st == "delete":
                key = sub.get("key")
                existed = key in self.kv
                if existed:
                    self._detach_key(key)
                    del self.kv[key]
                    mutated = True
                responses.append({"ok": True, "existed": bool(existed)})
            elif st == "get":
                key = sub.get("key")
                if key in self.kv:
                    ent = self.kv[key]
                    responses.append({"ok": True, "found": True, "value": copy.deepcopy(ent["value"]), "revision": int(self.revision + (1 if mutated else 0)), "mod_revision": int(ent["mod_revision"]), "version": int(ent["version"])})
                else:
                    responses.append({"ok": True, "found": False, "value": None, "revision": int(self.revision), "mod_revision": 0, "version": 0})
            elif st == "cas":
                # not expected in txn, but handle as standalone-ish
                r = self._sm_cas(sub.get("key"), sub.get("expected"), sub.get("new"))
                if r.get("swapped"):
                    mutated = True
                responses.append(r)
            else:
                responses.append({"ok": False, "error": "unknown_op"})
        if mutated:
            self.revision = int(prospective_rev)
        return {"ok": True, "succeeded": bool(all_pass), "responses": responses}

    # ---------- elections ----------
    def _start_prevote(self, now_ms: int) -> list[Message]:
        self.prevoting = True
        self.prevote_votes = {self.node_id}
        timeout = self.rng.randint(150, 300)
        self.prevote_deadline = now_ms + timeout
        self.election_deadline = self.prevote_deadline
        msgs: list[Message] = []
        for peer in self._union_members():
            if peer == self.node_id:
                continue
            msgs.append(Message(
                src=self.node_id, dst=peer, kind="PreVote",
                payload={
                    "term": int(self.current_term),
                    "next_term": int(self.current_term + 1),
                    "candidate_id": self.node_id,
                    "last_log_index": int(self._last_log_index()),
                    "last_log_term": int(self._last_log_term()),
                },
            ))
        # single node: prevote quorum immediate
        if self._quorum_ok(self.prevote_votes, self._current_sets()):
            return self._start_election(now_ms)
        return msgs

    def _start_election(self, now_ms: int) -> list[Message]:
        self.current_term += 1
        self.voted_for = self.node_id
        self.role = "candidate"
        self.leader_id = None
        self.votes = {self.node_id}
        self.prevoting = False
        self.prevote_votes = set()
        self._reset_election_timer(now_ms)
        self._persist()
        msgs: list[Message] = []
        for peer in self._union_members():
            if peer == self.node_id:
                continue
            msgs.append(Message(
                src=self.node_id, dst=peer, kind="RequestVote",
                payload={
                    "term": int(self.current_term),
                    "candidate_id": self.node_id,
                    "last_log_index": int(self._last_log_index()),
                    "last_log_term": int(self._last_log_term()),
                },
            ))
        if self._quorum_ok(self.votes, self._current_sets()):
            return self._become_leader(now_ms)
        return msgs

    def _become_leader(self, now_ms: int) -> list[Message]:
        self.role = "leader"
        self.leader_id = self.node_id
        self.votes = set()
        self.prevoting = False
        self.has_committed_current_term = False
        self.last_leader_contact = now_ms
        self.heartbeat_deadline = now_ms + 50
        self.next_index = {}
        self.match_index = {self.node_id: int(self._last_log_index())}
        peers = set(self._union_members()) | set(self.cluster_members)
        for peer in peers:
            if peer != self.node_id:
                self.next_index[peer] = int(self._last_log_index() + 1)
        # arm lease deadlines
        self.lease_deadlines = {}
        for lid, v in self.leases.items():
            self.lease_deadlines[lid] = now_ms + int(v["ttl_ms"])
        # append noop
        msgs: list[Message] = []
        msgs.extend(self._append_entry({"type": "noop", "req_id": None}))
        # try commit (single node)
        msgs.extend(self._try_advance_commit(now_ms))
        # if joint already committed, append final
        if len(self._current_sets()) == 2:
            # find last joint entry index
            joint_idx = None
            joint_entry = None
            for pos, e in enumerate(self.log):
                if e.get("type") == "config_joint":
                    joint_idx = self.snapshot_index + pos + 1
                    joint_entry = e
            if joint_entry is not None and joint_idx is not None and joint_idx <= self.commit_index:
                # check no final after
                has_final = any(e.get("type") == "config" for e in self.log if (self.snapshot_index + self.log.index(e) + 1) > joint_idx) if False else False
                # simpler: scan after joint_idx
                has_final = False
                for pos, e in enumerate(self.log):
                    if self.snapshot_index + pos + 1 > joint_idx and e.get("type") == "config":
                        has_final = True
                        break
                if not has_final:
                    msgs.extend(self._append_entry({
                        "type": "config",
                        "members": sorted(list(joint_entry.get("new_members", []) or [])),
                        "req_id": joint_entry.get("req_id"),
                        "is_final": True,
                    }))
        return msgs

    # ---------- tick ----------
    def on_tick(self, now_ms: int) -> list[Message]:
        self._ensure_timers(now_ms)
        msgs: list[Message] = []
        # transfer waiting phase (follower after TimeoutNow) - check deadline regardless of role
        if self.transfer_pending is not None and self.transfer_pending.get("phase") == "waiting":
            if now_ms >= self.transfer_pending.get("deadline", 0):
                self._queue_response(self.transfer_pending["req_id"], {"ok": False, "error": "transfer_timeout"})
                self.transfer_pending = None
            else:
                return msgs
        if self.role == "leader":
            # transfer handling
            if self.transfer_pending is not None:
                tp = self.transfer_pending
                if tp.get("phase") == "catchup":
                    if now_ms >= tp.get("deadline", 0):
                        self._queue_response(tp["req_id"], {"ok": False, "error": "transfer_timeout"})
                        self.transfer_pending = None
                        return msgs
                    target = tp["target"]
                    if int(self.match_index.get(target, 0)) >= int(self._last_log_index()):
                        # send TimeoutNow and step down
                        timeout_msg = Message(
                            src=self.node_id, dst=target, kind="TimeoutNow",
                            payload={"term": int(self.current_term), "leader_id": self.node_id, "force": True, "target": target},
                        )
                        tp["phase"] = "waiting"
                        # step down preserving transfer
                        was = self.role
                        self.role = "follower"
                        self.leader_id = None
                        self.votes = set()
                        self.prevoting = False
                        if was == "leader":
                            self._fail_pending()
                        self._reset_election_timer(now_ms)
                        return [timeout_msg]
                    else:
                        m = self._send_append_entries(target)
                        if m is not None:
                            msgs.append(m)
                        return msgs
                elif tp.get("phase") == "waiting":
                    if now_ms >= tp.get("deadline", 0):
                        self._queue_response(tp["req_id"], {"ok": False, "error": "transfer_timeout"})
                        self.transfer_pending = None
                    return msgs
            # lease expiry (leader only, deterministic via log)
            expired: list[str] = []
            for lid, deadline in list(self.lease_deadlines.items()):
                if deadline <= now_ms and lid in self.leases:
                    expired.append(lid)
            for lid in expired:
                if lid in self.lease_deadlines:
                    del self.lease_deadlines[lid]
                if lid in self.leases:
                    msgs.extend(self._append_entry({"type": "lease_expire", "lease_id": lid, "req_id": None}))
            # joint finalization periodic check
            if len(self._current_sets()) == 2:
                # find joint
                for pos, e in enumerate(self.log):
                    if e.get("type") == "config_joint":
                        jidx = self.snapshot_index + pos + 1
                        if jidx <= self.commit_index:
                            has_final = False
                            for pos2, e2 in enumerate(self.log):
                                if self.snapshot_index + pos2 + 1 > jidx and e2.get("type") == "config":
                                    has_final = True
                                    break
                            if not has_final:
                                msgs.extend(self._append_entry({
                                    "type": "config",
                                    "members": sorted(list(e.get("new_members", []) or [])),
                                    "req_id": e.get("req_id"),
                                    "is_final": True,
                                }))
                        break
            # heartbeat
            if now_ms >= self.heartbeat_deadline:
                self.heartbeat_deadline = now_ms + 50
                msgs.extend(self._replicate_to_all())
            # reads waiting
            msgs.extend(self._check_reads(now_ms))
            # periodic commit advancement (covers single-node and final-config appends)
            msgs.extend(self._try_advance_commit(now_ms))
            return msgs
        else:
            if self.prevoting and now_ms >= self.prevote_deadline:
                self.prevoting = False
                self.prevote_votes = set()
                self._reset_election_timer(now_ms)
                return msgs
            if now_ms >= self.election_deadline:
                # if transfer waiting, suppress election a bit? Allow after timeout handled.
                # Still start prevote; heartbeat from new leader will reset.
                return self._start_prevote(now_ms)
            return msgs

    # ---------- messages ----------
    def on_message(self, now_ms: int, msg: Message) -> list[Message]:
        self._ensure_timers(now_ms)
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
        next_term = int(p.get("next_term", 0))
        granted = False
        if next_term > int(self.current_term):
            if msg.src not in self._union_members():
                granted = False
            elif self.role != "leader":
                if self.last_leader_contact is None or (now_ms - self.last_leader_contact >= 150):
                    if self._log_up_to_date(int(p.get("last_log_term", 0)), int(p.get("last_log_index", 0))):
                        granted = True
        if granted:
            self._reset_election_timer(now_ms)
        return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp", payload={"term": int(self.current_term), "granted": bool(granted), "candidate_id": msg.src})]

    def _handle_prevote_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > int(self.current_term):
            self.current_term = int(p["term"])
            self.voted_for = None
            self._step_down(leader_id=None)
            self._persist()
            return []
        if not self.prevoting:
            return []
        if p.get("granted"):
            self.prevote_votes.add(msg.src)
            if self._quorum_ok(self.prevote_votes, self._current_sets()):
                return self._start_election(now_ms)
        return []

    def _handle_request_vote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        candidate = msg.src
        changed = False
        if term > int(self.current_term):
            self.current_term = term
            self.voted_for = None
            self._step_down(leader_id=None)
            changed = True
        granted = False
        if term >= int(self.current_term):
            if candidate not in self._union_members():
                granted = False
            elif (self.voted_for is None or self.voted_for == candidate) and self._log_up_to_date(int(p.get("last_log_term", 0)), int(p.get("last_log_index", 0))):
                # if leader with same term, voted_for is self, so denied above unless candidate==self
                granted = True
                self.voted_for = candidate
                changed = True
                self._reset_election_timer(now_ms)
        if changed:
            self._persist()
        return [Message(src=self.node_id, dst=candidate, kind="RequestVoteResp", payload={"term": int(self.current_term), "granted": bool(granted), "candidate_id": candidate})]

    def _handle_request_vote_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > int(self.current_term):
            self.current_term = int(p["term"])
            self.voted_for = None
            self._step_down(leader_id=None)
            self._persist()
            return []
        if self.role != "candidate":
            return []
        if p.get("granted"):
            self.votes.add(msg.src)
            if self._quorum_ok(self.votes, self._current_sets()):
                return self._become_leader(now_ms)
        return []

    def _handle_append_entries(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < int(self.current_term):
            return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp", payload={"term": int(self.current_term), "success": False, "match_index": int(self._last_log_index())})]
        changed = False
        if term > int(self.current_term):
            self.current_term = term
            self.voted_for = None
            changed = True
        if self.role in ("leader", "candidate"):
            self._step_down(leader_id=msg.src)
        self.leader_id = msg.src
        self.last_leader_contact = now_ms
        self._reset_election_timer(now_ms)
        prev_idx = int(p.get("prev_log_index", 0))
        prev_term = int(p.get("prev_log_term", 0))
        entries = p.get("entries", []) or []
        # consistency check
        ok = True
        if prev_idx == 0:
            ok = True
        elif prev_idx <= self.snapshot_index:
            if prev_idx == self.snapshot_index:
                ok = (prev_term == int(self.snapshot_term))
            else:
                ok = True
        elif prev_idx <= self._last_log_index():
            ok = (self._term_at_index(prev_idx) == prev_term)
        else:
            ok = False
        if not ok:
            return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp", payload={"term": int(self.current_term), "success": False, "match_index": int(self._last_log_index()), "conflict_index": int(self._last_log_index() + 1)})]
        log_changed = False
        # apply entries
        for i, e in enumerate(entries):
            idx = prev_idx + 1 + i
            if idx <= self.snapshot_index:
                continue
            if idx <= self._last_log_index():
                existing = self._entry_at_index(idx)
                if existing is not None and int(existing.get("term", 0)) == int(e.get("term", 0)):
                    continue
                # truncate from idx
                keep = idx - self.snapshot_index - 1
                self.log = self.log[:keep]
                log_changed = True
                # append this and remaining
                for e2 in entries[i:]:
                    self.log.append(copy.deepcopy(e2))
                log_changed = True
                break
            else:
                # append remaining
                for e2 in entries[i:]:
                    self.log.append(copy.deepcopy(e2))
                log_changed = True
                break
        leader_commit = int(p.get("leader_commit", 0))
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, self._last_log_index())
        msgs: list[Message] = []
        if self.last_applied < self.commit_index:
            msgs.extend(self._apply_entries(now_ms))
        if log_changed or changed:
            self._persist()
        # transfer success detection
        if self.transfer_pending is not None and self.transfer_pending.get("phase") == "waiting" and msg.src == self.transfer_pending.get("target"):
            self._queue_response(self.transfer_pending["req_id"], {"ok": True, "new_leader": msg.src})
            self.transfer_pending = None
        return msgs + [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp", payload={"term": int(self.current_term), "success": True, "match_index": int(self._last_log_index())})]

    def _handle_append_entries_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > int(self.current_term):
            self.current_term = int(p["term"])
            self.voted_for = None
            self._step_down(leader_id=None)
            self._persist()
            return []
        if self.role != "leader" or int(p.get("term", 0)) != int(self.current_term):
            return []
        if p.get("success"):
            mi = int(p.get("match_index", 0))
            if mi > int(self.match_index.get(msg.src, 0)):
                self.match_index[msg.src] = mi
            self.next_index[msg.src] = mi + 1
            msgs: list[Message] = []
            msgs.extend(self._try_advance_commit(now_ms))
            # read acks
            for req_id, rd in list(self.pending_reads.items()):
                if rd.get("stage") == "quorum":
                    rd.setdefault("acks", set()).add(msg.src)
                    if self._quorum_ok(set(rd.get("acks", set())), self._current_sets()) and self.last_applied >= rd.get("read_index", 0):
                        self._complete_read(req_id, rd)
            return msgs
        else:
            # backtrack
            cur_ni = int(self.next_index.get(msg.src, self._last_log_index() + 1))
            conflict = p.get("conflict_index")
            if isinstance(conflict, int) and conflict >= 1:
                self.next_index[msg.src] = max(1, min(cur_ni - 1, conflict))
            else:
                self.next_index[msg.src] = max(1, cur_ni - 1)
            return []

    def _handle_install_snapshot(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < int(self.current_term):
            return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp", payload={"term": int(self.current_term), "success": False, "match_index": int(self._last_log_index())})]
        if term > int(self.current_term):
            self.current_term = term
            self.voted_for = None
            self._step_down(leader_id=msg.src)
        elif self.role in ("leader", "candidate"):
            self._step_down(leader_id=msg.src)
        self.leader_id = msg.src
        self.last_leader_contact = now_ms
        self._reset_election_timer(now_ms)
        snap_idx = int(p.get("snapshot_index", 0))
        snap_term = int(p.get("snapshot_term", 0))
        if snap_idx <= self.snapshot_index:
            return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp", payload={"term": int(self.current_term), "success": True, "match_index": int(self._last_log_index())})]
        # determine if existing log entry at snap_idx matches term
        keep_log: list[dict[str, Any]] = []
        if snap_idx <= self._last_log_index():
            existing = self._entry_at_index(snap_idx)
            if existing is not None and int(existing.get("term", 0)) == snap_term:
                # keep entries after snap_idx
                for pos, e in enumerate(self.log):
                    if self.snapshot_index + pos + 1 > snap_idx:
                        keep_log.append(copy.deepcopy(e))
        self.snapshot_index = snap_idx
        self.snapshot_term = snap_term
        self.snap_kv = copy.deepcopy(p.get("snapshot_kv", {}) or {})
        self.snap_revision = int(p.get("snapshot_revision", 0))
        raw_leases = p.get("snapshot_leases", {}) or {}
        self.snap_leases = {}
        for lid, v in raw_leases.items():
            self.snap_leases[lid] = {"ttl_ms": int(v.get("ttl_ms", 0)), "keys": set(v.get("keys", []) or [])}
        self.snap_dedup = copy.deepcopy(p.get("snapshot_dedup", {}) or {})
        self.snap_members = sorted(list(p.get("snapshot_members", []) or []))
        self.snap_joint_old = list(p["snapshot_joint_old"]) if p.get("snapshot_joint_old") else None
        self.snap_joint_new = list(p["snapshot_joint_new"]) if p.get("snapshot_joint_new") else None
        self.log = keep_log
        self._reset_applied_from_snap()
        self.commit_index = snap_idx
        self.last_applied = snap_idx
        self._persist()
        if self.transfer_pending is not None and self.transfer_pending.get("phase") == "waiting" and msg.src == self.transfer_pending.get("target"):
            self._queue_response(self.transfer_pending["req_id"], {"ok": True, "new_leader": msg.src})
            self.transfer_pending = None
        return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp", payload={"term": int(self.current_term), "success": True, "match_index": int(self._last_log_index())})]

    def _handle_install_snapshot_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > int(self.current_term):
            self.current_term = int(p["term"])
            self.voted_for = None
            self._step_down(leader_id=None)
            self._persist()
            return []
        if self.role != "leader" or int(p.get("term", 0)) != int(self.current_term):
            return []
        if p.get("success"):
            mi = int(p.get("match_index", 0))
            if mi > int(self.match_index.get(msg.src, 0)):
                self.match_index[msg.src] = mi
            self.next_index[msg.src] = mi + 1
            return self._try_advance_commit(now_ms)
        return []

    def _handle_timeout_now(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < int(self.current_term):
            return []
        if self.role == "leader":
            return []
        if term > int(self.current_term):
            self.current_term = term
            self.voted_for = None
        # force election (bypass PreVote)
        return self._start_election(now_ms)

    # ---------- client ----------
    def client_request(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        self._ensure_timers(now_ms)
        # dedup (applied)
        if req_id in self.dedup:
            return (copy.deepcopy(self.dedup[req_id]), [])
        # already pending (leader-appended or read)
        if req_id in self.pending or req_id in self.pending_reads:
            return (None, [])
        if self.role != "leader":
            return ({"ok": False, "error": "not_leader", "leader_hint": self.leader_id}, [])
        # transfer pause for mutating ops
        if self.transfer_pending is not None:
            typ = op.get("type")
            if typ in ("put", "delete", "cas", "txn", "lease_grant", "lease_keepalive", "lease_revoke", "config_add", "config_remove", "config_set", "transfer_leader"):
                return ({"ok": False, "error": "transfer_in_progress"}, [])
        typ = op.get("type")
        if typ == "get":
            return self._client_get(now_ms, req_id, op)
        if typ == "transfer_leader":
            return self._client_transfer(now_ms, req_id, op)
        if typ == "config_set":
            return self._client_config_set(now_ms, req_id, op)
        if typ == "config_add":
            return self._client_config_add_remove(now_ms, req_id, op, is_add=True)
        if typ == "config_remove":
            return self._client_config_add_remove(now_ms, req_id, op, is_add=False)
        if typ == "lease_grant":
            ttl = op.get("ttl_ms")
            if not isinstance(ttl, int) or isinstance(ttl, bool) or ttl <= 0:
                return ({"ok": False, "error": "invalid_ttl"}, [])
            lid = op.get("lease_id")
            if lid in self.leases:
                return ({"ok": False, "error": "lease_exists"}, [])
            entry = {"type": "lease_grant", "lease_id": lid, "ttl_ms": int(ttl), "req_id": req_id}
            # arm deadline optimistically (volatile)
            self.lease_deadlines[lid] = now_ms + int(ttl)
            msgs = self._append_entry(entry, now_ms=now_ms, auto_commit=True)
            return (None, msgs)
        if typ == "lease_keepalive":
            lid = op.get("lease_id")
            if lid not in self.leases:
                return ({"ok": False, "error": "lease_not_found"}, [])
            if lid in self.lease_deadlines and now_ms >= self.lease_deadlines[lid]:
                return ({"ok": False, "error": "lease_not_found"}, [])
            ttl = int(self.leases[lid]["ttl_ms"])
            self.lease_deadlines[lid] = now_ms + ttl
            entry = {"type": "lease_keepalive", "lease_id": lid, "req_id": req_id}
            msgs = self._append_entry(entry, now_ms=now_ms, auto_commit=True)
            return (None, msgs)
        if typ == "lease_revoke":
            entry = {"type": "lease_revoke", "lease_id": op.get("lease_id"), "req_id": req_id}
            msgs = self._append_entry(entry, now_ms=now_ms, auto_commit=True)
            if op.get("lease_id") in self.lease_deadlines:
                # will be cleared on apply; keep deadline until apply? remove optimistically
                pass
            return (None, msgs)
        if typ == "put":
            entry = {"type": "put", "key": op.get("key"), "value": copy.deepcopy(op.get("value")), "lease_id": op.get("lease_id"), "req_id": req_id}
            return (None, self._append_entry(entry, now_ms=now_ms, auto_commit=True))
        if typ == "delete":
            entry = {"type": "delete", "key": op.get("key"), "req_id": req_id}
            return (None, self._append_entry(entry, now_ms=now_ms, auto_commit=True))
        if typ == "cas":
            entry = {"type": "cas", "key": op.get("key"), "expected": copy.deepcopy(op.get("expected")), "new": copy.deepcopy(op.get("new")), "req_id": req_id}
            return (None, self._append_entry(entry, now_ms=now_ms, auto_commit=True))
        if typ == "txn":
            entry = {
                "type": "txn",
                "compare": copy.deepcopy(op.get("compare", []) or []),
                "success": copy.deepcopy(op.get("success", []) or []),
                "failure": copy.deepcopy(op.get("failure", []) or []),
                "req_id": req_id,
            }
            return (None, self._append_entry(entry, now_ms=now_ms, auto_commit=True))
        return ({"ok": False, "error": "unknown_op"}, [])

    def _client_get(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        key = op.get("key")
        if not self.has_committed_current_term:
            self.pending_reads[req_id] = {"key": key, "stage": "commit", "read_index": int(self.commit_index), "acks": {self.node_id}}
            msgs = self._append_entry({"type": "noop", "req_id": None})
            # try immediate commit (single node)
            msgs.extend(self._try_advance_commit(now_ms))
            return (None, msgs)
        # ReadIndex
        rd = {"key": key, "stage": "quorum", "read_index": int(self.commit_index), "acks": {self.node_id}}
        self.pending_reads[req_id] = rd
        if self._quorum_ok({self.node_id}, self._current_sets()) and self.last_applied >= rd["read_index"]:
            self._complete_read(req_id, rd)
            return (None, [])
        msgs = self._replicate_to_all()
        return (None, msgs)

    def _client_transfer(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        target = op.get("target")
        if target == self.node_id or target not in self._union_members():
            return ({"ok": False, "error": "invalid_target"}, [])
        if self.transfer_pending is not None:
            return ({"ok": False, "error": "transfer_in_progress"}, [])
        self.transfer_pending = {"req_id": req_id, "target": target, "phase": "catchup", "deadline": now_ms + 700}
        # immediate catch-up attempt
        m = self._send_append_entries(target)
        return (None, [m] if m is not None else [])

    def _client_config_set(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        members = op.get("members")
        if not isinstance(members, list) or len(members) == 0:
            return ({"ok": False, "error": "cannot_remove_last"}, [])
        if self._is_joint() or self._has_uncommitted_config() or self.pending_config_active() or not self.has_committed_current_term:
            return ({"ok": False, "error": "config_in_progress"}, [])
        old_members = self._single_members_from_log()
        new_members = sorted(set(members))
        entry = {"type": "config_joint", "old_members": sorted(old_members), "new_members": new_members, "req_id": req_id}
        return (None, self._append_entry(entry, now_ms=now_ms, auto_commit=True))

    def pending_config_active(self) -> bool:
        for req_id, info in self.pending.items():
            if info.get("entry", {}).get("type") in ("config_joint", "config"):
                return True
        return False

    def _client_config_add_remove(self, now_ms: int, req_id: str, op: dict[str, Any], is_add: bool) -> tuple[dict[str, Any] | None, list[Message]]:
        node_id = op.get("node_id")
        if self._is_joint() or self._has_uncommitted_config() or self.pending_config_active():
            return ({"ok": False, "error": "config_in_progress"}, [])
        current = self._single_members_from_log()
        if is_add:
            new_members = sorted(set(current) | {node_id})
        else:
            new_members = sorted(set(current) - {node_id})
            if len(new_members) == 0:
                return ({"ok": False, "error": "cannot_remove_last"}, [])
        entry = {"type": "config", "members": new_members, "req_id": req_id}
        return (None, self._append_entry(entry, now_ms=now_ms, auto_commit=True))

    def poll_responses(self) -> list[tuple[str, dict[str, Any]]]:
        out = self.responses
        self.responses = []
        return out

    def debug_state(self) -> dict[str, Any]:
        sets = self._current_sets()
        in_joint = len(sets) == 2
        members = sorted(set().union(*[set(s) for s in sets])) if sets else []
        return {
            "node_id": self.node_id,
            "role": self.role,
            "current_term": int(self.current_term),
            "voted_for": self.voted_for,
            "commit_index": int(self.commit_index),
            "last_applied": int(self.last_applied),
            "last_log_index": int(self._last_log_index()),
            "last_log_term": int(self._last_log_term()),
            "snapshot_index": int(self.snapshot_index),
            "snapshot_term": int(self.snapshot_term),
            "log_length": int(len(self.log)),
            "members": members,
            "in_joint": bool(in_joint),
            "leader_id": self.leader_id,
        }
