from __future__ import annotations
import copy
import random
from typing import Any

try:
    from sim import DiskStorage, Message
except Exception:
    DiskStorage = object  # type: ignore
    from dataclasses import dataclass
    @dataclass(frozen=True)
    class Message:  # type: ignore
        src: str
        dst: str
        kind: str
        payload: dict[str, Any]


def _strict_eq(a: Any, b: Any) -> bool:
    return type(a) is type(b) and a == b

def _is_bool(x: Any) -> bool:
    return type(x) is bool

class RaftKVNode:
    def __init__(self, node_id: str, cluster_members: list[str], storage, rng: random.Random, snapshot_threshold: int = 50):
        self.node_id = node_id
        self.storage = storage
        self.rng = rng
        self.snapshot_threshold = int(snapshot_threshold) if snapshot_threshold else 50
        self.role = "follower"
        self.current_term = 0
        self.voted_for: str | None = None
        self.commit_index = 0
        self.last_applied = 0
        self.log: list[dict[str, Any]] = []
        self.leader_id: str | None = None
        # SM
        self.kv: dict[str, dict[str, Any]] = {}
        self.revision = 0
        self.leases: dict[str, dict[str, Any]] = {}  # lease_id -> {"ttl_ms":int, "keys":set}
        self.dedup: dict[str, dict[str, Any]] = {}
        # snapshot SM
        self.snapshot_index = 0
        self.snapshot_term = 0
        self.snapshot_kv: dict[str, Any] = {}
        self.snapshot_revision = 0
        self.snapshot_leases: dict[str, Any] = {}
        self.snapshot_dedup: dict[str, Any] = {}
        self.snapshot_config: dict[str, Any] = {"kind": "single", "members": sorted(set(cluster_members))}
        self.applied_config: dict[str, Any] = copy.deepcopy(self.snapshot_config)
        # timers
        self._initialized = False
        self.last_now_ms: int | None = None
        self.election_deadline = 0
        self.last_leader_contact: int | None = None
        self.last_heartbeat_ms: int | None = None
        # leader state
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.committed_in_term = False
        self._hb_seq = 0
        # election phases
        self.in_pre_vote = False
        self.pre_vote_votes: set[str] = set()
        self.candidate_votes: set[str] = set()
        self._pre_vote_next_term = 0
        # pending
        self.pending: dict[str, dict[str, Any]] = {}  # req_id -> info
        self.pending_reads: dict[str, dict[str, Any]] = {}
        self._responses: list[tuple[str, dict[str, Any]]] = []
        self.transfer_pending: dict[str, Any] | None = None
        self.lease_deadlines: dict[str, int] = {}  # leader only
        self._expired_marked: set[str] = set()

        # restore
        try:
            data = storage.read() if hasattr(storage, "read") else None
        except Exception:
            data = None
        if data:
            self.current_term = int(data.get("current_term", 0))
            self.voted_for = data.get("voted_for")
            self.commit_index = int(data.get("commit_index", 0))
            self.log = copy.deepcopy(data.get("log", []))
            self.snapshot_index = int(data.get("snapshot_index", 0))
            self.snapshot_term = int(data.get("snapshot_term", 0))
            self.snapshot_kv = copy.deepcopy(data.get("snapshot_kv", {}))
            self.snapshot_revision = int(data.get("snapshot_revision", 0))
            self.snapshot_leases = copy.deepcopy(data.get("snapshot_leases", {}))
            self.snapshot_dedup = copy.deepcopy(data.get("snapshot_dedup", {}))
            self.snapshot_config = copy.deepcopy(data.get("snapshot_config", {"kind": "single", "members": sorted(set(cluster_members))}))
            self.applied_config = copy.deepcopy(self.snapshot_config)
            self.kv = copy.deepcopy(self.snapshot_kv)
            self.revision = self.snapshot_revision
            self.dedup = copy.deepcopy(self.snapshot_dedup)
            self.leases = {}
            for lid, v in self.snapshot_leases.items():
                self.leases[lid] = {"ttl_ms": int(v.get("ttl_ms", 0)), "keys": set(v.get("keys", []))}
            self.last_applied = self.snapshot_index
            # replay committed entries
            while self.last_applied < self.commit_index:
                nxt = self.last_applied + 1
                e = self._entry_at(nxt)
                if e is None:
                    break
                self._apply_entry(e)
                self.last_applied += 1
            # if snapshot was taken, last_applied should == snapshot_index before replay; above works
            # Ensure applied_config reflects replay (apply does)

    # ---------- helpers ----------
    def _ensure_init(self, now_ms: int):
        self.last_now_ms = now_ms
        if not self._initialized:
            self._initialized = True
            self.last_leader_contact = None
            self.election_deadline = now_ms + self.rng.randint(150, 300)
            self.last_heartbeat_ms = now_ms

    def _reset_election_timer(self, now_ms: int):
        self.election_deadline = now_ms + self.rng.randint(150, 300)

    def _last_log_index(self) -> int:
        return self.snapshot_index + len(self.log)

    def _last_log_term(self) -> int:
        if self.log:
            return int(self.log[-1].get("term", 0))
        return self.snapshot_term

    def _entry_at(self, idx: int):
        if idx == 0:
            return {"index": 0, "term": 0}
        if idx == self.snapshot_index:
            return {"index": idx, "term": self.snapshot_term}
        if idx < self.snapshot_index or idx > self._last_log_index():
            return None
        return self.log[idx - self.snapshot_index - 1]

    def _latest_config(self) -> dict[str, Any]:
        for e in reversed(self.log):
            t = e.get("type")
            if t == "config_joint":
                return {"kind": "joint", "old": sorted(set(e.get("old_members", []))), "new": sorted(set(e.get("new_members", [])))}
            if t in ("config_final", "config_add", "config_remove"):
                return {"kind": "single", "members": sorted(set(e.get("members", [])))}
        return copy.deepcopy(self.snapshot_config)

    def _quorum_sets(self) -> list[set[str]]:
        cfg = self._latest_config()
        if cfg.get("kind") == "joint":
            return [set(cfg.get("old", [])), set(cfg.get("new", []))]
        return [set(cfg.get("members", []))]

    def _union_members(self) -> list[str]:
        cfg = self._latest_config()
        if cfg.get("kind") == "joint":
            return sorted(set(cfg.get("old", [])) | set(cfg.get("new", [])))
        return sorted(set(cfg.get("members", [])))

    def _is_joint(self) -> bool:
        return self._latest_config().get("kind") == "joint"

    def _quorum_satisfied(self, acks: set[str]) -> bool:
        sets = self._quorum_sets()
        if not sets:
            return False
        for s in sets:
            if not s:
                return False
            if len(acks & s) <= len(s) // 2:
                return False
        return True

    def _persist(self):
        # snapshot leases serializable
        snap_leases = {}
        for lid, v in self.snapshot_leases.items():
            # snapshot_leases already serializable form
            snap_leases[lid] = copy.deepcopy(v)
        state = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "commit_index": self.commit_index,
            "log": copy.deepcopy(self.log),
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "snapshot_kv": copy.deepcopy(self.snapshot_kv),
            "snapshot_revision": self.snapshot_revision,
            "snapshot_leases": snap_leases,
            "snapshot_dedup": copy.deepcopy(self.snapshot_dedup),
            "snapshot_config": copy.deepcopy(self.snapshot_config),
        }
        self.storage.write(state)

    def _queue(self, req_id: str, resp: dict[str, Any]):
        self._responses.append((req_id, copy.deepcopy(resp)))

    def _fail_all_pending(self, leader_hint):
        # pending client ops
        for req_id, info in list(self.pending.items()):
            # config_set etc all fail unless already completed
            self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": leader_hint})
        self.pending.clear()
        for req_id in list(self.pending_reads.keys()):
            self._queue(req_id, {"ok": False, "error": "not_leader", "leader_hint": leader_hint})
        self.pending_reads.clear()
        if self.transfer_pending:
            tp = self.transfer_pending
            self.transfer_pending = None
            self._queue(tp["req_id"], {"ok": False, "error": "not_leader", "leader_hint": leader_hint})

    def _become_follower(self, leader_id=None, now_ms=None):
        was_leader = self.role == "leader"
        self.role = "follower"
        self.leader_id = leader_id
        self.in_pre_vote = False
        self.candidate_votes = set()
        self.pre_vote_votes = set()
        if was_leader:
            self._fail_all_pending(leader_id)
        if now_ms is not None:
            self._reset_election_timer(now_ms)

    def _is_member(self) -> bool:
        return self.node_id in set(self._union_members())

    def _is_member_applied(self) -> bool:
        cfg = self.applied_config
        if cfg.get("kind") == "joint":
            return self.node_id in set(cfg.get("old", [])) | set(cfg.get("new", []))
        return self.node_id in set(cfg.get("members", []))

    # ---------- apply ----------
    def _apply_entry(self, entry: dict[str, Any]):
        """Deterministic apply. Returns response dict or None for internal/noop/config."""
        t = entry.get("type")
        req_id = entry.get("req_id")
        # dedup for client ops (except config)
        if req_id and t not in ("config_joint", "config_final", "config_add", "config_remove", "noop", "lease_expire"):
            if req_id in self.dedup:
                return copy.deepcopy(self.dedup[req_id])
        if t == "noop":
            return None
        if t == "put":
            key = entry.get("key"); value = entry.get("value"); lease_id = entry.get("lease_id")
            if lease_id is not None and lease_id not in self.leases:
                resp = {"ok": False, "error": "lease_not_found"}
                if req_id: self.dedup[req_id] = copy.deepcopy(resp)
                return resp
            self.revision += 1
            prev = self.kv.get(key)
            ver = (prev["version"] + 1) if prev else 1
            if prev and prev.get("lease_id") and prev["lease_id"] in self.leases:
                self.leases[prev["lease_id"]]["keys"].discard(key)
            self.kv[key] = {"value": copy.deepcopy(value), "mod_revision": self.revision, "version": ver, "lease_id": lease_id}
            if lease_id is not None:
                self.leases[lease_id]["keys"].add(key)
            resp = {"ok": True, "value": copy.deepcopy(value), "revision": self.revision, "mod_revision": self.revision, "version": ver}
            if req_id: self.dedup[req_id] = copy.deepcopy(resp)
            return resp
        if t == "delete":
            key = entry.get("key")
            existed = key in self.kv
            if existed:
                prev = self.kv.pop(key)
                self.revision += 1
                if prev.get("lease_id") and prev["lease_id"] in self.leases:
                    self.leases[prev["lease_id"]]["keys"].discard(key)
            resp = {"ok": True, "existed": existed}
            if req_id: self.dedup[req_id] = copy.deepcopy(resp)
            return resp
        if t == "cas":
            key = entry.get("key"); expected = entry.get("expected"); new = entry.get("new")
            prev_entry = self.kv.get(key)
            prev_val = prev_entry["value"] if prev_entry else None
            if _strict_eq(prev_val, expected):
                self.revision += 1
                ver = (prev_entry["version"] + 1) if prev_entry else 1
                lease_id = prev_entry.get("lease_id") if prev_entry else None
                self.kv[key] = {"value": copy.deepcopy(new), "mod_revision": self.revision, "version": ver, "lease_id": lease_id}
                resp = {"ok": True, "swapped": True, "previous": copy.deepcopy(prev_val), "revision": self.revision, "mod_revision": self.revision, "version": ver}
            else:
                resp = {"ok": True, "swapped": False, "previous": copy.deepcopy(prev_val)}
            if req_id: self.dedup[req_id] = copy.deepcopy(resp)
            return resp
        if t == "txn":
            compares = entry.get("compare", [])
            succeeded = True
            for cmp_ in compares:
                key = cmp_.get("key"); target = cmp_.get("target"); op = cmp_.get("op"); val = cmp_.get("value")
                ent = self.kv.get(key)
                if target == "exists":
                    actual = ent is not None
                elif target == "version":
                    actual = ent["version"] if ent else 0
                elif target == "mod_revision":
                    actual = ent["mod_revision"] if ent else 0
                elif target == "value":
                    actual = ent["value"] if ent else None
                else:
                    actual = None
                ok = False
                if op == "=":
                    ok = _strict_eq(actual, val)
                elif op == "!=":
                    ok = not _strict_eq(actual, val)
                elif op in ("<", "<=", ">", ">="):
                    if actual is None or val is None or _is_bool(actual) or _is_bool(val):
                        ok = False
                    else:
                        try:
                            if op == "<": ok = actual < val
                            elif op == "<=": ok = actual <= val
                            elif op == ">": ok = actual > val
                            else: ok = actual >= val
                        except Exception:
                            ok = False
                else:
                    ok = False
                if not ok:
                    succeeded = False
                    break
            branch = entry.get("success", []) if succeeded else entry.get("failure", [])
            # validate leases for puts in branch (pre-check)
            for sub in branch:
                if sub.get("type") == "put":
                    lid = sub.get("lease_id")
                    if lid is not None and lid not in self.leases:
                        resp = {"ok": False, "error": "lease_not_found"}
                        if req_id: self.dedup[req_id] = copy.deepcopy(resp)
                        return resp
            responses = []
            mutated_once = False
            for sub in branch:
                st = sub.get("type")
                if st == "put":
                    key = sub.get("key"); value = sub.get("value"); lease_id = sub.get("lease_id")
                    if not mutated_once:
                        self.revision += 1; mutated_once = True
                    prev = self.kv.get(key)
                    ver = (prev["version"] + 1) if prev else 1
                    if prev and prev.get("lease_id") and prev["lease_id"] in self.leases:
                        self.leases[prev["lease_id"]]["keys"].discard(key)
                    self.kv[key] = {"value": copy.deepcopy(value), "mod_revision": self.revision, "version": ver, "lease_id": lease_id}
                    if lease_id is not None:
                        self.leases[lease_id]["keys"].add(key)
                    responses.append({"ok": True, "value": copy.deepcopy(value), "revision": self.revision, "mod_revision": self.revision, "version": ver})
                elif st == "delete":
                    key = sub.get("key"); existed = key in self.kv
                    if existed:
                        if not mutated_once:
                            self.revision += 1; mutated_once = True
                        prev = self.kv.pop(key)
                        if prev.get("lease_id") and prev["lease_id"] in self.leases:
                            self.leases[prev["lease_id"]]["keys"].discard(key)
                    responses.append({"ok": True, "existed": existed})
                elif st == "get":
                    key = sub.get("key"); ent = self.kv.get(key)
                    if ent:
                        responses.append({"ok": True, "found": True, "value": copy.deepcopy(ent["value"]), "revision": self.revision, "mod_revision": ent["mod_revision"], "version": ent["version"]})
                    else:
                        responses.append({"ok": True, "found": False, "value": None})
                else:
                    responses.append({"ok": False, "error": "unknown_sub_op"})
            resp = {"ok": True, "succeeded": succeeded, "responses": responses}
            if req_id: self.dedup[req_id] = copy.deepcopy(resp)
            return resp
        if t == "lease_grant":
            lid = entry.get("lease_id"); ttl = entry.get("ttl_ms")
            if lid in self.leases:
                resp = {"ok": False, "error": "lease_exists"}
                if req_id: self.dedup[req_id] = copy.deepcopy(resp)
                return resp
            self.leases[lid] = {"ttl_ms": int(ttl), "keys": set()}
            resp = {"ok": True, "lease_id": lid, "ttl_ms": int(ttl)}
            if req_id: self.dedup[req_id] = copy.deepcopy(resp)
            return resp
        if t == "lease_keepalive":
            lid = entry.get("lease_id")
            if lid not in self.leases:
                resp = {"ok": False, "error": "lease_not_found"}
                if req_id: self.dedup[req_id] = copy.deepcopy(resp)
                return resp
            resp = {"ok": True, "lease_id": lid, "ttl_ms": self.leases[lid]["ttl_ms"]}
            if req_id: self.dedup[req_id] = copy.deepcopy(resp)
            return resp
        if t == "lease_revoke":
            lid = entry.get("lease_id")
            if lid not in self.leases:
                resp = {"ok": True, "revoked": False, "deleted_keys": []}
                if req_id: self.dedup[req_id] = copy.deepcopy(resp)
                return resp
            deleted = sorted(self.leases[lid]["keys"])
            # delete keys
            for k in deleted:
                self.kv.pop(k, None)
            del self.leases[lid]
            if deleted:
                self.revision += 1
            resp = {"ok": True, "revoked": True, "deleted_keys": deleted}
            if req_id: self.dedup[req_id] = copy.deepcopy(resp)
            return resp
        if t == "lease_expire":
            lid = entry.get("lease_id")
            if lid not in self.leases:
                return None
            deleted = sorted(self.leases[lid]["keys"])
            for k in deleted:
                self.kv.pop(k, None)
            del self.leases[lid]
            if deleted:
                self.revision += 1
            return None
        if t == "config_joint":
            self.applied_config = {"kind": "joint", "old": sorted(set(entry.get("old_members", []))), "new": sorted(set(entry.get("new_members", [])))}
            return None
        if t in ("config_final", "config_add", "config_remove"):
            self.applied_config = {"kind": "single", "members": sorted(set(entry.get("members", [])))}
            return None
        return None

    def _apply_up_to(self, new_commit: int):
        # apply entries up to new_commit, handling pending completions
        while self.last_applied < new_commit:
            nxt = self.last_applied + 1
            e = self._entry_at(nxt)
            if e is None:
                break
            resp = self._apply_entry(e)
            self.last_applied += 1
            # leader lease deadline arming on apply
            if self.role == "leader" and self.last_now_ms is not None:
                if e.get("type") == "lease_grant" and e.get("lease_id") in self.leases:
                    self._expired_marked.discard(e["lease_id"])
                    self.lease_deadlines[e["lease_id"]] = self.last_now_ms + int(self.leases[e["lease_id"]]["ttl_ms"])
                elif e.get("type") == "lease_keepalive" and e.get("lease_id") in self.leases:
                    self.lease_deadlines[e["lease_id"]] = self.last_now_ms + int(self.leases[e["lease_id"]]["ttl_ms"])
                elif e.get("type") in ("lease_revoke", "lease_expire") and e.get("lease_id"):
                    self.lease_deadlines.pop(e["lease_id"], None)
            # pending completion by entry index
            # find pending with entry_index == nxt
            for req_id, info in list(self.pending.items()):
                if info.get("op_type") == "config_set" and e.get("type") == "config_final":
                    self._queue(req_id, {"ok": True, "members": sorted(set(e.get("members", [])))})
                    del self.pending[req_id]
                    continue
                if info.get("entry_index") == nxt:
                    if info.get("op_type") == "config_set":
                        if e.get("type") == "config_joint":
                            info["stage"] = "await_final"
                            continue
                        else:
                            continue
                    elif info.get("op_type") in ("config_add", "config_remove"):
                        # complete on final/add/remove entry
                        if e.get("type") in ("config_final", "config_add", "config_remove"):
                            self._queue(req_id, {"ok": True, "members": sorted(set(e.get("members", [])))})
                            del self.pending[req_id]
                        else:
                            continue
                    else:
                        if resp is not None:
                            self._queue(req_id, resp)
                        else:
                            # internal-like but should have resp; queue ok?
                            self._queue(req_id, {"ok": True})
                        del self.pending[req_id]
        # compaction
        if self.snapshot_threshold > 0 and self.last_applied - self.snapshot_index >= self.snapshot_threshold:
            self._make_snapshot()
        # leader self-exclusion check (applied single config excludes self)
        if self.role == "leader" and self.applied_config.get("kind") == "single" and self.node_id not in set(self.applied_config.get("members", [])):
            # step down after completions above
            self._become_follower(leader_id=None, now_ms=self.last_now_ms)
        # pending reads awaiting apply
        self._check_pending_reads_apply()

    def _make_snapshot(self):
        snap_index = self.last_applied
        ent = self._entry_at(snap_index) if snap_index > 0 else {"term": 0}
        snap_term = int(ent.get("term", 0)) if ent else 0
        self.snapshot_kv = copy.deepcopy(self.kv)
        self.snapshot_revision = self.revision
        self.snapshot_leases = {}
        for lid, v in self.leases.items():
            self.snapshot_leases[lid] = {"ttl_ms": int(v["ttl_ms"]), "keys": sorted(v["keys"])}
        self.snapshot_dedup = copy.deepcopy(self.dedup)
        self.snapshot_config = copy.deepcopy(self.applied_config)
        self.snapshot_index = snap_index
        self.snapshot_term = snap_term
        # trim log
        self.log = [e for e in self.log if int(e.get("index", 0)) > snap_index]
        self._persist()

    def _snapshot_state_payload(self):
        return {
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "kv": copy.deepcopy(self.snapshot_kv),
            "revision": self.snapshot_revision,
            "leases": copy.deepcopy(self.snapshot_leases),
            "dedup": copy.deepcopy(self.snapshot_dedup),
            "config": copy.deepcopy(self.snapshot_config),
        }

    # ---------- replication helpers ----------
    def _build_ae_for(self, peer: str, hb_id=None):
        if hb_id is None:
            self._hb_seq += 1; hb_id = self._hb_seq
        if peer not in self.next_index:
            self.next_index[peer] = self.snapshot_index + 1
            self.match_index.setdefault(peer, 0)
        nxt = self.next_index[peer]
        if nxt <= self.snapshot_index:
            return Message(src=self.node_id, dst=peer, kind="InstallSnapshot", payload={
                "term": self.current_term, "leader_id": self.node_id, "hb_id": hb_id,
                **self._snapshot_state_payload(),
            })
        prev_idx = nxt - 1
        prev_ent = self._entry_at(prev_idx)
        prev_term = int(prev_ent.get("term", 0)) if prev_ent else 0
        entries = [copy.deepcopy(e) for e in self.log if int(e.get("index", 0)) >= nxt]
        return Message(src=self.node_id, dst=peer, kind="AppendEntries", payload={
            "term": self.current_term, "leader_id": self.node_id,
            "prev_log_index": prev_idx, "prev_log_term": prev_term,
            "entries": entries, "leader_commit": self.commit_index, "hb_id": hb_id,
        })

    def _ae_to_all(self, peers=None):
        if peers is None:
            peers = [p for p in self._union_members() if p != self.node_id]
        msgs = []
        for p in peers:
            msgs.append(self._build_ae_for(p))
        return msgs

    def _ae_to_peers(self, peers):
        return [self._build_ae_for(p) for p in sorted(set(peers)) if p != self.node_id]

    def _append_entry(self, fields: dict[str, Any]):
        entry = {"index": self._last_log_index() + 1, "term": self.current_term}
        entry.update(copy.deepcopy(fields))
        self.log.append(entry)
        self._persist()
        return entry

    def _advance_commit(self):
        # Figure 8: only current term entries
        last = self._last_log_index()
        for N in range(last, self.commit_index, -1):
            e = self._entry_at(N)
            if not e or int(e.get("term", 0)) != self.current_term:
                continue
            # quorum replicated?
            acks = set()
            if self._last_log_index() >= N:
                acks.add(self.node_id)
            for peer, mi in self.match_index.items():
                if mi >= N:
                    acks.add(peer)
            if self._quorum_satisfied(acks):
                self.commit_index = N
                self.committed_in_term = True
                self._apply_up_to(N)
                return True
        return False

    def _check_joint_completion(self):
        """If joint committed, append final. Returns AE messages or []."""
        if self.role != "leader":
            return []
        cfg = self._latest_config()
        if cfg.get("kind") != "joint":
            return []
        # find joint entry index
        joint_idx = None
        for e in reversed(self.log):
            if e.get("type") == "config_joint":
                joint_idx = int(e.get("index", 0)); break
        if joint_idx is None:
            # joint entry may have been compacted into the snapshot
            if self.commit_index >= self.snapshot_index:
                joint_idx = self.snapshot_index
            else:
                return []
        if self.commit_index >= joint_idx:
            new_members = sorted(set(cfg.get("new", [])))
            entry = self._append_entry({"type": "config_final", "members": new_members})
            # ensure next_index for new peers
            for p in new_members:
                if p not in self.next_index:
                    self.next_index[p] = self.snapshot_index + 1
                    self.match_index.setdefault(p, 0)
            return self._ae_to_peers(list(cfg.get("old", [])) + list(cfg.get("new", [])))
        return []

    def _check_pending_reads_apply(self):
        if self.role != "leader":
            return
        for req_id, pr in list(self.pending_reads.items()):
            if pr.get("state") in ("awaiting_quorum", "awaiting_apply"):
                if pr.get("quorum_ok") and self.last_applied >= pr["read_index"]:
                    ent = self.kv.get(pr["key"])
                    if ent:
                        resp = {"ok": True, "found": True, "value": copy.deepcopy(ent["value"]), "revision": self.revision, "mod_revision": ent["mod_revision"], "version": ent["version"]}
                    else:
                        resp = {"ok": True, "found": False, "value": None}
                    self._queue(req_id, resp)
                    del self.pending_reads[req_id]

    def _start_read_round(self, req_id, pr, now_ms):
        peers = [p for p in self._union_members() if p != self.node_id]
        # if no peers, quorum is self
        if not peers:
            pr["state"] = "awaiting_apply"; pr["quorum_ok"] = True; pr["acks"] = {self.node_id}
            self._check_pending_reads_apply()
            return []
        self._hb_seq += 1; hb = self._hb_seq
        pr["state"] = "awaiting_quorum"; pr["hb_id"] = hb; pr["acks"] = {self.node_id}; pr["quorum_ok"] = False
        msgs = []
        for p in peers:
            # build AE with this hb_id (all same hb for this round)
            msgs.append(self._build_ae_for(p, hb_id=hb))
        return msgs

    def _start_waiting_reads(self):
        msgs = []
        if self.role != "leader" or not self.committed_in_term:
            return msgs
        for req_id, pr in list(self.pending_reads.items()):
            if pr.get("state") == "waiting_commit":
                msgs.extend(self._start_read_round(req_id, pr, self.last_now_ms or 0))
        return msgs

    # ---------- elections ----------
    def _start_pre_vote(self, now_ms):
        if not self._is_member():
            self._reset_election_timer(now_ms); return []
        self.in_pre_vote = True
        self.role = "candidate"
        self.pre_vote_votes = {self.node_id}
        self._pre_vote_next_term = self.current_term + 1
        self._reset_election_timer(now_ms)
        if self._quorum_satisfied(self.pre_vote_votes):
            return self._start_real_election(now_ms)
        msgs = []
        for p in self._union_members():
            if p == self.node_id: continue
            msgs.append(Message(src=self.node_id, dst=p, kind="PreVote", payload={
                "term": self._pre_vote_next_term, "last_log_index": self._last_log_index(), "last_log_term": self._last_log_term(),
            }))
        return msgs

    def _start_real_election(self, now_ms):
        self.current_term += 1
        self.voted_for = self.node_id
        self.in_pre_vote = False
        self.role = "candidate"
        self.candidate_votes = {self.node_id}
        self._reset_election_timer(now_ms)
        self._persist()
        if self._quorum_satisfied(self.candidate_votes):
            return self._become_leader(now_ms)
        msgs = []
        for p in self._union_members():
            if p == self.node_id: continue
            msgs.append(Message(src=self.node_id, dst=p, kind="RequestVote", payload={
                "term": self.current_term, "last_log_index": self._last_log_index(), "last_log_term": self._last_log_term(),
            }))
        return msgs

    def _become_leader(self, now_ms):
        self.role = "leader"
        self.leader_id = self.node_id
        self.committed_in_term = False
        self.next_index = {}
        self.match_index = {}
        for p in self._union_members():
            if p == self.node_id: continue
            self.next_index[p] = self.snapshot_index + 1
            self.match_index[p] = 0
        self.last_heartbeat_ms = now_ms
        # append noop
        self._append_entry({"type": "noop"})
        self._advance_commit()  # single-node self-commit
        # arm leases
        if now_ms is not None:
            for lid, v in self.leases.items():
                self.lease_deadlines[lid] = now_ms + int(v["ttl_ms"])
            # also leases in snapshot? leases dict is applied state, ok
        return self._ae_to_all()

    # ---------- main API ----------
    def on_tick(self, now_ms: int) -> list[Message]:
        self._ensure_init(now_ms)
        msgs: list[Message] = []
        if self.role == "leader":
            self._advance_commit()
            # joint completion check
            msgs.extend(self._check_joint_completion())
            # lease expiry
            if self.last_now_ms is not None:
                expired = []
                for lid, deadline in list(self.lease_deadlines.items()):
                    if now_ms >= deadline and lid in self.leases and lid not in self._expired_marked:
                        expired.append(lid)
                for lid in expired:
                    self._expired_marked.add(lid)
                    # only expire if lease still in applied state? check leases
                    if lid in self.leases:
                        self._append_entry({"type": "lease_expire", "lease_id": lid})
                        self.lease_deadlines.pop(lid, None)
                        msgs.extend(self._ae_to_all())
            # transfer
            if self.transfer_pending:
                tp = self.transfer_pending
                if now_ms >= tp["deadline"]:
                    self._queue(tp["req_id"], {"ok": False, "error": "transfer_timeout"})
                    self.transfer_pending = None
                elif not tp.get("timeout_sent"):
                    # check catch-up
                    if self.match_index.get(tp["target"], 0) >= self._last_log_index():
                        tp["timeout_sent"] = True
                        msgs.append(Message(src=self.node_id, dst=tp["target"], kind="TimeoutNow", payload={"term": self.current_term, "leader_id": self.node_id}))
                    else:
                        # send AE to target
                        msgs.append(self._build_ae_for(tp["target"]))
            # heartbeat
            if self.last_heartbeat_ms is None or now_ms - self.last_heartbeat_ms >= 50:
                self.last_heartbeat_ms = now_ms
                msgs.extend(self._ae_to_all())
            # waiting reads after commit
            msgs.extend(self._start_waiting_reads())
            # retry ReadIndex rounds (dropped heartbeats)
            for req_id, pr in list(self.pending_reads.items()):
                if pr.get("state") == "awaiting_quorum" and pr.get("hb_id") is not None:
                    for p in self._union_members():
                        if p != self.node_id and p not in pr.get("acks", set()):
                            msgs.append(self._build_ae_for(p, hb_id=pr["hb_id"]))
            self._check_pending_reads_apply()
            return msgs
        else:
            if now_ms >= self.election_deadline:
                if self.in_pre_vote:
                    # retry pre-vote
                    msgs.extend(self._start_pre_vote(now_ms))
                else:
                    msgs.extend(self._start_pre_vote(now_ms))
            return msgs

    def on_message(self, now_ms: int, msg: Message) -> list[Message]:
        self._ensure_init(now_ms)
        kind = msg.kind; src = msg.src; payload = msg.payload or {}
        # higher term discovery handled per kind
        if kind == "PreVote":
            return self._handle_prevote(now_ms, src, payload)
        if kind == "PreVoteResp":
            return self._handle_prevote_resp(now_ms, src, payload)
        if kind == "RequestVote":
            return self._handle_request_vote(now_ms, src, payload)
        if kind == "RequestVoteResp":
            return self._handle_rv_resp(now_ms, src, payload)
        if kind == "AppendEntries":
            return self._handle_ae(now_ms, src, payload)
        if kind == "AppendEntriesResp":
            return self._handle_ae_resp(now_ms, src, payload)
        if kind == "InstallSnapshot":
            return self._handle_install_snapshot(now_ms, src, payload)
        if kind == "InstallSnapshotResp":
            return self._handle_install_snapshot_resp(now_ms, src, payload)
        if kind == "TimeoutNow":
            return self._handle_timeout_now(now_ms, src, payload)
        if kind == "TimeoutNowResp":
            # leader waiting for handoff; no action except keep waiting
            return []
        return []

    def _handle_prevote(self, now_ms, src, payload):
        next_term = int(payload.get("term", 0))
        # deny if next_term <= current
        if next_term <= self.current_term:
            return [Message(src=self.node_id, dst=src, kind="PreVoteResp", payload={"granted": False, "current_term": self.current_term})]
        if self.role == "leader":
            return [Message(src=self.node_id, dst=src, kind="PreVoteResp", payload={"granted": False, "current_term": self.current_term})]
        if self.last_leader_contact is not None and now_ms - self.last_leader_contact < 150:
            return [Message(src=self.node_id, dst=src, kind="PreVoteResp", payload={"granted": False, "current_term": self.current_term})]
        if src not in set(self._union_members()):
            return [Message(src=self.node_id, dst=src, kind="PreVoteResp", payload={"granted": False, "current_term": self.current_term})]
        # log up-to-date
        cand_idx = int(payload.get("last_log_index", 0)); cand_term = int(payload.get("last_log_term", 0))
        if cand_term < self._last_log_term() or (cand_term == self._last_log_term() and cand_idx < self._last_log_index()):
            return [Message(src=self.node_id, dst=src, kind="PreVoteResp", payload={"granted": False, "current_term": self.current_term})]
        return [Message(src=self.node_id, dst=src, kind="PreVoteResp", payload={"granted": True, "current_term": self.current_term})]

    def _handle_prevote_resp(self, now_ms, src, payload):
        if int(payload.get("current_term", 0)) > self.current_term:
            self.current_term = int(payload["current_term"]); self.voted_for = None
            self.role = "follower"; self.leader_id = None; self.in_pre_vote = False
            self._persist()
            self._reset_election_timer(now_ms)
            return []
        if self.role != "candidate" or not self.in_pre_vote:
            return []
        if payload.get("granted"):
            self.pre_vote_votes.add(src)
            if self._quorum_satisfied(self.pre_vote_votes):
                return self._start_real_election(now_ms)
        return []

    def _handle_request_vote(self, now_ms, src, payload):
        term = int(payload.get("term", 0))
        if term < self.current_term:
            return [Message(src=self.node_id, dst=src, kind="RequestVoteResp", payload={"granted": False, "current_term": self.current_term})]
        was_leader = self.role == "leader"
        transfer_success = False
        if term > self.current_term:
            self.current_term = term; self.voted_for = None
            if was_leader:
                # will fail pendings after, but first evaluate grant below
                self.role = "follower"; self.leader_id = None
            else:
                self.role = "follower"; self.leader_id = None
        # grant checks
        cand_idx = int(payload.get("last_log_index", 0)); cand_term = int(payload.get("last_log_term", 0))
        log_ok = not (cand_term < self._last_log_term() or (cand_term == self._last_log_term() and cand_idx < self._last_log_index()))
        grant = False
        if src in set(self._union_members()) and log_ok and (self.voted_for is None or self.voted_for == src) and self.role != "leader":
            grant = True
        if grant:
            self.voted_for = src
            self.role = "follower"; self.leader_id = None
            self._persist()
            self._reset_election_timer(now_ms)
            if was_leader and self.transfer_pending and self.transfer_pending.get("target") == src:
                # success
                self._queue(self.transfer_pending["req_id"], {"ok": True, "new_leader": src})
                self.transfer_pending = None
                transfer_success = True
            if was_leader:
                # fail other pendings (transfer already cleared if success)
                self._fail_all_pending(None)
            return [Message(src=self.node_id, dst=src, kind="RequestVoteResp", payload={"granted": True, "current_term": self.current_term})]
        else:
            if term > self.current_term or was_leader:
                # persist term change if any and step down failing pendings
                if was_leader or term > self.current_term:
                    # if was_leader and not granted, fail pendings
                    if was_leader:
                        self._fail_all_pending(None)
                    self._persist()
                    self._reset_election_timer(now_ms)
            return [Message(src=self.node_id, dst=src, kind="RequestVoteResp", payload={"granted": False, "current_term": self.current_term})]

    def _handle_rv_resp(self, now_ms, src, payload):
        if int(payload.get("current_term", 0)) > self.current_term:
            self.current_term = int(payload["current_term"]); self.voted_for = None
            was = self.role == "leader"
            self.role = "follower"; self.leader_id = None; self.in_pre_vote = False
            self._persist()
            if was:
                self._fail_all_pending(None)
            self._reset_election_timer(now_ms)
            return []
        if self.role != "candidate" or self.in_pre_vote:
            return []
        if payload.get("granted"):
            self.candidate_votes.add(src)
            if self._quorum_satisfied(self.candidate_votes):
                return self._become_leader(now_ms)
        return []

    def _handle_ae(self, now_ms, src, payload):
        term = int(payload.get("term", 0))
        if term < self.current_term:
            return [Message(src=self.node_id, dst=src, kind="AppendEntriesResp", payload={"success": False, "current_term": self.current_term, "match_index": self._last_log_index()})]
        was_leader = self.role == "leader"
        if term > self.current_term:
            self.current_term = term; self.voted_for = None
            self.role = "follower"; self.leader_id = src
        else:
            # term == current
            if self.role != "follower":
                self.role = "follower"
            self.leader_id = src
        self.last_leader_contact = now_ms
        self._reset_election_timer(now_ms)
        self.in_pre_vote = False
        prev_idx = int(payload.get("prev_log_index", 0)); prev_term = int(payload.get("prev_log_term", 0))
        entries = payload.get("entries", [])
        # validate prev
        ok = True; hint = None
        if prev_idx < self.snapshot_index:
            ok = False; hint = self.snapshot_index + 1
        elif prev_idx == 0:
            if prev_term != 0:
                ok = False; hint = 0
        elif prev_idx == self.snapshot_index:
            if prev_term != self.snapshot_term:
                ok = False; hint = self.snapshot_index
        else:
            e = self._entry_at(prev_idx)
            if e is None:
                ok = False; hint = self._last_log_index() + 1
            elif int(e.get("term", 0)) != prev_term:
                ok = False; hint = prev_idx
        if not ok:
            if was_leader or term > self.current_term:
                self._persist()
                if was_leader:
                    self._fail_all_pending(src)
            # if term changed, persist above; if not, no persist needed
            if was_leader:
                # already persisted in branch? ensure
                pass
            return [Message(src=self.node_id, dst=src, kind="AppendEntriesResp", payload={"success": False, "current_term": self.current_term, "match_index": self._last_log_index(), "hint": hint})]
        # append entries
        changed = False
        for e in entries:
            idx = int(e.get("index", 0))
            if idx <= self.snapshot_index:
                continue
            pos = idx - self.snapshot_index - 1
            if pos < len(self.log):
                if int(self.log[pos].get("term", 0)) == int(e.get("term", 0)):
                    continue
                else:
                    # truncate from pos
                    self.log = self.log[:pos]
                    changed = True
                    # append this and rest below (handled by loop continuing? need append now)
                    self.log.append(copy.deepcopy(e)); changed = True
                    continue
            elif pos == len(self.log):
                self.log.append(copy.deepcopy(e)); changed = True
            else:
                # gap
                ok = False; hint = self._last_log_index() + 1; break
        if not ok:
            if changed:
                self._persist()
            if was_leader:
                self._fail_all_pending(src)
            return [Message(src=self.node_id, dst=src, kind="AppendEntriesResp", payload={"success": False, "current_term": self.current_term, "match_index": self._last_log_index(), "hint": hint})]
        # advance commit
        leader_commit = int(payload.get("leader_commit", 0))
        new_commit = min(leader_commit, self._last_log_index())
        commit_changed = new_commit > self.commit_index
        if commit_changed:
            self.commit_index = new_commit
            self._apply_up_to(self.commit_index)
            # _apply_up_to may have made snapshot persist; if not, persist below
        if changed or commit_changed or term > self.current_term or was_leader:
            self._persist()
            if was_leader:
                self._fail_all_pending(src)
        return [Message(src=self.node_id, dst=src, kind="AppendEntriesResp", payload={"success": True, "current_term": self.current_term, "match_index": self._last_log_index(), "hb_id": payload.get("hb_id")})]

    def _handle_ae_resp(self, now_ms, src, payload):
        if int(payload.get("current_term", 0)) > self.current_term:
            self.current_term = int(payload["current_term"]); self.voted_for = None
            was = self.role == "leader"
            self.role = "follower"; self.leader_id = None; self.in_pre_vote = False
            self._persist()
            if was:
                self._fail_all_pending(None)
            self._reset_election_timer(now_ms)
            return []
        if self.role != "leader":
            return []
        if payload.get("success"):
            mi = int(payload.get("match_index", 0))
            self.match_index[src] = mi
            self.next_index[src] = mi + 1
            # ReadIndex ack handling
            hb = payload.get("hb_id")
            if hb is not None:
                for req_id, pr in list(self.pending_reads.items()):
                    if pr.get("state") == "awaiting_quorum" and pr.get("hb_id") == hb:
                        pr.setdefault("acks", set()).add(src)
                        if self._quorum_satisfied(pr["acks"]):
                            pr["quorum_ok"] = True; pr["state"] = "awaiting_apply"
                self._check_pending_reads_apply()
            if self._advance_commit():
                self._persist()
                msgs = []
                msgs.extend(self._check_joint_completion())
                msgs.extend(self._start_waiting_reads())
                return msgs
            return []
        else:
            # failure: decrement next_index using hint
            hint = payload.get("hint")
            if hint is not None:
                try:
                    h = int(hint)
                    if h < self.next_index.get(src, self._last_log_index()+1) and h > self.snapshot_index:
                        self.next_index[src] = h
                    elif h <= self.snapshot_index:
                        self.next_index[src] = self.snapshot_index  # trigger InstallSnapshot next build (<= snapshot)
                        # Actually build checks <= snapshot, set to snapshot_index
                    else:
                        self.next_index[src] = max(self.snapshot_index+1, self.next_index.get(src, 1) - 1)
                except Exception:
                    self.next_index[src] = max(self.snapshot_index+1, self.next_index.get(src, 1) - 1)
            else:
                self.next_index[src] = max(self.snapshot_index+1, self.next_index.get(src, 1) - 1)
            # retry immediately
            return [self._build_ae_for(src)]

    def _handle_install_snapshot(self, now_ms, src, payload):
        term = int(payload.get("term", 0))
        if term < self.current_term:
            return [Message(src=self.node_id, dst=src, kind="InstallSnapshotResp", payload={"success": False, "current_term": self.current_term})]
        was_leader = self.role == "leader"
        if term > self.current_term:
            self.current_term = term; self.voted_for = None
        self.role = "follower"; self.leader_id = src
        self.last_leader_contact = now_ms; self._reset_election_timer(now_ms); self.in_pre_vote = False
        snap_idx = int(payload.get("snapshot_index", 0))
        if snap_idx <= self.snapshot_index:
            self._persist()
            if was_leader: self._fail_all_pending(src)
            return [Message(src=self.node_id, dst=src, kind="InstallSnapshotResp", payload={"success": True, "current_term": self.current_term})]
        if snap_idx <= self.last_applied:
            self._persist()
            if was_leader: self._fail_all_pending(src)
            return [Message(src=self.node_id, dst=src, kind="InstallSnapshotResp", payload={"success": True, "current_term": self.current_term})]
        # install
        self.snapshot_index = snap_idx
        self.snapshot_term = int(payload.get("snapshot_term", 0))
        self.snapshot_kv = copy.deepcopy(payload.get("kv", {}))
        self.snapshot_revision = int(payload.get("revision", 0))
        self.snapshot_leases = copy.deepcopy(payload.get("leases", {}))
        self.snapshot_dedup = copy.deepcopy(payload.get("dedup", {}))
        self.snapshot_config = copy.deepcopy(payload.get("config", {"kind": "single", "members": []}))
        self.kv = copy.deepcopy(self.snapshot_kv)
        self.revision = self.snapshot_revision
        self.dedup = copy.deepcopy(self.snapshot_dedup)
        self.leases = {}
        for lid, v in self.snapshot_leases.items():
            self.leases[lid] = {"ttl_ms": int(v.get("ttl_ms", 0)), "keys": set(v.get("keys", []))}
        self.applied_config = copy.deepcopy(self.snapshot_config)
        self.log = []
        self.commit_index = snap_idx
        self.last_applied = snap_idx
        self._persist()
        if was_leader:
            self._fail_all_pending(src)
        return [Message(src=self.node_id, dst=src, kind="InstallSnapshotResp", payload={"success": True, "current_term": self.current_term})]

    def _handle_install_snapshot_resp(self, now_ms, src, payload):
        if int(payload.get("current_term", 0)) > self.current_term:
            self.current_term = int(payload["current_term"]); self.voted_for = None
            was = self.role == "leader"
            self.role = "follower"; self.leader_id = None
            self._persist()
            if was: self._fail_all_pending(None)
            self._reset_election_timer(now_ms)
            return []
        if self.role != "leader":
            return []
        if payload.get("success"):
            # match at least snapshot_index
            self.match_index[src] = max(self.match_index.get(src, 0), self.snapshot_index)
            self.next_index[src] = self.snapshot_index + 1
            return []
        else:
            return []

    def _handle_timeout_now(self, now_ms, src, payload):
        if self.role == "leader":
            return [Message(src=self.node_id, dst=src, kind="TimeoutNowResp", payload={"success": False, "current_term": self.current_term})]
        if self.node_id not in set(self._union_members()):
            return [Message(src=self.node_id, dst=src, kind="TimeoutNowResp", payload={"success": False, "current_term": self.current_term})]
        # force election
        self.current_term += 1
        self.voted_for = self.node_id
        self.in_pre_vote = False
        self.role = "candidate"
        self.candidate_votes = {self.node_id}
        self._reset_election_timer(now_ms)
        self._persist()
        resp = Message(src=self.node_id, dst=src, kind="TimeoutNowResp", payload={"success": True, "current_term": self.current_term})
        msgs = [resp]
        for p in self._union_members():
            if p == self.node_id: continue
            msgs.append(Message(src=self.node_id, dst=p, kind="RequestVote", payload={"term": self.current_term, "last_log_index": self._last_log_index(), "last_log_term": self._last_log_term()}))
        return msgs

    def client_request(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        self._ensure_init(now_ms)
        if self.role != "leader":
            return ({"ok": False, "error": "not_leader", "leader_hint": self.leader_id}, [])
        # dedup immediate
        if req_id in self.dedup:
            return (copy.deepcopy(self.dedup[req_id]), [])
        if req_id in self.pending or req_id in self.pending_reads:
            return (None, [])
        op_type = op.get("type")
        mutating = op_type in ("put", "delete", "cas", "txn", "lease_grant", "lease_keepalive", "lease_revoke", "config_add", "config_remove", "config_set")
        if self.transfer_pending and mutating:
            return ({"ok": False, "error": "transfer_in_progress"}, [])
        if op_type == "get":
            pr = {"key": op.get("key"), "read_index": self.commit_index, "state": "waiting_commit" if not self.committed_in_term else "init"}
            self.pending_reads[req_id] = pr
            if not self.committed_in_term:
                return (None, [])
            msgs = self._start_read_round(req_id, pr, now_ms)
            # if no peers and applied, _start_read_round may have queued
            return (None, msgs)
        if op_type == "transfer_leader":
            target = op.get("target")
            if target == self.node_id or target not in set(self._union_members()):
                return ({"ok": False, "error": "invalid_target"}, [])
            if self.transfer_pending:
                return ({"ok": False, "error": "transfer_in_progress"}, [])
            self.transfer_pending = {"req_id": req_id, "target": target, "deadline": now_ms + 700, "timeout_sent": False}
            # ensure next_index for target
            if target not in self.next_index:
                self.next_index[target] = self.snapshot_index + 1; self.match_index.setdefault(target, 0)
            msgs = [self._build_ae_for(target)]
            # if already caught up, send TimeoutNow immediately in next tick; also try now
            if self.match_index.get(target, 0) >= self._last_log_index():
                self.transfer_pending["timeout_sent"] = True
                msgs.append(Message(src=self.node_id, dst=target, kind="TimeoutNow", payload={"term": self.current_term, "leader_id": self.node_id}))
            return (None, msgs)
        if op_type == "lease_grant":
            ttl = op.get("ttl_ms")
            if type(ttl) is not int or ttl <= 0:
                return ({"ok": False, "error": "invalid_ttl"}, [])
            # optimistic deadline
            self._expired_marked.discard(op.get("lease_id"))
            self.lease_deadlines[op.get("lease_id")] = now_ms + ttl
            entry = self._append_entry({"type": "lease_grant", "req_id": req_id, "lease_id": op.get("lease_id"), "ttl_ms": ttl})
            self.pending[req_id] = {"entry_index": entry["index"], "op_type": "lease_grant"}
            return (None, self._ae_to_all())
        if op_type == "lease_keepalive":
            lid = op.get("lease_id")
            if lid in self.leases:
                self.lease_deadlines[lid] = now_ms + int(self.leases[lid]["ttl_ms"])
            entry = self._append_entry({"type": "lease_keepalive", "req_id": req_id, "lease_id": lid})
            self.pending[req_id] = {"entry_index": entry["index"], "op_type": "lease_keepalive"}
            return (None, self._ae_to_all())
        if op_type == "lease_revoke":
            entry = self._append_entry({"type": "lease_revoke", "req_id": req_id, "lease_id": op.get("lease_id")})
            self.pending[req_id] = {"entry_index": entry["index"], "op_type": "lease_revoke"}
            return (None, self._ae_to_all())
        if op_type == "config_set":
            members = op.get("members", [])
            if not members:
                return ({"ok": False, "error": "cannot_remove_last"}, [])
            if self._is_joint() or not self.committed_in_term:
                return ({"ok": False, "error": "config_in_progress"}, [])
            # uncommitted config entry?
            for e in self.log:
                if int(e.get("index", 0)) > self.commit_index and e.get("type") in ("config_joint", "config_final", "config_add", "config_remove"):
                    return ({"ok": False, "error": "config_in_progress"}, [])
            if any(info.get("op_type") in ("config_set", "config_add", "config_remove") for info in self.pending.values()):
                return ({"ok": False, "error": "config_in_progress"}, [])
            cfg = self._latest_config()
            old_members = sorted(set(cfg.get("members", []))) if cfg.get("kind") == "single" else sorted(set(cfg.get("old", [])) | set(cfg.get("new", [])))
            new_members = sorted(set(members))
            entry = self._append_entry({"type": "config_joint", "req_id": req_id, "old_members": old_members, "new_members": new_members})
            self.pending[req_id] = {"entry_index": entry["index"], "op_type": "config_set", "stage": "joint"}
            for p in new_members:
                if p not in self.next_index:
                    self.next_index[p] = self.snapshot_index + 1; self.match_index.setdefault(p, 0)
            return (None, self._ae_to_peers(old_members + new_members))
        if op_type == "config_add":
            target = op.get("node_id")
            if not self.committed_in_term or self._is_joint():
                return ({"ok": False, "error": "config_in_progress"}, [])
            for e in self.log:
                if int(e.get("index", 0)) > self.commit_index and e.get("type") in ("config_joint", "config_final", "config_add", "config_remove"):
                    return ({"ok": False, "error": "config_in_progress"}, [])
            cfg = self._latest_config()
            if cfg.get("kind") != "single":
                return ({"ok": False, "error": "config_in_progress"}, [])
            cur = sorted(set(cfg.get("members", [])))
            if target in cur:
                return ({"ok": True, "members": cur}, [])
            new_members = sorted(set(cur) | {target})
            entry = self._append_entry({"type": "config_add", "req_id": req_id, "members": new_members})
            self.pending[req_id] = {"entry_index": entry["index"], "op_type": "config_add"}
            if target not in self.next_index:
                self.next_index[target] = self.snapshot_index + 1; self.match_index.setdefault(target, 0)
            return (None, self._ae_to_peers(cur + new_members))
        if op_type == "config_remove":
            target = op.get("node_id")
            cfg = self._latest_config()
            cur = sorted(set(cfg.get("members", []))) if cfg.get("kind") == "single" else sorted(set(cfg.get("old", [])) | set(cfg.get("new", [])))
            if len(cur) <= 1:
                return ({"ok": False, "error": "cannot_remove_last"}, [])
            if target not in cur:
                return ({"ok": True, "members": cur}, [])
            if not self.committed_in_term or self._is_joint():
                return ({"ok": False, "error": "config_in_progress"}, [])
            for e in self.log:
                if int(e.get("index", 0)) > self.commit_index and e.get("type") in ("config_joint", "config_final", "config_add", "config_remove"):
                    return ({"ok": False, "error": "config_in_progress"}, [])
            new_members = sorted(set(cur) - {target})
            if not new_members:
                return ({"ok": False, "error": "cannot_remove_last"}, [])
            entry = self._append_entry({"type": "config_remove", "req_id": req_id, "members": new_members})
            self.pending[req_id] = {"entry_index": entry["index"], "op_type": "config_remove"}
            return (None, self._ae_to_peers(cur + new_members))
        # generic mutating ops
        if op_type in ("put", "delete", "cas", "txn"):
            entry_fields = {"type": op_type, "req_id": req_id}
            # copy op fields excluding type
            for k, v in op.items():
                if k != "type":
                    entry_fields[k] = copy.deepcopy(v)
            if op_type == "put" and "lease_id" not in entry_fields:
                entry_fields["lease_id"] = None
            entry = self._append_entry(entry_fields)
            self.pending[req_id] = {"entry_index": entry["index"], "op_type": op_type}
            return (None, self._ae_to_all())
        return ({"ok": False, "error": "unknown_op"}, [])

    def poll_responses(self) -> list[tuple[str, dict[str, Any]]]:
        out = self._responses
        self._responses = []
        return out

    def debug_state(self) -> dict[str, Any]:
        cfg = self._latest_config()
        if cfg.get("kind") == "joint":
            members = sorted(set(cfg.get("old", [])) | set(cfg.get("new", [])))
            in_joint = True
        else:
            members = sorted(set(cfg.get("members", [])))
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
        }
