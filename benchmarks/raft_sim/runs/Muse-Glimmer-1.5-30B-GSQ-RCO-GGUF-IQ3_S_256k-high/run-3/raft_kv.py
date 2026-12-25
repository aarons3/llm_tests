from __future__ import annotations
import copy
import random
from typing import Any

try:
    from sim import Message, DiskStorage
except Exception:
    # Fallback definitions if imported standalone
    from dataclasses import dataclass
    @dataclass(frozen=True)
    class Message:
        src: str
        dst: str
        kind: str
        payload: dict[str, Any]
    class DiskStorage:
        def __init__(self):
            self._blob=None; self.write_count=0
        def write(self, state): self._blob=state; self.write_count+=1
        def read(self): return self._blob
        def has_data(self): return self._blob is not None


HEARTBEAT_MS = 50
MIN_ELECTION_MS = 150
TRANSFER_TIMEOUT_MS = 700


def _strict_equal(a, b) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if type(a) is not type(b):
        # allow int/float numeric comparison
        if isinstance(a, (int, float)) and isinstance(b, (int, float)):
            return a == b
        return False
    return a == b


def _cfg_single(members):
    return {"kind": "single", "members": sorted(set(members))}


def _cfg_joint(old, new):
    return {"kind": "joint", "old": sorted(set(old)), "new": sorted(set(new))}


def _cfg_members_union(cfg):
    if cfg.get("kind") == "joint":
        return sorted(set(cfg["old"]) | set(cfg["new"]))
    return sorted(cfg.get("members", []))


def _majority(n, count):
    return count > n // 2


class RaftKVNode:
    def __init__(self, node_id: str, cluster_members: list[str], storage: DiskStorage, rng: random.Random, snapshot_threshold: int = 50) -> None:
        self.node_id = node_id
        self.storage = storage
        self.rng = rng
        self.snapshot_threshold = snapshot_threshold
        self.initial_members = sorted(set(cluster_members))
        # defaults
        self.role = "follower"
        self.current_term = 0
        self.voted_for: str | None = None
        self.leader_id: str | None = None
        self.log: list[dict[str, Any]] = []  # entries after snapshot_index
        self.commit_index = 0
        self.last_applied = 0
        self.snapshot_index = 0
        self.snapshot_term = 0
        self.kv: dict[str, dict[str, Any]] = {}
        self.revision = 0
        self.leases: dict[str, dict[str, Any]] = {}  # lease_id -> {ttl_ms, keys:set}
        self.dedup: dict[str, Any] = {}
        self.applied_config = _cfg_single(self.initial_members)
        self.snapshot_state = {
            "kv": {}, "revision": 0, "leases": {}, "dedup": {}, "config": _cfg_single(self.initial_members)
        }
        # volatile
        self.initialized = False
        self.last_now = 0
        self.election_deadline = 0
        self.last_heartbeat = 0
        self.last_leader_contact: int | None = None
        self.pre_voting = False
        self.pre_vote_next_term = 0
        self.pre_vote_grants: set[str] = set()
        self.pre_vote_deadline = 0
        self.votes: set[str] = set()
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.committed_in_current_term = False
        self.pending: dict[str, dict[str, Any]] = {}  # req_id -> info
        self.pending_reads: dict[str, dict[str, Any]] = {}
        self._response_queue: list[tuple[str, dict[str, Any]]] = []
        self.lease_deadlines: dict[str, int] = {}
        self.expiring: set[str] = set()
        self.transfer_active = False
        self.transfer_target: str | None = None
        self.transfer_req_id: str | None = None
        self.transfer_deadline = 0
        self.transfer_timeoutnow_sent = False
        self._step_down_after_apply = False

        if storage is not None and storage.has_data():
            try:
                data = storage.read()
                if data:
                    self._restore(data)
            except Exception:
                pass

    # ---------- persistence ----------
    def _serialize_leases(self):
        return {lid: {"ttl_ms": v["ttl_ms"], "keys": sorted(v["keys"])} for lid, v in self.leases.items()}

    def _restore(self, data):
        self.current_term = int(data.get("current_term", 0))
        self.voted_for = data.get("voted_for")
        self.log = copy.deepcopy(data.get("log", []))
        self.commit_index = int(data.get("commit_index", 0))
        self.last_applied = int(data.get("last_applied", 0))
        self.snapshot_index = int(data.get("snapshot_index", 0))
        self.snapshot_term = int(data.get("snapshot_term", 0))
        self.kv = copy.deepcopy(data.get("kv", {}))
        self.revision = int(data.get("revision", 0))
        raw_leases = data.get("leases", {})
        self.leases = {}
        for lid, v in raw_leases.items():
            self.leases[lid] = {"ttl_ms": int(v.get("ttl_ms", 0)), "keys": set(v.get("keys", []))}
        self.dedup = copy.deepcopy(data.get("dedup", {}))
        if "applied_config" in data:
            self.applied_config = copy.deepcopy(data["applied_config"])
        elif "members" in data:
            self.applied_config = _cfg_single(data["members"])
        ss = data.get("snapshot_state")
        if ss:
            # leases in snapshot_state stored serialized
            leases_ss = {}
            for lid, v in ss.get("leases", {}).items():
                leases_ss[lid] = {"ttl_ms": int(v.get("ttl_ms", 0)), "keys": set(v.get("keys", []))}
            self.snapshot_state = {
                "kv": copy.deepcopy(ss.get("kv", {})),
                "revision": int(ss.get("revision", 0)),
                "leases": leases_ss,
                "dedup": copy.deepcopy(ss.get("dedup", {})),
                "config": copy.deepcopy(ss.get("config", _cfg_single(self.initial_members))),
            }
        self.role = "follower"
        self.leader_id = None
        self.pending.clear()
        self.pending_reads.clear()
        self._response_queue.clear()

    def _persist(self):
        if self.storage is None:
            return
        # snapshot_state leases serialize
        ss_leases = {lid: {"ttl_ms": v["ttl_ms"], "keys": sorted(v["keys"])} for lid, v in self.snapshot_state.get("leases", {}).items()}
        state = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": copy.deepcopy(self.log),
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "kv": copy.deepcopy(self.kv),
            "revision": self.revision,
            "leases": self._serialize_leases(),
            "dedup": copy.deepcopy(self.dedup),
            "applied_config": copy.deepcopy(self.applied_config),
            "snapshot_state": {
                "kv": copy.deepcopy(self.snapshot_state.get("kv", {})),
                "revision": self.snapshot_state.get("revision", 0),
                "leases": ss_leases,
                "dedup": copy.deepcopy(self.snapshot_state.get("dedup", {})),
                "config": copy.deepcopy(self.snapshot_state.get("config", _cfg_single(self.initial_members))),
            },
        }
        self.storage.write(state)

    # ---------- helpers ----------
    def _ensure_init(self, now_ms: int):
        if not self.initialized:
            self.initialized = True
            self.last_now = now_ms
            self.election_deadline = now_ms + self.rng.randint(150, 300)
            self.last_heartbeat = now_ms
            self.last_leader_contact = None
        else:
            self.last_now = now_ms

    def _rand_election_timeout(self):
        return self.rng.randint(150, 300)

    def _last_log_index(self):
        return self.log[-1]["index"] if self.log else self.snapshot_index

    def _last_log_term(self):
        return self.log[-1]["term"] if self.log else self.snapshot_term

    def _entry_at(self, idx: int):
        if idx <= self.snapshot_index:
            return None
        # log is contiguous after snapshot
        off = idx - self.snapshot_index - 1
        if 0 <= off < len(self.log) and self.log[off]["index"] == idx:
            return self.log[off]
        for e in self.log:
            if e["index"] == idx:
                return e
        return None

    def _term_at(self, idx: int):
        if idx == 0:
            return 0
        if idx == self.snapshot_index:
            return self.snapshot_term
        e = self._entry_at(idx)
        return e["term"] if e else None

    def _log_config(self):
        for e in reversed(self.log):
            if e["kind"] == "config":
                return _cfg_single(e["data"].get("members", []))
            if e["kind"] == "config_joint":
                return _cfg_joint(e["data"].get("old", []), e["data"].get("new", []))
        return copy.deepcopy(self.applied_config)

    def _quorum_from_set(self, grants: set[str], cfg) -> bool:
        if cfg.get("kind") == "joint":
            old = cfg["old"]; new = cfg["new"]
            return _majority(len(old), len([m for m in old if m in grants])) and _majority(len(new), len([m for m in new if m in grants]))
        members = cfg.get("members", [])
        return _majority(len(members), len([m for m in members if m in grants]))

    def _quorum_match(self, N: int, cfg, self_match: int) -> bool:
        # count members with match_index >= N; self_match counts only if self in set
        def count(members):
            c = 0
            for m in members:
                if m == self.node_id:
                    if self_match >= N:
                        c += 1
                else:
                    if self.match_index.get(m, 0) >= N:
                        c += 1
            return c
        if cfg.get("kind") == "joint":
            return _majority(len(cfg["old"]), count(cfg["old"])) and _majority(len(cfg["new"]), count(cfg["new"]))
        return _majority(len(cfg.get("members", [])), count(cfg.get("members", [])))

    def _peers(self):
        cfg = self._log_config()
        return [m for m in _cfg_members_union(cfg) if m != self.node_id]

    def _queue(self, req_id, resp):
        self._response_queue.append((req_id, copy.deepcopy(resp)))

    def _fail_pending(self, incoming_src=None):
        # fail all pending except transfer preserved if incoming is target
        for req_id, info in list(self.pending.items()):
            if self.transfer_active and req_id == self.transfer_req_id and incoming_src == self.transfer_target:
                continue
            resp = {"ok": False, "error": "not_leader", "leader_hint": self.leader_id}
            self._queue(req_id, resp)
        # remove non-preserved
        for req_id in list(self.pending.keys()):
            if self.transfer_active and req_id == self.transfer_req_id and incoming_src == self.transfer_target:
                continue
            del self.pending[req_id]
        for req_id in list(self.pending_reads.keys()):
            resp = {"ok": False, "error": "not_leader", "leader_hint": self.leader_id}
            self._queue(req_id, resp)
        self.pending_reads.clear()

    def _become_follower(self, now_ms, incoming_src=None, leader_id=None, update_term=None):
        was_leader = self.role == "leader"
        self.role = "follower"
        self.pre_voting = False
        self.votes = set()
        self.committed_in_current_term = False
        if leader_id is not None:
            self.leader_id = leader_id
        elif update_term is not None:
            self.leader_id = None
        # fail pending (except preserved transfer)
        if self.pending or self.pending_reads:
            self._fail_pending(incoming_src=incoming_src)
        self.election_deadline = now_ms + self._rand_election_timeout()
        self.lease_deadlines.clear()
        self.expiring.clear()
        # transfer handling if stepping down due to non-target higher term
        if self.transfer_active and incoming_src is not None and incoming_src != self.transfer_target:
            # fail transfer already handled above (it was pending), clear
            self.transfer_active = False
            self.transfer_target = None
            self.transfer_req_id = None
            self.transfer_timeoutnow_sent = False

    # ---------- replication ----------
    def _replicate_to(self, peer: str, now_ms: int):
        nxt = self.next_index.get(peer, self._last_log_index() + 1)
        if nxt - 1 < self.snapshot_index:
            # need snapshot
            payload = {
                "term": self.current_term,
                "snapshot_index": self.snapshot_index,
                "snapshot_term": self.snapshot_term,
                "kv": copy.deepcopy(self.snapshot_state.get("kv", {})),
                "revision": self.snapshot_state.get("revision", 0),
                "leases": {lid: {"ttl_ms": v["ttl_ms"], "keys": sorted(v["keys"])} for lid, v in self.snapshot_state.get("leases", {}).items()},
                "dedup": copy.deepcopy(self.snapshot_state.get("dedup", {})),
                "config": copy.deepcopy(self.snapshot_state.get("config", _cfg_single(self.initial_members))),
            }
            return Message(src=self.node_id, dst=peer, kind="InstallSnapshot", payload=payload)
        prev_index = nxt - 1
        prev_term = 0 if prev_index == 0 else (self.snapshot_term if prev_index == self.snapshot_index else self._term_at(prev_index))
        if prev_term is None:
            # should not happen; fallback to snapshot
            prev_index = self.snapshot_index
            prev_term = self.snapshot_term
            nxt = prev_index + 1
        entries = [copy.deepcopy(e) for e in self.log if e["index"] >= nxt]
        payload = {
            "term": self.current_term,
            "prev_log_index": prev_index,
            "prev_log_term": prev_term,
            "entries": entries,
            "leader_commit": self.commit_index,
        }
        return Message(src=self.node_id, dst=peer, kind="AppendEntries", payload=payload)

    def _replicate_all(self, now_ms: int):
        msgs = []
        for peer in self._peers():
            if peer not in self.next_index:
                self.next_index[peer] = self._last_log_index() + 1
            msgs.append(self._replicate_to(peer, now_ms))
        return msgs

    def _append_entry(self, now_ms: int, kind: str, data: dict, req_id: str | None = None):
        entry = {"index": self._last_log_index() + 1, "term": self.current_term, "kind": kind, "req_id": req_id, "data": copy.deepcopy(data)}
        self.log.append(entry)
        self._persist()  # persist before RPCs
        return entry

    def _become_leader(self, now_ms: int):
        self.role = "leader"
        self.leader_id = self.node_id
        self.pre_voting = False
        self.votes = set()
        self.committed_in_current_term = False
        self.next_index = {}
        self.match_index = {}
        for peer in self._peers():
            self.next_index[peer] = self._last_log_index() + 1
            self.match_index[peer] = 0
        # arm lease deadlines
        self.lease_deadlines = {}
        for lid, v in self.leases.items():
            self.lease_deadlines[lid] = now_ms + v["ttl_ms"]
        self.expiring = set()
        self.last_heartbeat = now_ms
        # append noop for current term
        self._append_entry(now_ms, "noop", {})
        msgs = self._replicate_all(now_ms)
        return msgs

    def _start_pre_vote(self, now_ms: int):
        self.pre_voting = True
        self.pre_vote_next_term = self.current_term + 1
        self.pre_vote_grants = {self.node_id}
        self.pre_vote_deadline = now_ms + self._rand_election_timeout()
        self.election_deadline = self.pre_vote_deadline
        peers = self._peers()
        if not peers:
            return self._start_election(now_ms)
        # check if self alone is quorum (single member)
        if self._quorum_from_set(self.pre_vote_grants, self._log_config()):
            return self._start_election(now_ms)
        msgs = []
        for peer in peers:
            payload = {"term": self.current_term, "next_term": self.pre_vote_next_term, "last_log_index": self._last_log_index(), "last_log_term": self._last_log_term(), "candidate_id": self.node_id}
            msgs.append(Message(src=self.node_id, dst=peer, kind="PreVote", payload=payload))
        return msgs

    def _start_election(self, now_ms: int):
        self.pre_voting = False
        self.current_term += 1
        self.voted_for = self.node_id
        self.role = "candidate"
        self.leader_id = None
        self.votes = {self.node_id}
        self.election_deadline = now_ms + self._rand_election_timeout()
        self._persist()  # persist before RequestVote
        peers = self._peers()
        if self._quorum_from_set(self.votes, self._log_config()):
            return self._become_leader(now_ms)
        msgs = []
        for peer in peers:
            payload = {"term": self.current_term, "last_log_index": self._last_log_index(), "last_log_term": self._last_log_term(), "candidate_id": self.node_id}
            msgs.append(Message(src=self.node_id, dst=peer, kind="RequestVote", payload=payload))
        return msgs

    # ---------- state machine apply ----------
    def _apply_entry(self, entry, now_ms):
        kind = entry["kind"]
        data = entry.get("data", {}) or {}
        req_id = entry.get("req_id")
        resp = None
        # helper for dedup store
        def store(resp_obj):
            if req_id:
                self.dedup[req_id] = copy.deepcopy(resp_obj)
            return resp_obj

        if kind == "noop":
            return None
        elif kind == "put":
            key = data.get("key"); value = data.get("value"); lease_id = data.get("lease_id")
            if lease_id is not None and lease_id not in self.leases:
                resp = {"ok": False, "error": "lease_not_found"}
                return store(resp)
            prev = self.kv.get(key)
            self.revision += 1
            ver = (prev["version"] + 1) if prev else 1
            # detach old lease
            if prev and prev.get("lease_id") and prev["lease_id"] in self.leases:
                self.leases[prev["lease_id"]]["keys"].discard(key)
            self.kv[key] = {"value": copy.deepcopy(value), "mod_revision": self.revision, "version": ver, "lease_id": lease_id}
            if lease_id is not None and lease_id in self.leases:
                self.leases[lease_id]["keys"].add(key)
            resp = {"ok": True, "value": copy.deepcopy(value), "revision": self.revision, "mod_revision": self.revision, "version": ver}
            return store(resp)
        elif kind == "delete":
            key = data.get("key")
            if key in self.kv:
                prev = self.kv.pop(key)
                if prev.get("lease_id") and prev["lease_id"] in self.leases:
                    self.leases[prev["lease_id"]]["keys"].discard(key)
                self.revision += 1
                resp = {"ok": True, "existed": True, "revision": self.revision}
            else:
                resp = {"ok": True, "existed": False}
            return store(resp)
        elif kind == "cas":
            key = data.get("key"); expected = data.get("expected"); new = data.get("new")
            prev_entry = self.kv.get(key)
            prev = prev_entry["value"] if prev_entry else None
            if _strict_equal(prev, expected):
                if prev_entry and prev_entry.get("lease_id") and prev_entry["lease_id"] in self.leases:
                    self.leases[prev_entry["lease_id"]]["keys"].discard(key)
                self.revision += 1
                ver = (prev_entry["version"] + 1) if prev_entry else 1
                self.kv[key] = {"value": copy.deepcopy(new), "mod_revision": self.revision, "version": ver, "lease_id": None}
                resp = {"ok": True, "swapped": True, "previous": copy.deepcopy(prev), "revision": self.revision, "mod_revision": self.revision, "version": ver}
            else:
                resp = {"ok": True, "swapped": False, "previous": copy.deepcopy(prev)}
            return store(resp)
        elif kind == "txn":
            # evaluate compares
            succeeded = True
            for cmp_ in data.get("compare", []):
                key = cmp_.get("key"); target = cmp_.get("target"); op = cmp_.get("op"); val = cmp_.get("value")
                entry_kv = self.kv.get(key)
                if target == "exists":
                    cur = key in self.kv
                elif target == "version":
                    cur = entry_kv["version"] if entry_kv else 0
                elif target == "mod_revision":
                    cur = entry_kv["mod_revision"] if entry_kv else 0
                elif target == "value":
                    cur = entry_kv["value"] if entry_kv else None
                else:
                    cur = None
                ok = self._eval_compare(cur, op, val)
                if not ok:
                    succeeded = False
                    break
            branch = data.get("success", []) if succeeded else data.get("failure", [])
            # pre-validate puts leases
            for sub in branch:
                if sub.get("type") == "put" and sub.get("lease_id") is not None and sub["lease_id"] not in self.leases:
                    resp = {"ok": False, "error": "lease_not_found"}
                    return store(resp)
            sub_resps = []
            mutated = False
            for sub in branch:
                t = sub.get("type")
                if t == "put":
                    key = sub.get("key"); value = sub.get("value"); lease_id = sub.get("lease_id")
                    prev = self.kv.get(key)
                    if not mutated:
                        self.revision += 1
                        mutated = True
                    ver = (prev["version"] + 1) if prev else 1
                    if prev and prev.get("lease_id") and prev["lease_id"] in self.leases:
                        self.leases[prev["lease_id"]]["keys"].discard(key)
                    self.kv[key] = {"value": copy.deepcopy(value), "mod_revision": self.revision, "version": ver, "lease_id": lease_id}
                    if lease_id is not None and lease_id in self.leases:
                        self.leases[lease_id]["keys"].add(key)
                    sub_resps.append({"ok": True, "value": copy.deepcopy(value), "revision": self.revision, "mod_revision": self.revision, "version": ver})
                elif t == "delete":
                    key = sub.get("key")
                    if key in self.kv:
                        prev = self.kv.pop(key)
                        if prev.get("lease_id") and prev["lease_id"] in self.leases:
                            self.leases[prev["lease_id"]]["keys"].discard(key)
                        if not mutated:
                            self.revision += 1
                            mutated = True
                        sub_resps.append({"ok": True, "existed": True, "revision": self.revision})
                    else:
                        sub_resps.append({"ok": True, "existed": False})
                elif t == "get":
                    key = sub.get("key")
                    e = self.kv.get(key)
                    if e:
                        sub_resps.append({"ok": True, "found": True, "value": copy.deepcopy(e["value"]), "revision": self.revision, "mod_revision": e["mod_revision"], "version": e["version"]})
                    else:
                        sub_resps.append({"ok": True, "found": False, "value": None, "revision": self.revision, "mod_revision": 0, "version": 0})
                else:
                    sub_resps.append({"ok": False, "error": "unknown_subop"})
            resp = {"ok": True, "succeeded": succeeded, "responses": sub_resps, "revision": self.revision}
            return store(resp)
        elif kind == "lease_grant":
            lease_id = data.get("lease_id"); ttl = data.get("ttl_ms")
            if not isinstance(ttl, int) or isinstance(ttl, bool) or ttl <= 0:
                resp = {"ok": False, "error": "invalid_ttl"}
                return store(resp)
            if lease_id in self.leases:
                resp = {"ok": False, "error": "lease_exists"}
                return store(resp)
            self.leases[lease_id] = {"ttl_ms": ttl, "keys": set()}
            if self.role == "leader":
                self.lease_deadlines[lease_id] = now_ms + ttl
            resp = {"ok": True, "lease_id": lease_id, "ttl_ms": ttl}
            return store(resp)
        elif kind == "lease_revoke":
            lease_id = data.get("lease_id")
            if lease_id in self.leases:
                keys = sorted(self.leases[lease_id]["keys"])
                deleted = []
                for k in keys:
                    if k in self.kv and self.kv[k].get("lease_id") == lease_id:
                        del self.kv[k]
                        deleted.append(k)
                # also any kv attached (in case set drift)
                for k, v in list(self.kv.items()):
                    if v.get("lease_id") == lease_id:
                        del self.kv[k]
                        if k not in deleted:
                            deleted.append(k)
                del self.leases[lease_id]
                self.lease_deadlines.pop(lease_id, None)
                if deleted:
                    self.revision += 1
                resp = {"ok": True, "revoked": True, "deleted_keys": sorted(deleted), "revision": self.revision}
            else:
                resp = {"ok": True, "revoked": False, "deleted_keys": []}
            return store(resp)
        elif kind == "lease_expire":
            lease_id = data.get("lease_id")
            self.expiring.discard(lease_id)
            if lease_id in self.leases:
                keys = sorted(self.leases[lease_id]["keys"])
                deleted = []
                for k in keys:
                    if k in self.kv and self.kv[k].get("lease_id") == lease_id:
                        del self.kv[k]
                        deleted.append(k)
                for k, v in list(self.kv.items()):
                    if v.get("lease_id") == lease_id:
                        del self.kv[k]
                        if k not in deleted:
                            deleted.append(k)
                del self.leases[lease_id]
                self.lease_deadlines.pop(lease_id, None)
                if deleted:
                    self.revision += 1
            return None
        elif kind == "config_joint":
            self.applied_config = _cfg_joint(data.get("old", []), data.get("new", []))
            return None  # no client response yet
        elif kind == "config":
            members = sorted(set(data.get("members", [])))
            self.applied_config = _cfg_single(members)
            # response only if this is not a final C_new that is tracked separately?
            # For config_add/remove, req_id is original; for final, req_id is config_set's.
            # In both cases store dedup and return response; caller distinguishes via pending phase.
            resp = {"ok": True, "members": members}
            return store(resp)
        else:
            return None

    def _eval_compare(self, cur, op, val):
        if op == "=":
            return _strict_equal(cur, val)
        if op == "!=":
            return not _strict_equal(cur, val)
        # ordered
        if cur is None or val is None or isinstance(cur, bool) or isinstance(val, bool):
            return False
        try:
            if op == "<": return cur < val
            if op == "<=": return cur <= val
            if op == ">": return cur > val
            if op == ">=": return cur >= val
        except Exception:
            return False
        return False

    def _maybe_snapshot(self, now_ms):
        if self.last_applied - self.snapshot_index >= self.snapshot_threshold and self.snapshot_threshold > 0:
            snap_term = self._term_at(self.last_applied) or 0
            self.snapshot_state = {
                "kv": copy.deepcopy(self.kv),
                "revision": self.revision,
                "leases": {lid: {"ttl_ms": v["ttl_ms"], "keys": set(v["keys"])} for lid, v in self.leases.items()},
                "dedup": copy.deepcopy(self.dedup),
                "config": copy.deepcopy(self.applied_config),
            }
            self.snapshot_index = self.last_applied
            self.snapshot_term = snap_term
            self.log = [e for e in self.log if e["index"] > self.snapshot_index]
            # next_index reset for peers below snapshot handled by _replicate_to

    def _apply_entries(self, now_ms):
        # apply up to commit_index
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self._entry_at(self.last_applied)
            if entry is None:
                # entry already snapshotted? should not happen
                break
            resp = self._apply_entry(entry, now_ms)
            # handle pending on leader
            if self.role == "leader" and entry.get("req_id") and entry["req_id"] in self.pending:
                info = self.pending[entry["req_id"]]
                if entry["kind"] == "config_joint":
                    info["phase"] = "joint_done"
                    # don't queue yet
                elif entry["kind"] == "config" and info.get("kind") == "config_set":
                    # final C_new
                    del self.pending[entry["req_id"]]
                    if resp is not None:
                        self._queue(entry["req_id"], resp)
                    # step down if self excluded from new members
                    if self.node_id not in entry["data"].get("members", []):
                        self._step_down_after_apply = True
                elif entry["kind"] == "config" and info.get("self_removal"):
                    del self.pending[entry["req_id"]]
                    if resp is not None:
                        self._queue(entry["req_id"], resp)
                    self._step_down_after_apply = True
                elif resp is not None:
                    del self.pending[entry["req_id"]]
                    self._queue(entry["req_id"], resp)
                # else resp None (should not for client ops except maybe) keep pending? remove
                if entry["req_id"] in self.pending and entry["kind"] not in ("config_joint",):
                    # resp None case
                    # keep? remove to avoid leak if no resp
                    if entry["kind"] in ("put","delete","cas","txn","lease_grant","lease_revoke"):
                        del self.pending[entry["req_id"]]
            self._maybe_snapshot(now_ms)
        self._persist()

    def _maybe_append_final_config(self, now_ms):
        if self.role != "leader":
            return []
        if self.applied_config.get("kind") != "joint":
            return []
        # check log config is joint (final not yet appended)
        lc = self._log_config()
        if lc.get("kind") != "joint":
            return []
        # joint must be committed/applied (applied_config joint implies applied)
        new_members = sorted(set(self.applied_config.get("new", [])))
        # find req_id from joint entry in log if present
        req_id = None
        for e in reversed(self.log):
            if e["kind"] == "config_joint":
                req_id = e.get("req_id")
                break
        # append final
        self._append_entry(now_ms, "config", {"members": new_members}, req_id=req_id)
        if req_id and req_id in self.pending:
            self.pending[req_id]["phase"] = "final"
            self.pending[req_id]["kind"] = "config_set"
        msgs = self._replicate_all(now_ms)
        return msgs

    def _try_advance_commit(self, now_ms):
        if self.role != "leader":
            return []
        cfg = self._log_config()
        # find largest N
        for N in range(self._last_log_index(), self.commit_index, -1):
            entry = self._entry_at(N)
            if entry is None or entry["term"] != self.current_term:
                continue
            if self._quorum_match(N, cfg, self_match=self._last_log_index()):
                self.commit_index = N
                if entry["term"] == self.current_term:
                    self.committed_in_current_term = True
                break
        # apply if needed
        msgs = []
        if self.last_applied < self.commit_index:
            self._apply_entries(now_ms)
            if self._step_down_after_apply:
                self._step_down_after_apply = False
                self._become_follower(now_ms, incoming_src=None)
                return msgs
            msgs += self._maybe_append_final_config(now_ms)
            self._check_reads(now_ms)
            # start waiting reads
            for rid in list(self.pending_reads.keys()):
                if self.pending_reads[rid].get("waiting_commit") and self.committed_in_current_term:
                    self.pending_reads[rid]["waiting_commit"] = False
                    self.pending_reads[rid]["read_index"] = self.commit_index
                    self.pending_reads[rid]["acks"] = {self.node_id}
                    msgs += self._replicate_all(now_ms)
            self._check_reads(now_ms)
        else:
            # still check final config (joint applied earlier but final missed)
            msgs += self._maybe_append_final_config(now_ms)
            self._check_reads(now_ms)
        return msgs

    def _check_reads(self, now_ms):
        if self.role != "leader":
            return
        cfg = self._log_config()
        for rid in list(self.pending_reads.keys()):
            info = self.pending_reads[rid]
            if info.get("waiting_commit"):
                continue
            if self._quorum_from_set(info.get("acks", set()), cfg) and self.last_applied >= info["read_index"]:
                key = info["key"]
                e = self.kv.get(key)
                if e:
                    resp = {"ok": True, "found": True, "value": copy.deepcopy(e["value"]), "revision": self.revision, "mod_revision": e["mod_revision"], "version": e["version"]}
                else:
                    resp = {"ok": True, "found": False, "value": None, "revision": self.revision, "mod_revision": 0, "version": 0}
                del self.pending_reads[rid]
                self._queue(rid, resp)

    # ---------- main API ----------
    def on_tick(self, now_ms: int) -> list[Message]:
        self._ensure_init(now_ms)
        msgs: list[Message] = []
        # transfer timeout regardless of role
        if self.transfer_active and now_ms >= self.transfer_deadline:
            if self.transfer_req_id:
                self._queue(self.transfer_req_id, {"ok": False, "error": "transfer_timeout"})
                self.pending.pop(self.transfer_req_id, None)
            self.transfer_active = False
            self.transfer_target = None
            self.transfer_req_id = None
            self.transfer_timeoutnow_sent = False
        if self.role == "leader":
            # Single-node (and any self-quorum) entries only advance via this check;
            # in multi-node clusters it is a no-op until follower acks arrive.
            msgs += self._try_advance_commit(now_ms)
            # lease expiries
            for lid, deadline in list(self.lease_deadlines.items()):
                if deadline <= now_ms and lid in self.leases and lid not in self.expiring:
                    self.expiring.add(lid)
                    self._append_entry(now_ms, "lease_expire", {"lease_id": lid})
                    msgs += self._replicate_all(now_ms)
            # transfer catch-up / TimeoutNow
            if self.transfer_active and self.transfer_target and not self.transfer_timeoutnow_sent:
                if self.match_index.get(self.transfer_target, 0) >= self._last_log_index():
                    self.transfer_timeoutnow_sent = True
                    msgs.append(Message(src=self.node_id, dst=self.transfer_target, kind="TimeoutNow", payload={"term": self.current_term, "leader_id": self.node_id}))
                else:
                    # try replicate to target
                    if self.transfer_target in self._peers() or True:
                        msgs.append(self._replicate_to(self.transfer_target, now_ms))
            # heartbeat
            if now_ms - self.last_heartbeat >= HEARTBEAT_MS:
                self.last_heartbeat = now_ms
                msgs += self._replicate_all(now_ms)
            self._check_reads(now_ms)
            # waiting reads start if committed
            if self.committed_in_current_term:
                for rid in list(self.pending_reads.keys()):
                    if self.pending_reads[rid].get("waiting_commit"):
                        self.pending_reads[rid]["waiting_commit"] = False
                        self.pending_reads[rid]["read_index"] = self.commit_index
                        self.pending_reads[rid]["acks"] = {self.node_id}
                        msgs += self._replicate_all(now_ms)
            self._check_reads(now_ms)
        else:
            if self.pre_voting:
                if now_ms >= self.pre_vote_deadline:
                    self.pre_voting = False
                    self.election_deadline = now_ms + self._rand_election_timeout()
            elif now_ms >= self.election_deadline:
                msgs += self._start_pre_vote(now_ms)
        return msgs

    def on_message(self, now_ms: int, msg: Message) -> list[Message]:
        self._ensure_init(now_ms)
        kind = msg.kind
        payload = msg.payload or {}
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

    def _handle_pre_vote(self, now_ms, msg):
        if self.role == "leader":
            return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp", payload={"vote_granted": False, "current_term": self.current_term})]
        next_term = payload_term = msg.payload.get("next_term", 0)
        if next_term <= self.current_term:
            return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp", payload={"vote_granted": False, "current_term": self.current_term})]
        # recent leader contact?
        if self.last_leader_contact is not None and now_ms - self.last_leader_contact < MIN_ELECTION_MS:
            return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp", payload={"vote_granted": False, "current_term": self.current_term})]
        if msg.src not in _cfg_members_union(self._log_config()):
            return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp", payload={"vote_granted": False, "current_term": self.current_term})]
        cand_last_idx = msg.payload.get("last_log_index", 0)
        cand_last_term = msg.payload.get("last_log_term", 0)
        if cand_last_term < self._last_log_term() or (cand_last_term == self._last_log_term() and cand_last_idx < self._last_log_index()):
            return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp", payload={"vote_granted": False, "current_term": self.current_term})]
        return [Message(src=self.node_id, dst=msg.src, kind="PreVoteResp", payload={"vote_granted": True, "current_term": self.current_term})]

    def _handle_pre_vote_resp(self, now_ms, msg):
        term = msg.payload.get("current_term", 0)
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.pre_voting = False
            self.role = "follower"
            self.leader_id = None
            self._persist()
            self.election_deadline = now_ms + self._rand_election_timeout()
            return []
        if not self.pre_voting:
            return []
        if msg.payload.get("vote_granted"):
            self.pre_vote_grants.add(msg.src)
            if self._quorum_from_set(self.pre_vote_grants, self._log_config()):
                return self._start_election(now_ms)
        return []

    def _handle_request_vote(self, now_ms, msg):
        term = msg.payload.get("term", 0)
        if term < self.current_term:
            return [Message(src=self.node_id, dst=msg.src, kind="RequestVoteResp", payload={"vote_granted": False, "current_term": self.current_term})]
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._become_follower(now_ms, incoming_src=msg.src)
            self._persist()
        # now term == current_term
        grant = False
        if (self.voted_for is None or self.voted_for == msg.src):
            if msg.src in _cfg_members_union(self._log_config()):
                cand_last_idx = msg.payload.get("last_log_index", 0)
                cand_last_term = msg.payload.get("last_log_term", 0)
                if not (cand_last_term < self._last_log_term() or (cand_last_term == self._last_log_term() and cand_last_idx < self._last_log_index())):
                    grant = True
        if grant:
            self.voted_for = msg.src
            self._persist()  # persist before RPC
            self.election_deadline = now_ms + self._rand_election_timeout()
        return [Message(src=self.node_id, dst=msg.src, kind="RequestVoteResp", payload={"vote_granted": grant, "current_term": self.current_term})]

    def _handle_request_vote_resp(self, now_ms, msg):
        term = msg.payload.get("current_term", 0)
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._become_follower(now_ms, incoming_src=msg.src)
            self._persist()
            return []
        if self.role != "candidate":
            return []
        if msg.payload.get("vote_granted"):
            self.votes.add(msg.src)
            if self._quorum_from_set(self.votes, self._log_config()):
                return self._become_leader(now_ms)
        return []

    def _handle_append_entries(self, now_ms, msg):
        term = msg.payload.get("term", 0)
        # transfer success detection
        if self.transfer_active and msg.src == self.transfer_target and term >= self.current_term:
            if self.transfer_req_id:
                self._queue(self.transfer_req_id, {"ok": True, "new_leader": self.transfer_target})
                self.pending.pop(self.transfer_req_id, None)
            self.transfer_active = False
            self.transfer_target = None
            self.transfer_req_id = None
            self.transfer_timeoutnow_sent = False
        if term < self.current_term:
            return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp", payload={"success": False, "current_term": self.current_term, "match_index": self._last_log_index()})]
        changed = False
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._become_follower(now_ms, incoming_src=msg.src, leader_id=msg.src)
            changed = True
        else:
            if self.role != "follower":
                # leader/candidate receiving AppendEntries from leader (same term?) step down
                self._become_follower(now_ms, incoming_src=msg.src, leader_id=msg.src)
            else:
                self.leader_id = msg.src
        self.last_leader_contact = now_ms
        self.election_deadline = now_ms + self._rand_election_timeout()
        prev_index = msg.payload.get("prev_log_index", 0)
        prev_term = msg.payload.get("prev_log_term", 0)
        # consistency check
        if prev_index > 0:
            if prev_index <= self.snapshot_index:
                if prev_index != self.snapshot_index or prev_term != self.snapshot_term:
                    return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp", payload={"success": False, "current_term": self.current_term, "match_index": self._last_log_index()})]
            else:
                e = self._entry_at(prev_index)
                if e is None or e["term"] != prev_term:
                    return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp", payload={"success": False, "current_term": self.current_term, "match_index": self._last_log_index()})]
        entries = msg.payload.get("entries", [])
        log_changed = False
        for e in entries:
            idx = e["index"]
            if idx <= self.snapshot_index:
                continue
            existing = self._entry_at(idx)
            if existing and existing["term"] != e["term"]:
                # delete existing and following
                self.log = [x for x in self.log if x["index"] < idx]
                self.log.append(copy.deepcopy(e))
                log_changed = True
                # if commit > idx-1, reset? commit should be < idx normally; if truncation past commit, this is safety issue but leader term higher should not truncate committed. Keep commit as is but if commit >= idx, set commit = idx-1 and last_applied? Committed entries are never truncated in correct Raft; ignore.
                if self.commit_index >= idx:
                    self.commit_index = idx - 1
                    if self.last_applied >= idx:
                        # Should not happen; leave last_applied (state divergence risk) - but tests expect rollback of uncommitted only.
                        pass
            elif existing and existing["term"] == e["term"]:
                continue
            else:
                # append if idx == last+1
                if idx == self._last_log_index() + 1:
                    self.log.append(copy.deepcopy(e))
                    log_changed = True
                elif idx <= self._last_log_index():
                    continue
                else:
                    # gap - reject
                    return [Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp", payload={"success": False, "current_term": self.current_term, "match_index": self._last_log_index()})]
        if log_changed:
            changed = True
        leader_commit = msg.payload.get("leader_commit", 0)
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, self._last_log_index())
            changed = True
        if changed:
            # persist before responding success; apply will persist too
            self._persist()
        if log_changed or self.commit_index > self.last_applied:
            self._apply_entries(now_ms)
            if self._step_down_after_apply:
                self._step_down_after_apply = False
                # follower shouldn't step down after apply; only leader case, ignore
        # persist already done in apply or above
        resp = Message(src=self.node_id, dst=msg.src, kind="AppendEntriesResp", payload={"success": True, "current_term": self.current_term, "match_index": self._last_log_index()})
        return [resp]

    def _handle_append_resp(self, now_ms, msg):
        if self.role != "leader":
            return []
        term = msg.payload.get("current_term", 0)
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._become_follower(now_ms, incoming_src=msg.src)
            self._persist()
            return []
        if msg.payload.get("success"):
            mi = msg.payload.get("match_index", 0)
            self.match_index[msg.src] = mi
            self.next_index[msg.src] = mi + 1
            # read ack
            for rid, info in list(self.pending_reads.items()):
                if not info.get("waiting_commit") and mi >= info["read_index"]:
                    info["acks"].add(msg.src)
            return self._try_advance_commit(now_ms)
        else:
            nxt = self.next_index.get(msg.src, self._last_log_index() + 1)
            self.next_index[msg.src] = max(1, nxt - 1)
            # retry immediately
            return [self._replicate_to(msg.src, now_ms)]

    def _handle_install_snapshot(self, now_ms, msg):
        term = msg.payload.get("term", 0)
        if term < self.current_term:
            return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp", payload={"success": False, "current_term": self.current_term, "match_index": self._last_log_index()})]
        snap_idx = msg.payload.get("snapshot_index", 0)
        if snap_idx <= self.snapshot_index:
            # already have
            if term > self.current_term:
                self.current_term = term; self.voted_for = None; self._become_follower(now_ms, incoming_src=msg.src, leader_id=msg.src); self._persist()
            else:
                self.leader_id = msg.src
            self.last_leader_contact = now_ms
            self.election_deadline = now_ms + self._rand_election_timeout()
            return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp", payload={"success": True, "current_term": self.current_term, "match_index": self.snapshot_index})]
        # install
        if term > self.current_term:
            self.current_term = term; self.voted_for = None
            self._become_follower(now_ms, incoming_src=msg.src, leader_id=msg.src)
        else:
            if self.role != "follower":
                self._become_follower(now_ms, incoming_src=msg.src, leader_id=msg.src)
            else:
                self.leader_id = msg.src
        self.last_leader_contact = now_ms
        self.election_deadline = now_ms + self._rand_election_timeout()
        # check if existing log entry at snap_idx matches term, retain following? Simplify discard all log
        self.log = []
        self.snapshot_index = snap_idx
        self.snapshot_term = msg.payload.get("snapshot_term", 0)
        self.kv = copy.deepcopy(msg.payload.get("kv", {}))
        self.revision = int(msg.payload.get("revision", 0))
        leases_raw = msg.payload.get("leases", {})
        self.leases = {lid: {"ttl_ms": int(v.get("ttl_ms", 0)), "keys": set(v.get("keys", []))} for lid, v in leases_raw.items()}
        self.dedup = copy.deepcopy(msg.payload.get("dedup", {}))
        cfg = msg.payload.get("config")
        self.applied_config = copy.deepcopy(cfg) if cfg else _cfg_single(self.initial_members)
        self.snapshot_state = {
            "kv": copy.deepcopy(self.kv),
            "revision": self.revision,
            "leases": {lid: {"ttl_ms": v["ttl_ms"], "keys": set(v["keys"])} for lid, v in self.leases.items()},
            "dedup": copy.deepcopy(self.dedup),
            "config": copy.deepcopy(self.applied_config),
        }
        self.commit_index = max(self.commit_index, snap_idx)
        self.last_applied = snap_idx
        self.pending.clear()
        self.pending_reads.clear()
        self._persist()  # persist before RPC
        return [Message(src=self.node_id, dst=msg.src, kind="InstallSnapshotResp", payload={"success": True, "current_term": self.current_term, "match_index": snap_idx})]

    def _handle_install_snapshot_resp(self, now_ms, msg):
        if self.role != "leader":
            return []
        term = msg.payload.get("current_term", 0)
        if term > self.current_term:
            self.current_term = term; self.voted_for = None; self._become_follower(now_ms, incoming_src=msg.src); self._persist(); return []
        if msg.payload.get("success"):
            mi = msg.payload.get("match_index", 0)
            self.match_index[msg.src] = mi
            self.next_index[msg.src] = mi + 1
            return self._try_advance_commit(now_ms)
        else:
            nxt = self.next_index.get(msg.src, self._last_log_index() + 1)
            self.next_index[msg.src] = max(1, nxt - 1)
            return [self._replicate_to(msg.src, now_ms)]

    def _handle_timeout_now(self, now_ms, msg):
        term = msg.payload.get("term", 0)
        if term < self.current_term:
            return []
        if self.role == "leader":
            return []
        # force election
        self.current_term = term + 1
        self.voted_for = self.node_id
        self.role = "candidate"
        self.leader_id = None
        self.votes = {self.node_id}
        self.election_deadline = now_ms + self._rand_election_timeout()
        self._persist()
        if self._quorum_from_set(self.votes, self._log_config()):
            return self._become_leader(now_ms)
        msgs = []
        for peer in self._peers():
            msgs.append(Message(src=self.node_id, dst=peer, kind="RequestVote", payload={"term": self.current_term, "last_log_index": self._last_log_index(), "last_log_term": self._last_log_term(), "candidate_id": self.node_id}))
        return msgs

    # ---------- client ----------
    def client_request(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        self._ensure_init(now_ms)
        if self.role != "leader":
            return ({"ok": False, "error": "not_leader", "leader_hint": self.leader_id}, [])
        if req_id in self.dedup:
            return (copy.deepcopy(self.dedup[req_id]), [])
        if req_id in self.pending or req_id in self.pending_reads:
            return (None, [])
        op_type = op.get("type")
        mutating = op_type in ("put", "delete", "cas", "txn", "lease_grant", "lease_keepalive", "lease_revoke", "config_add", "config_remove", "config_set", "transfer_leader")
        if self.transfer_active and mutating:
            return ({"ok": False, "error": "transfer_in_progress"}, [])
        if op_type == "get":
            if not self.committed_in_current_term:
                self.pending_reads[req_id] = {"key": op.get("key"), "waiting_commit": True, "read_index": 0, "acks": set()}
                return (None, [])
            read_index = self.commit_index
            self.pending_reads[req_id] = {"key": op.get("key"), "waiting_commit": False, "read_index": read_index, "acks": {self.node_id}}
            if self._quorum_from_set({self.node_id}, self._log_config()) and self.last_applied >= read_index:
                e = self.kv.get(op.get("key"))
                if e:
                    return ({"ok": True, "found": True, "value": copy.deepcopy(e["value"]), "revision": self.revision, "mod_revision": e["mod_revision"], "version": e["version"]}, [])
                else:
                    return ({"ok": True, "found": False, "value": None, "revision": self.revision, "mod_revision": 0, "version": 0}, [])
            msgs = self._replicate_all(now_ms)
            return (None, msgs)
        if op_type == "lease_keepalive":
            lease_id = op.get("lease_id")
            if lease_id not in self.leases:
                return ({"ok": False, "error": "lease_not_found"}, [])
            ttl = self.leases[lease_id]["ttl_ms"]
            self.lease_deadlines[lease_id] = now_ms + ttl
            return ({"ok": True, "lease_id": lease_id, "ttl_ms": ttl}, [])
        if op_type == "lease_grant":
            ttl = op.get("ttl_ms")
            if not isinstance(ttl, int) or isinstance(ttl, bool) or ttl <= 0:
                return ({"ok": False, "error": "invalid_ttl"}, [])
            if op.get("lease_id") in self.leases:
                return ({"ok": False, "error": "lease_exists"}, [])
            self.pending[req_id] = {"kind": "lease_grant", "op": copy.deepcopy(op)}
            self._append_entry(now_ms, "lease_grant", {"lease_id": op.get("lease_id"), "ttl_ms": ttl}, req_id=req_id)
            return (None, self._replicate_all(now_ms))
        if op_type == "transfer_leader":
            target = op.get("target")
            if not target or target == self.node_id or target not in _cfg_members_union(self._log_config()):
                return ({"ok": False, "error": "invalid_target"}, [])
            self.transfer_active = True
            self.transfer_target = target
            self.transfer_req_id = req_id
            self.transfer_deadline = now_ms + TRANSFER_TIMEOUT_MS
            self.transfer_timeoutnow_sent = False
            self.pending[req_id] = {"kind": "transfer_leader", "op": copy.deepcopy(op)}
            msgs = []
            if self.match_index.get(target, 0) >= self._last_log_index():
                self.transfer_timeoutnow_sent = True
                msgs.append(Message(src=self.node_id, dst=target, kind="TimeoutNow", payload={"term": self.current_term, "leader_id": self.node_id}))
            else:
                msgs.append(self._replicate_to(target, now_ms))
            return (None, msgs)
        if op_type in ("config_add", "config_remove", "config_set"):
            # config_in_progress checks
            lc = self._log_config()
            uncommitted_config = any(e["kind"] in ("config", "config_joint") and e["index"] > self.commit_index for e in self.log)
            if op_type == "config_set":
                members = op.get("members")
                if not members or not isinstance(members, list):
                    return ({"ok": False, "error": "cannot_remove_last"}, [])
                if lc.get("kind") == "joint" or uncommitted_config or not self.committed_in_current_term:
                    return ({"ok": False, "error": "config_in_progress"}, [])
                new_members = sorted(set(members))
                if not new_members:
                    return ({"ok": False, "error": "cannot_remove_last"}, [])
                if lc.get("kind") == "single" and sorted(set(lc.get("members", []))) == new_members:
                    return ({"ok": True, "members": new_members}, [])
                old_members = sorted(set(lc.get("members", []))) if lc.get("kind") == "single" else _cfg_members_union(lc)
                self.pending[req_id] = {"kind": "config_set", "phase": "joint", "op": copy.deepcopy(op)}
                self._append_entry(now_ms, "config_joint", {"old": old_members, "new": new_members}, req_id=req_id)
                return (None, self._replicate_all(now_ms))
            else:
                if lc.get("kind") == "joint" or uncommitted_config:
                    return ({"ok": False, "error": "config_in_progress"}, [])
                cur_members = sorted(set(lc.get("members", [])))
                target_id = op.get("node_id")
                if op_type == "config_add":
                    if target_id in cur_members:
                        return ({"ok": True, "members": cur_members}, [])
                    new_members = sorted(set(cur_members) | {target_id})
                    self.pending[req_id] = {"kind": "config_add", "op": copy.deepcopy(op)}
                    self._append_entry(now_ms, "config", {"members": new_members}, req_id=req_id)
                    return (None, self._replicate_all(now_ms))
                else:  # remove
                    if target_id not in cur_members:
                        return ({"ok": True, "members": cur_members}, [])
                    if len(cur_members) <= 1:
                        return ({"ok": False, "error": "cannot_remove_last"}, [])
                    new_members = sorted(set(cur_members) - {target_id})
                    if not new_members:
                        return ({"ok": False, "error": "cannot_remove_last"}, [])
                    self.pending[req_id] = {"kind": "config_remove", "self_removal": (target_id == self.node_id), "op": copy.deepcopy(op)}
                    self._append_entry(now_ms, "config", {"members": new_members}, req_id=req_id)
                    return (None, self._replicate_all(now_ms))
        # mutating kv ops
        if op_type == "put":
            self.pending[req_id] = {"kind": "put", "op": copy.deepcopy(op)}
            self._append_entry(now_ms, "put", {"key": op.get("key"), "value": copy.deepcopy(op.get("value")), "lease_id": op.get("lease_id")}, req_id=req_id)
            return (None, self._replicate_all(now_ms))
        if op_type == "delete":
            self.pending[req_id] = {"kind": "delete", "op": copy.deepcopy(op)}
            self._append_entry(now_ms, "delete", {"key": op.get("key")}, req_id=req_id)
            return (None, self._replicate_all(now_ms))
        if op_type == "cas":
            self.pending[req_id] = {"kind": "cas", "op": copy.deepcopy(op)}
            self._append_entry(now_ms, "cas", {"key": op.get("key"), "expected": copy.deepcopy(op.get("expected")), "new": copy.deepcopy(op.get("new"))}, req_id=req_id)
            return (None, self._replicate_all(now_ms))
        if op_type == "txn":
            self.pending[req_id] = {"kind": "txn", "op": copy.deepcopy(op)}
            self._append_entry(now_ms, "txn", {"compare": copy.deepcopy(op.get("compare", [])), "success": copy.deepcopy(op.get("success", [])), "failure": copy.deepcopy(op.get("failure", []))}, req_id=req_id)
            return (None, self._replicate_all(now_ms))
        if op_type == "lease_revoke":
            self.pending[req_id] = {"kind": "lease_revoke", "op": copy.deepcopy(op)}
            self._append_entry(now_ms, "lease_revoke", {"lease_id": op.get("lease_id")}, req_id=req_id)
            return (None, self._replicate_all(now_ms))
        return ({"ok": False, "error": "unknown_op"}, [])

    def poll_responses(self) -> list[tuple[str, dict[str, Any]]]:
        out = self._response_queue
        self._response_queue = []
        return out

    def debug_state(self) -> dict[str, Any]:
        cfg = self._log_config()
        in_joint = cfg.get("kind") == "joint"
        members = _cfg_members_union(cfg) if in_joint else sorted(cfg.get("members", []))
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
