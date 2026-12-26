"""Raft consensus with a deterministic, revisioned MVCC state machine.

The implementation deliberately keeps wall-clock time out of the state machine.  A
lease expiration is a log command; local clocks are used only by the current
leader to decide when to propose that command.
"""

from __future__ import annotations

import copy
from typing import Any

from sim import DiskStorage, Message


def _sorted_members(members: Any) -> list[str]:
    return sorted(set(str(x) for x in (members or [])))


def _majority(members: list[str]) -> int:
    return len(members) // 2 + 1


def _strict_eq(a: Any, b: Any) -> bool:
    """JSON equality without Python's bool/int equivalence."""
    if type(a) is not type(b):
        return False
    if isinstance(a, list):
        return len(a) == len(b) and all(_strict_eq(x, y) for x, y in zip(a, b))
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(_strict_eq(a[k], b[k]) for k in a)
    return a == b


def _ordered_compare(a: Any, b: Any, op: str) -> bool:
    # In particular, booleans are not numbers for ordered MVCC comparisons.
    if a is None or b is None or isinstance(a, bool) or isinstance(b, bool):
        return False
    try:
        if op == "<":
            return a < b
        if op == "<=":
            return a <= b
        if op == ">":
            return a > b
        if op == ">=":
            return a >= b
    except (TypeError, ValueError):
        return False
    return False


class RaftKVNode:
    def __init__(
        self,
        node_id: str,
        cluster_members: list[str],
        storage: DiskStorage,
        rng: Any,
        snapshot_threshold: int = 50,
    ) -> None:
        self.node_id = str(node_id)
        self.storage = storage
        self.rng = rng
        self.snapshot_threshold = max(1, int(snapshot_threshold))
        self._initial_members = _sorted_members(cluster_members)

        # Durable Raft state.
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[dict[str, Any]] = []
        self.snapshot_index = 0
        self.snapshot_term = 0
        self.snapshot_data: dict[str, Any] = self._empty_snapshot(self._initial_members)
        self.commit_index = 0
        self.last_applied = 0
        self._initial_members_persisted = list(self._initial_members)

        # State machine and the committed configuration at last_applied.
        self.kv: dict[str, dict[str, Any]] = {}
        self.revision = 0
        self.leases: dict[str, dict[str, Any]] = {}
        self.dedup: dict[str, dict[str, Any]] = {}
        self.committed_members = list(self._initial_members)
        self.applied_joint = False
        self.joint_old: list[str] | None = None
        self.joint_new: list[str] | None = None
        self.joint_req_id: str | None = None
        self.joint_change: str | None = None

        # Volatile Raft state.
        self.role = "follower"
        self.leader_id: str | None = None
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.votes: set[str] = set()
        self.prevote_votes: set[str] = set()
        self.prevote_term: int | None = None
        self.forced_transfer_from: str | None = None
        self.forced_transfer_req_id: str | None = None

        # Relative timers.  None means that the first local clock sample has not
        # arrived, which is important when a simulator starts at a nonzero time.
        self._last_now: int | None = None
        self.election_elapsed = 0
        self.heartbeat_elapsed = 0
        self.since_leader_contact = 0
        self.election_timeout = self.rng.randint(150, 300)

        self.responses: list[tuple[str, dict[str, Any]]] = []
        self.pending: dict[str, dict[str, Any]] = {}
        self.transfer: dict[str, Any] | None = None
        self._stepdown_requested = False

        # These are leader-local timers, never state-machine state.
        self.lease_deadlines: dict[str, int] = {}
        self.expiry_pending: set[str] = set()
        self._lease_refresh_needed: set[str] = set()

        # Active configuration includes uncommitted config entries.  It is
        # reconstructed from the snapshot plus log after every log mutation.
        self.active_phase = "stable"
        self.active_old = list(self._initial_members)
        self.active_new = list(self._initial_members)
        self.active_members = list(self._initial_members)
        self.active_stable_members = list(self._initial_members)
        self.active_joint_index: int | None = None
        self.active_final_index: int | None = None

        data = self.storage.read()
        if data is not None:
            self._load_persistent(data)
        self._rebuild_active_config()
        if self.commit_index > self.last_applied:
            self._apply_committed()
        # Replaying committed entries can advance last_applied without a new
        # snapshot.  Persist that fact before any subsequent RPC is emitted.
        if data is not None:
            self._persist()

    # ------------------------------------------------------------------
    # Persistence and snapshot representation

    def _empty_snapshot(self, members: list[str]) -> dict[str, Any]:
        return {
            "kv": {},
            "revision": 0,
            "leases": {},
            "dedup": {},
            "members": sorted(members),
            "in_joint": False,
            "joint_old": None,
            "joint_new": None,
            "joint_req_id": None,
        }

    def _make_snapshot_data(self) -> dict[str, Any]:
        return {
            "kv": copy.deepcopy(self.kv),
            "revision": self.revision,
            "leases": {
                lid: {
                    "ttl_ms": int(v["ttl_ms"]),
                    "keys": sorted(v["keys"]),
                    "generation": int(v.get("generation", 0)),
                }
                for lid, v in self.leases.items()
            },
            "dedup": copy.deepcopy(self.dedup),
            "members": sorted(self.committed_members),
            "in_joint": bool(self.applied_joint),
            "joint_old": sorted(self.joint_old) if self.joint_old is not None else None,
            "joint_new": sorted(self.joint_new) if self.joint_new is not None else None,
            "joint_req_id": self.joint_req_id,
            "joint_change": self.joint_change,
        }

    def _persist(self) -> None:
        state = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": copy.deepcopy(self.log),
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "snapshot": copy.deepcopy(self.snapshot_data),
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "initial_members": list(self._initial_members_persisted),
            "members": sorted(self.committed_members),
            "applied_joint": bool(self.applied_joint),
            "joint_old": sorted(self.joint_old) if self.joint_old is not None else None,
            "joint_new": sorted(self.joint_new) if self.joint_new is not None else None,
            "joint_req_id": self.joint_req_id,
            "joint_change": self.joint_change,
        }
        self.storage.write(state)

    def _load_persistent(self, data: dict[str, Any]) -> None:
        self.current_term = int(data.get("current_term", 0))
        self.voted_for = data.get("voted_for")
        self.log = copy.deepcopy(data.get("log", []))
        self.snapshot_index = int(data.get("snapshot_index", 0))
        self.snapshot_term = int(data.get("snapshot_term", 0))
        self._initial_members_persisted = _sorted_members(
            data.get("initial_members", self._initial_members)
        )

        snap = data.get("snapshot")
        if isinstance(snap, dict):
            self.snapshot_data = copy.deepcopy(snap)
            self.kv = copy.deepcopy(snap.get("kv", {}))
            self.revision = int(snap.get("revision", 0))
            self.leases = {}
            for lid, value in snap.get("leases", {}).items():
                self.leases[str(lid)] = {
                    "ttl_ms": int(value.get("ttl_ms", 1)),
                    "keys": set(value.get("keys", [])),
                    "generation": int(value.get("generation", 0)),
                }
            self.dedup = copy.deepcopy(snap.get("dedup", {}))
            self.committed_members = _sorted_members(snap.get("members", self._initial_members_persisted))
            self.applied_joint = bool(snap.get("in_joint", False))
            self.joint_old = (
                _sorted_members(snap.get("joint_old")) if snap.get("joint_old") is not None else None
            )
            self.joint_new = (
                _sorted_members(snap.get("joint_new")) if snap.get("joint_new") is not None else None
            )
            self.joint_req_id = snap.get("joint_req_id")
            self.joint_change = snap.get("joint_change")
        else:
            # With no snapshot, all state machine entries are replayed from the
            # log.  The initial configuration is the base for active-config
            # reconstruction.
            self.snapshot_data = self._empty_snapshot(self._initial_members_persisted)
            self.kv = {}
            self.revision = 0
            self.leases = {}
            self.dedup = {}
            self.committed_members = list(self._initial_members_persisted)
            self.applied_joint = False
            self.joint_old = None
            self.joint_new = None
            self.joint_req_id = None
            self.joint_change = None

        self.commit_index = max(self.snapshot_index, int(data.get("commit_index", self.snapshot_index)))
        self.last_applied = self.snapshot_index
        # A persisted last_applied is a hint only; replaying to commit_index is
        # deterministic and also repairs a crash between apply and persistence.
        if int(data.get("last_applied", self.snapshot_index)) > self.commit_index:
            self.commit_index = int(data["last_applied"])

    # ------------------------------------------------------------------
    # Log and configuration helpers

    @property
    def last_log_index(self) -> int:
        return self.log[-1]["index"] if self.log else self.snapshot_index

    @property
    def last_log_term(self) -> int:
        return self.log[-1]["term"] if self.log else self.snapshot_term

    def _term_at(self, index: int) -> int | None:
        if index == 0:
            return 0
        if index == self.snapshot_index:
            return self.snapshot_term
        if index < self.snapshot_index or index > self.last_log_index:
            return None
        for entry in self.log:
            if entry["index"] == index:
                return int(entry["term"])
        return None

    def _entry_at(self, index: int) -> dict[str, Any] | None:
        if index <= self.snapshot_index:
            return None
        for entry in self.log:
            if entry["index"] == index:
                return entry
        return None

    def _rebuild_active_config(self) -> None:
        """Derive C_old,C_new from durable state and every retained entry."""
        snap = self.snapshot_data
        stable = _sorted_members(snap.get("members", self._initial_members_persisted))
        if snap.get("in_joint", False):
            phase = "joint"
            old = _sorted_members(snap.get("joint_old", stable))
            new = _sorted_members(snap.get("joint_new", stable))
            joint_idx: int | None = self.snapshot_index
        else:
            phase = "stable"
            old = list(stable)
            new = list(stable)
            joint_idx = None
        final_idx: int | None = None

        for entry in self.log:
            typ = entry.get("type")
            data = entry.get("data", {})
            if typ == "config_joint":
                phase = "joint"
                stable = _sorted_members(data.get("old_members", stable))
                old = _sorted_members(data.get("old_members", old))
                new = _sorted_members(data.get("new_members", new))
                joint_idx = int(entry["index"])
                final_idx = None
            elif typ == "config_final":
                # If there was no retained joint entry, the preceding stable
                # configuration is the best available old configuration.
                if phase != "joint":
                    old = list(stable)
                phase = "final"
                stable = _sorted_members(data.get("members", new))
                new = list(stable)
                final_idx = int(entry["index"])

        if phase == "final" and final_idx is not None and final_idx <= self.last_applied:
            # C_new is stable once its entry has been committed and applied;
            # retaining the word "final" would make all later config requests
            # look like a perpetual membership transition.
            phase = "stable"
            stable = list(new)
            old = list(new)
            joint_idx = None
        self.active_phase = phase
        self.active_old = old
        self.active_new = new
        self.active_stable_members = stable
        self.active_joint_index = joint_idx
        self.active_final_index = final_idx
        if phase == "joint":
            self.active_members = _sorted_members(set(old) | set(new))
        else:
            self.active_members = list(new if phase == "final" else stable)

    def _config_token(self) -> str:
        # ReadIndex RPCs carry this so a server cannot count a read
        # acknowledgment from a configuration it has not learned yet.
        phase = self.active_phase
        old = self.active_old
        new = self.active_new
        members = self.active_members
        if phase == "final" and self.active_final_index is not None and self.active_final_index <= self.commit_index:
            phase = "stable"
            old = list(new)
            members = list(new)
        return repr((phase, sorted(old), sorted(new), sorted(members)))

    def _config_sets(self, for_vote: bool = False) -> list[list[str]]:
        phase = self.active_phase
        if phase == "joint":
            return [list(self.active_old), list(self.active_new)]
        if phase == "final":
            # A final entry commits using C_new.  Until that entry is committed,
            # votes conservatively use both sides of the joint configuration.
            if for_vote and self.active_final_index is not None and self.active_final_index > self.commit_index:
                old = list(self.active_old)
                if old:
                    return [old, list(self.active_new)]
            return [list(self.active_new)]
        return [list(self.active_stable_members)]

    def _quorum(self, voters: set[str], for_vote: bool = False) -> bool:
        for members in self._config_sets(for_vote=for_vote):
            if not members:
                return False
            if len(voters.intersection(members)) < _majority(members):
                return False
        return True

    def _replication_quorum(self, index: int) -> bool:
        for members in self._config_sets(for_vote=False):
            count = 0
            for member in members:
                matched = self.match_index.get(member, 0)
                if member == self.node_id:
                    matched = max(matched, self.last_log_index)
                if matched >= index:
                    count += 1
            if count < _majority(members):
                return False
        return True

    def _current_term_committed(self) -> bool:
        if self.snapshot_index <= self.commit_index and self.snapshot_term == self.current_term:
            return True
        for entry in self.log:
            if entry["index"] <= self.commit_index and entry["term"] == self.current_term:
                return True
        return False

    def _config_chain_for_req(self, req_id: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        joint = None
        final = None
        for entry in self.log:
            if entry.get("req_id") != req_id:
                continue
            if entry.get("type") == "config_joint":
                joint = entry
                final = None
            elif entry.get("type") == "config_final":
                final = entry
        return joint, final

    def _config_in_progress(self, req_id: str | None = None) -> bool:
        if self.active_phase != "stable":
            if req_id is not None:
                joint, final = self._config_chain_for_req(req_id)
                if joint is not None or final is not None:
                    return False
                if (
                    self.active_phase == "joint"
                    and self.active_joint_index == self.snapshot_index
                    and self.snapshot_data.get("joint_req_id") == req_id
                ):
                    return False
            return True
        # A stable active configuration can still have a committed-but-not-
        # applied final entry only transiently; normally active_phase would be
        # final.  Check all uncommitted config entries as a defensive measure.
        for entry in self.log:
            if entry.get("type") in ("config_joint", "config_final") and entry["index"] > self.commit_index:
                if req_id is None or entry.get("req_id") != req_id:
                    return True
        return False

    # ------------------------------------------------------------------
    # Clock and outgoing RPC helpers

    def _advance_clock(self, now_ms: int) -> None:
        now_ms = int(now_ms)
        if self._last_now is None:
            self._last_now = now_ms
            self.election_elapsed = 0
            self.heartbeat_elapsed = 0
            # No leader has been heard yet, so this is not fresh contact.
            self.since_leader_contact = self.election_timeout
            return
        delta = now_ms - self._last_now
        if delta < 0:
            # A changed clock offset must not move a state machine backwards.
            delta = 0
        self._last_now = now_ms
        self.election_elapsed += delta
        self.heartbeat_elapsed += delta
        self.since_leader_contact += delta

    def _message(self, dst: str, kind: str, payload: dict[str, Any]) -> Message:
        return Message(self.node_id, dst, kind, copy.deepcopy(payload))

    def _rpc_peers(self) -> list[str]:
        peers = set(self.active_members) | set(self.committed_members) | set(self.next_index)
        peers.discard(self.node_id)
        return sorted(peers)

    def _new_election_timeout(self) -> None:
        self.election_timeout = self.rng.randint(150, 300)

    def _contact_leader(self, leader_id: str) -> None:
        self.leader_id = leader_id
        self.election_elapsed = 0
        self.since_leader_contact = 0

    # ------------------------------------------------------------------
    # Log mutation, commit, and state-machine application

    def _append_entry(self, typ: str, data: dict[str, Any], req_id: str | None = None) -> dict[str, Any]:
        entry = {
            "index": self.last_log_index + 1,
            "term": self.current_term,
            "type": typ,
            "data": copy.deepcopy(data),
            "req_id": req_id,
        }
        self.log.append(entry)
        self.match_index[self.node_id] = entry["index"]
        self.next_index[self.node_id] = entry["index"] + 1
        self._rebuild_active_config()
        # In particular, this persists a new log entry before any AppendEntries
        # RPC generated by the caller can be returned.
        self._persist()
        return entry

    def _truncate_from(self, index: int) -> None:
        if index <= self.snapshot_index:
            return
        self.log = [e for e in self.log if e["index"] < index]
        self._rebuild_active_config()
        self._persist()

    def _advance_commit(self) -> bool:
        if self.role != "leader":
            return False
        changed_any = False
        # The loop also handles a final C_new entry appended immediately after
        # a one-server (or already replicated) joint commit.
        while True:
            old_commit = self.commit_index
            for index in range(self.last_log_index, self.commit_index, -1):
                entry = self._entry_at(index)
                if entry is None or int(entry["term"]) != self.current_term:
                    continue
                if self._replication_quorum(index):
                    self.commit_index = index
                    break
            if self.commit_index == old_commit:
                break
            changed_any = True
            self._persist()
            self._apply_committed()
            self._maybe_append_final()
        return changed_any

    def _apply_committed(self) -> None:
        if self.commit_index <= self.last_applied:
            return
        target = self.commit_index
        changed = False
        while self.last_applied < target:
            index = self.last_applied + 1
            if index <= self.snapshot_index:
                self.last_applied = index
                continue
            entry = self._entry_at(index)
            if entry is None:
                # This can only be a malformed/partial disk blob.  Do not skip
                # state machine entries silently.
                break
            self._apply_entry(entry)
            self.last_applied = index
            changed = True
        if changed or self.commit_index != self.last_applied:
            self._persist()
        self._rebuild_active_config()
        self._arm_refreshed_leases()
        for record in list(self.pending.values()):
            if record.get("kind") == "get" and record.get("read_confirmed"):
                self._complete_read_if_ready(record)
        self._maybe_snapshot()

    def _apply_entry(self, entry: dict[str, Any]) -> None:
        typ = entry.get("type")
        data = entry.get("data", {})
        req_id = entry.get("req_id")

        if typ == "noop":
            return
        if typ == "config_joint":
            old = _sorted_members(data.get("old_members", self.committed_members))
            new = _sorted_members(data.get("new_members", old))
            self.committed_members = old
            self.applied_joint = True
            self.joint_old = old
            self.joint_new = new
            self.joint_req_id = req_id
            self.joint_change = data.get("change")
            # A duplicate final response may already exist, but the joint
            # configuration transition itself still has to be applied.
            if req_id is not None and req_id in self.dedup:
                self._complete_pending(req_id, copy.deepcopy(self.dedup[req_id]))
            return
        if typ == "config_final":
            new = _sorted_members(data.get("members", []))
            self.committed_members = new
            self.applied_joint = False
            self.joint_old = None
            self.joint_new = None
            self.joint_req_id = None
            self.joint_change = None
            if self.node_id not in new:
                self._stepdown_requested = True
            response = {"ok": True, "members": sorted(new)}
            if req_id is not None:
                if req_id in self.dedup:
                    response = copy.deepcopy(self.dedup[req_id])
                else:
                    self.dedup[req_id] = copy.deepcopy(response)
                self._complete_pending(req_id, response)
            return

        # Duplicate client commands do not execute their state machine operation
        # twice.  Configuration entries above are the exception because their
        # configuration transition must still be performed.
        if req_id is not None and req_id in self.dedup:
            self._complete_pending(req_id, copy.deepcopy(self.dedup[req_id]))
            return

        response: dict[str, Any] | None = None
        if typ == "put":
            response = self._apply_put(data)
        elif typ == "delete":
            response = self._apply_delete(data)
        elif typ == "cas":
            response = self._apply_cas(data)
        elif typ == "txn":
            response = self._apply_txn(data)
        elif typ == "lease_grant":
            response = self._apply_lease_grant(data)
        elif typ == "lease_keepalive":
            response = self._apply_lease_keepalive(data)
        elif typ == "lease_revoke":
            response = self._apply_lease_revoke(data)
        elif typ == "lease_expire":
            self._apply_lease_expire(data)
        else:
            response = {"ok": False, "error": "invalid_operation"}

        if req_id is not None and response is not None:
            self.dedup[req_id] = copy.deepcopy(response)
            self._complete_pending(req_id, response)

    def _complete_pending(self, req_id: str, response: dict[str, Any]) -> None:
        record = self.pending.get(req_id)
        if record is None or record.get("owner") != self.node_id:
            return
        self.pending.pop(req_id, None)
        self.responses.append((req_id, copy.deepcopy(response)))

    def _bump_revision(self) -> int:
        self.revision += 1
        return self.revision

    def _detach_key(self, key: str, lease_map: dict[str, dict[str, Any]] | None = None) -> None:
        target = self.leases if lease_map is None else lease_map
        old = self.kv.get(key)
        if old is not None and old.get("lease_id") is not None:
            lease = target.get(old["lease_id"])
            if lease is not None:
                lease["keys"].discard(key)

    def _apply_put(self, data: dict[str, Any]) -> dict[str, Any]:
        key = str(data["key"])
        lease_id = data.get("lease_id")
        if lease_id is not None and lease_id not in self.leases:
            return {"ok": False, "error": "lease_not_found"}
        self._detach_key(key)
        old = self.kv.get(key)
        version = 1 if old is None else int(old["version"]) + 1
        rev = self._bump_revision()
        self.kv[key] = {
            "value": copy.deepcopy(data.get("value")),
            "mod_revision": rev,
            "version": version,
            "lease_id": lease_id,
        }
        if lease_id is not None:
            self.leases[lease_id]["keys"].add(key)
        return {
            "ok": True,
            "value": copy.deepcopy(data.get("value")),
            "revision": rev,
            "mod_revision": rev,
            "version": version,
        }

    def _apply_delete(self, data: dict[str, Any]) -> dict[str, Any]:
        key = str(data["key"])
        old = self.kv.get(key)
        if old is None:
            return {"ok": True, "existed": False}
        self._detach_key(key)
        del self.kv[key]
        self._bump_revision()
        return {"ok": True, "existed": True}

    def _apply_cas(self, data: dict[str, Any]) -> dict[str, Any]:
        key = str(data["key"])
        old = self.kv.get(key)
        previous = copy.deepcopy(old["value"]) if old is not None else None
        if not _strict_eq(previous, data.get("expected")):
            return {"ok": True, "swapped": False, "previous": previous}
        # CAS retains an existing lease attachment; it has no lease_id argument.
        lease_id = old.get("lease_id") if old is not None else None
        version = 1 if old is None else int(old["version"]) + 1
        rev = self._bump_revision()
        self.kv[key] = {
            "value": copy.deepcopy(data.get("new")),
            "mod_revision": rev,
            "version": version,
            "lease_id": lease_id,
        }
        return {
            "ok": True,
            "swapped": True,
            "previous": previous,
            "revision": rev,
            "mod_revision": rev,
            "version": version,
        }

    def _current_for_compare(self, key: str) -> dict[str, Any]:
        item = self.kv.get(key)
        if item is None:
            return {"value": None, "exists": False, "version": 0, "mod_revision": 0}
        return {
            "value": item.get("value"),
            "exists": True,
            "version": int(item["version"]),
            "mod_revision": int(item["mod_revision"]),
        }

    def _compare_txn(self, compares: list[dict[str, Any]]) -> bool:
        if not isinstance(compares, list):
            return False
        for comparison in compares:
            if not isinstance(comparison, dict) or "key" not in comparison:
                return False
            target = comparison.get("target", "value")
            if target not in ("value", "exists", "version", "mod_revision"):
                return False
            key = str(comparison["key"])
            current = self._current_for_compare(key)[target]
            expected = comparison.get("value")
            op = comparison.get("op", "=")
            if op == "=":
                if not _strict_eq(current, expected):
                    return False
            elif op == "!=":
                if _strict_eq(current, expected):
                    return False
            elif op in ("<", "<=", ">", ">="):
                if not _ordered_compare(current, expected, op):
                    return False
            else:
                return False
        return True

    def _apply_txn(self, data: dict[str, Any]) -> dict[str, Any]:
        compares = data.get("compare", []) or []
        if not isinstance(compares, list):
            return {"ok": False, "error": "invalid_operation"}
        for comparison in compares:
            if not isinstance(comparison, dict) or "key" not in comparison:
                return {"ok": False, "error": "invalid_operation"}
            if comparison.get("target", "value") not in ("value", "exists", "version", "mod_revision"):
                return {"ok": False, "error": "invalid_operation"}
            if comparison.get("op", "=") not in ("=", "!=", "<", "<=", ">", ">="):
                return {"ok": False, "error": "invalid_operation"}
        succeeded = self._compare_txn(compares)
        branch = data.get("success" if succeeded else "failure", []) or []
        if not isinstance(branch, list):
            return {"ok": False, "error": "invalid_operation"}
        for sub in branch:
            if not isinstance(sub, dict) or sub.get("type") not in ("put", "delete", "get") or "key" not in sub:
                return {"ok": False, "error": "invalid_operation"}

        # Validate every lease reference before changing even a working copy.
        for sub in branch:
            if sub.get("type") == "put":
                lid = sub.get("lease_id")
                if lid is not None and lid not in self.leases:
                    return {"ok": False, "error": "lease_not_found"}

        kv_work = copy.deepcopy(self.kv)
        leases_work = {
            lid: {
                "ttl_ms": int(v["ttl_ms"]),
                "keys": set(v["keys"]),
                "generation": int(v.get("generation", 0)),
            }
            for lid, v in self.leases.items()
        }
        responses: list[dict[str, Any]] = []
        mutated = False
        provisional_rev = self.revision + 1

        def work_current(key: str) -> dict[str, Any] | None:
            return kv_work.get(key)

        for sub in branch:
            typ = sub.get("type")
            if typ == "get":
                key = str(sub["key"])
                item = work_current(key)
                found = item is not None
                resp: dict[str, Any] = {
                    "ok": True,
                    "found": found,
                    "value": copy.deepcopy(item.get("value")) if found else None,
                }
                if found:
                    resp.update({
                        "revision": provisional_rev if mutated else self.revision,
                        "mod_revision": int(item["mod_revision"]),
                        "version": int(item["version"]),
                    })
                else:
                    resp["revision"] = provisional_rev if mutated else self.revision
                responses.append(resp)
            elif typ == "put":
                key = str(sub["key"])
                lid = sub.get("lease_id")
                if lid is not None and lid not in leases_work:
                    # The prevalidation above normally catches this; retain the
                    # check for multiple operations in the same branch.
                    return {"ok": False, "error": "lease_not_found"}
                old = work_current(key)
                old_lid = old.get("lease_id") if old is not None else None
                if old_lid is not None and old_lid in leases_work:
                    leases_work[old_lid]["keys"].discard(key)
                version = 1 if old is None else int(old["version"]) + 1
                kv_work[key] = {
                    "value": copy.deepcopy(sub.get("value")),
                    "mod_revision": provisional_rev,
                    "version": version,
                    "lease_id": lid,
                }
                if lid is not None:
                    leases_work[lid]["keys"].add(key)
                mutated = True
                responses.append({
                    "ok": True,
                    "value": copy.deepcopy(sub.get("value")),
                    "revision": provisional_rev,
                    "mod_revision": provisional_rev,
                    "version": version,
                })
            elif typ == "delete":
                key = str(sub["key"])
                old = work_current(key)
                if old is None:
                    responses.append({"ok": True, "existed": False})
                else:
                    old_lid = old.get("lease_id")
                    if old_lid is not None and old_lid in leases_work:
                        leases_work[old_lid]["keys"].discard(key)
                    del kv_work[key]
                    mutated = True
                    responses.append({"ok": True, "existed": True})
            else:
                return {"ok": False, "error": "invalid_operation"}

        if mutated:
            self.revision = provisional_rev
            # All keys changed by this one transaction have the same global
            # revision.  Correct provisional values if a get preceded a write.
            touched = {str(sub["key"]) for sub in branch if sub.get("type") in ("put", "delete")}
            for key in touched:
                if key in kv_work:
                    # A key deleted and recreated in the same branch already has
                    # the provisional revision; an untouched key is excluded.
                    kv_work[key]["mod_revision"] = provisional_rev
            self.kv = kv_work
            self.leases = leases_work
        # If there was no mutation, working copies are discarded.
        return {"ok": True, "succeeded": bool(succeeded), "responses": responses}

    def _apply_lease_grant(self, data: dict[str, Any]) -> dict[str, Any]:
        lid = str(data["lease_id"])
        ttl = data.get("ttl_ms")
        if isinstance(ttl, bool) or not isinstance(ttl, int) or ttl <= 0:
            return {"ok": False, "error": "invalid_ttl"}
        if lid in self.leases:
            return {"ok": False, "error": "lease_exists"}
        self.leases[lid] = {"ttl_ms": ttl, "keys": set(), "generation": 0}
        self._lease_refresh_needed.add(lid)
        return {"ok": True, "lease_id": lid, "ttl_ms": ttl}

    def _apply_lease_keepalive(self, data: dict[str, Any]) -> dict[str, Any]:
        lid = str(data["lease_id"])
        if lid not in self.leases:
            return {"ok": False, "error": "lease_not_found"}
        self.leases[lid]["generation"] = int(self.leases[lid].get("generation", 0)) + 1
        self._lease_refresh_needed.add(lid)
        self.expiry_pending.discard(lid)
        return {"ok": True, "lease_id": lid, "ttl_ms": int(self.leases[lid]["ttl_ms"])}

    def _apply_lease_revoke(self, data: dict[str, Any]) -> dict[str, Any]:
        lid = str(data["lease_id"])
        if lid not in self.leases:
            return {"ok": True, "revoked": False, "deleted_keys": []}
        keys = sorted(self.leases[lid]["keys"])
        for key in keys:
            if key in self.kv and self.kv[key].get("lease_id") == lid:
                del self.kv[key]
        del self.leases[lid]
        self.lease_deadlines.pop(lid, None)
        self.expiry_pending.discard(lid)
        if keys:
            self._bump_revision()
        return {"ok": True, "revoked": True, "deleted_keys": keys}

    def _apply_lease_expire(self, data: dict[str, Any]) -> None:
        lid = str(data["lease_id"])
        if lid not in self.leases:
            self.expiry_pending.discard(lid)
            return
        if int(data.get("generation", 0)) != int(self.leases[lid].get("generation", 0)):
            # A keepalive earlier in the log refreshed this lease incarnation.
            self.expiry_pending.discard(lid)
            return
        keys = sorted(self.leases[lid]["keys"])
        deleted = False
        for key in keys:
            if key in self.kv and self.kv[key].get("lease_id") == lid:
                del self.kv[key]
                deleted = True
        del self.leases[lid]
        self.lease_deadlines.pop(lid, None)
        self.expiry_pending.discard(lid)
        if deleted:
            self._bump_revision()

    def _arm_refreshed_leases(self) -> None:
        if self.role != "leader" or self._last_now is None:
            self._lease_refresh_needed.clear()
            return
        now = self._last_now
        for lid in list(self._lease_refresh_needed):
            if lid in self.leases:
                self.lease_deadlines[lid] = now + int(self.leases[lid]["ttl_ms"])
                self.expiry_pending.discard(lid)
        self._lease_refresh_needed.clear()

    def _arm_all_leases(self, now_ms: int) -> None:
        self.lease_deadlines = {
            lid: int(now_ms) + int(value["ttl_ms"])
            for lid, value in self.leases.items()
        }
        self.expiry_pending.clear()
        self._lease_refresh_needed.clear()

    def _maybe_snapshot(self) -> None:
        if self.last_applied <= self.snapshot_index:
            return
        if self.last_applied - self.snapshot_index < self.snapshot_threshold:
            return
        index = self.last_applied
        term = self._term_at(index) or self.snapshot_term
        self.snapshot_data = self._make_snapshot_data()
        self.snapshot_index = index
        self.snapshot_term = term
        self.log = [e for e in self.log if e["index"] > index]
        self._rebuild_active_config()
        self._persist()

    # ------------------------------------------------------------------
    # Configuration request and joint-consensus progress

    def _maybe_append_final(self) -> list[Message]:
        if self.role != "leader" or self.active_phase != "joint":
            return []
        joint_idx = self.active_joint_index
        if joint_idx is None or joint_idx > self.commit_index:
            return []
        joint = self._entry_at(joint_idx)
        if joint is None:
            if joint_idx != self.snapshot_index or not self.snapshot_data.get("in_joint"):
                return []
            data = {
                "old_members": self.snapshot_data.get("joint_old", []),
                "new_members": self.snapshot_data.get("joint_new", []),
                "change": self.snapshot_data.get("joint_change") or "config_set",
            }
            req_id = self.snapshot_data.get("joint_req_id")
        else:
            data = joint.get("data", {})
            req_id = joint.get("req_id")
        new = _sorted_members(data.get("new_members", []))
        if not new:
            return []
        final_data = {
            "members": new,
            "old_members": _sorted_members(data.get("old_members", [])),
            "change": data.get("change", "config_set"),
        }
        entry = self._append_entry("config_final", final_data, req_id)
        # New members must catch up from the beginning, not be considered
        # caught up merely because they were absent when the leader started.
        for member in new:
            if member != self.node_id and member not in self.next_index:
                self.next_index[member] = 1
                self.match_index[member] = 0
        # The caller sends AppendEntries after commit advancement.  Keeping
        # RPC generation out of this helper prevents losing the final-entry
        # messages when a joint entry commits inside _advance_commit().
        return []

    def _config_request(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        typ = op["type"]
        old = list(self.committed_members)
        no_op_response = None
        if typ == "config_add":
            node = op.get("node_id")
            if not isinstance(node, str) or not node:
                return {"ok": False, "error": "invalid_target"}, []
            new = _sorted_members(set(old) | {node})
            if node in old:
                no_op_response = {"ok": True, "members": sorted(old)}
        elif typ == "config_remove":
            node = op.get("node_id")
            if not isinstance(node, str) or not node:
                return {"ok": False, "error": "invalid_target"}, []
            if node not in old:
                no_op_response = {"ok": True, "members": sorted(old)}
            else:
                new = _sorted_members(set(old) - {node})
                if not new:
                    return {"ok": False, "error": "cannot_remove_last"}, []
        else:
            raw = op.get("members")
            if not isinstance(raw, list):
                return {"ok": False, "error": "invalid_members"}, []
            if not raw:
                return {"ok": False, "error": "cannot_remove_last"}, []
            if any(not isinstance(x, str) or not x for x in raw):
                return {"ok": False, "error": "invalid_members"}, []
            new = _sorted_members(raw)
            if not new:
                return {"ok": False, "error": "cannot_remove_last"}, []
            if new == old:
                no_op_response = {"ok": True, "members": sorted(old)}

        # A retry belongs to an existing transition and must be allowed to
        # finish it, even while that transition is still uncommitted.
        joint, final = self._config_chain_for_req(req_id)
        if final is not None:
            self.pending[req_id] = {"kind": "config", "owner": self.node_id, "op": copy.deepcopy(op)}
            self._advance_commit()
            return None, self._send_append_all()
        if joint is not None:
            self.pending[req_id] = {"kind": "config", "owner": self.node_id, "op": copy.deepcopy(op)}
            if joint["index"] <= self.commit_index:
                self._maybe_append_final()
            self._advance_commit()
            return None, self._send_append_all()
        if self.active_phase == "joint" and self.active_joint_index == self.snapshot_index and self.snapshot_data.get("joint_req_id") == req_id:
            self.pending[req_id] = {"kind": "config", "owner": self.node_id, "op": copy.deepcopy(op)}
            self._maybe_append_final()
            self._advance_commit()
            return None, self._send_append_all()

        if self._config_in_progress():
            return {"ok": False, "error": "config_in_progress"}, []
        if typ == "config_set" and not self._current_term_committed():
            return {"ok": False, "error": "config_in_progress"}, []
        if no_op_response is not None:
            self.dedup[req_id] = no_op_response
            self._persist()
            return no_op_response, []

        data = {
            "old_members": sorted(old),
            "new_members": sorted(new),
            "change": typ,
        }
        self._append_entry("config_joint", data, req_id)
        self.pending[req_id] = {"kind": "config", "owner": self.node_id, "op": copy.deepcopy(op)}
        for member in new:
            if member != self.node_id and member not in self.next_index:
                self.next_index[member] = 1
                self.match_index[member] = 0
        msgs = self._send_append_all()
        if self._advance_commit():
            msgs.extend(self._send_append_all())
        if self._stepdown_requested:
            msgs.extend(self._send_append_all())
        return None, msgs

    # ------------------------------------------------------------------
    # Leader replication and ReadIndex

    def _send_append_to(self, peer: str) -> list[Message]:
        if self.role != "leader":
            return []
        next_i = self.next_index.get(peer, self.last_log_index + 1)
        if next_i <= self.snapshot_index and self.snapshot_index > 0:
            payload = {
                "term": self.current_term,
                "leader_id": self.node_id,
                "last_included_index": self.snapshot_index,
                "last_included_term": self.snapshot_term,
                "state": copy.deepcopy(self.snapshot_data),
            }
            return [self._message(peer, "InstallSnapshot", payload)]
        prev = next_i - 1
        prev_term = self._term_at(prev)
        if prev_term is None:
            # Ask for a snapshot if the follower is older than our snapshot;
            # otherwise back up and let the normal consistency check handle it.
            if prev < self.snapshot_index and self.snapshot_index > 0:
                payload = {
                    "term": self.current_term,
                    "leader_id": self.node_id,
                    "last_included_index": self.snapshot_index,
                    "last_included_term": self.snapshot_term,
                    "state": copy.deepcopy(self.snapshot_data),
                }
                return [self._message(peer, "InstallSnapshot", payload)]
            self.next_index[peer] = max(1, prev)
            return []
        entries = [copy.deepcopy(e) for e in self.log if e["index"] >= next_i]
        if not entries and next_i <= self.last_log_index:
            next_i = self.last_log_index + 1
            prev = self.last_log_index
            prev_term = self.last_log_term
            entries = []
        payload = {
            "term": self.current_term,
            "leader_id": self.node_id,
            "prev_log_index": prev,
            "prev_log_term": prev_term,
            "entries": entries,
            "leader_commit": self.commit_index,
        }
        return [self._message(peer, "AppendEntries", payload)]

    def _send_append_all(self) -> list[Message]:
        msgs: list[Message] = []
        for peer in self._rpc_peers():
            msgs.extend(self._send_append_to(peer))
        return msgs

    def _send_read_round(self, record: dict[str, Any]) -> list[Message]:
        if self.role != "leader" or record.get("read_confirmed"):
            return []
        record["read_index"] = self.commit_index
        record["read_votes"] = {self.node_id}
        record["read_confirmed"] = self._quorum(record["read_votes"], for_vote=True)
        if record["read_confirmed"]:
            self._complete_read_if_ready(record)
            return []
        payload = {
            "term": self.current_term, "leader_id": self.node_id,
            "index": record["read_index"], "config_token": self._config_token(),
        }
        return [self._message(peer, "ReadIndex", payload) for peer in self._rpc_peers()]

    def _complete_read_if_ready(self, record: dict[str, Any]) -> None:
        req_id = record.get("req_id")
        if req_id is None or req_id not in self.pending:
            return
        if not record.get("read_confirmed"):
            return
        index = int(record.get("read_index", 0))
        if self.commit_index < index or self.last_applied < index:
            return
        key = str(record["op"]["key"])
        item = self.kv.get(key)
        found = item is not None
        response: dict[str, Any] = {
            "ok": True,
            "found": found,
            "value": copy.deepcopy(item.get("value")) if found else None,
            "revision": self.revision,
        }
        if found:
            response["mod_revision"] = int(item["mod_revision"])
            response["version"] = int(item["version"])
        self.dedup[req_id] = copy.deepcopy(response)
        self._complete_pending(req_id, response)
        self._persist()

    # ------------------------------------------------------------------
    # Elections

    def _start_prevote(self, now_ms: int) -> list[Message]:
        if self.role == "leader":
            return []
        if self.node_id not in self.active_members:
            self.role = "follower"
            return []
        self.role = "candidate"
        self.leader_id = None
        self.prevote_term = self.current_term + 1
        self.prevote_votes = {self.node_id}
        self.election_elapsed = 0
        self._new_election_timeout()
        payload = {
            "term": self.prevote_term,
            "prevote_term": self.prevote_term,
            "candidate_id": self.node_id,
            "last_log_index": self.last_log_index,
            "last_log_term": self.last_log_term,
            "force": False,
            "config_token": self._config_token(),
        }
        msgs = [self._message(peer, "PreVoteRequest", payload) for peer in self._rpc_peers()]
        if self._quorum(self.prevote_votes, for_vote=True):
            msgs.extend(self._start_election(now_ms, force=False))
        return msgs

    def _start_election(self, now_ms: int, force: bool = False, transfer_from: str | None = None, transfer_req_id: str | None = None) -> list[Message]:
        if self.node_id not in self.active_members:
            self.role = "follower"
            return []
        self.current_term += 1
        self.voted_for = self.node_id
        self.role = "candidate"
        self.leader_id = None
        self.votes = {self.node_id}
        self.prevote_term = None
        self.prevote_votes = set()
        self.forced_transfer_from = transfer_from if force else None
        self.forced_transfer_req_id = transfer_req_id if force else None
        self.election_elapsed = 0
        self._new_election_timeout()
        # Persist term and vote before the first RequestVote RPC.
        self._persist()
        payload = {
            "term": self.current_term,
            "candidate_id": self.node_id,
            "last_log_index": self.last_log_index,
            "last_log_term": self.last_log_term,
            "force": bool(force),
            "transfer_from": transfer_from,
            "transfer_req_id": self.forced_transfer_req_id,
            "config_token": self._config_token(),
        }
        msgs = [self._message(peer, "RequestVote", payload) for peer in self._rpc_peers()]
        if self.node_id in self.active_members and self._quorum(self.votes, for_vote=True):
            msgs.extend(self._become_leader(now_ms))
        return msgs

    def _become_leader(self, now_ms: int) -> list[Message]:
        self.role = "leader"
        self.leader_id = self.node_id
        self.votes = set()
        self.election_elapsed = 0
        self.heartbeat_elapsed = 0
        self._stepdown_requested = False
        self.next_index = {}
        self.match_index = {}
        for peer in self._rpc_peers():
            self.next_index[peer] = self.last_log_index + 1
            self.match_index[peer] = 0
        self.match_index[self.node_id] = self.last_log_index
        self.next_index[self.node_id] = self.last_log_index + 1
        self._arm_all_leases(now_ms)
        entry = self._append_entry("noop", {})
        self.match_index[self.node_id] = entry["index"]
        msgs = self._send_append_all()
        if self._advance_commit():
            msgs.extend(self._send_append_all())
        if self.forced_transfer_from is not None:
            old = self.forced_transfer_from
            payload = {
                "term": self.current_term,
                "new_leader": self.node_id,
                "transfer_from": old,
                "transfer_req_id": self.forced_transfer_req_id,
            }
            msgs.append(self._message(old, "TransferAck", payload))
            self.forced_transfer_from = None
            self.forced_transfer_req_id = None
        return msgs

    def _step_down(self, leader_id: str | None = None) -> None:
        if self.role == "leader":
            self.role = "follower"
        elif self.role == "candidate":
            self.role = "follower"
        self.leader_id = leader_id
        self.votes = set()
        self.prevote_votes = set()
        self.prevote_term = None
        self.forced_transfer_from = None
        self.forced_transfer_req_id = None
        # Once TimeoutNow has reached the transfer, retain only that transfer
        # request while its TransferAck is in flight.  Other pending requests
        # are failed immediately.  Without this preservation the old leader
        # could never report a successful handoff after stepping down.
        preserved_transfer = self.transfer if self.transfer and self.transfer.get("handoff") else None
        if preserved_transfer is None:
            self.transfer = None
        self._stepdown_requested = False
        self.election_elapsed = 0
        self._new_election_timeout()
        hint = self.leader_id
        for req_id in list(self.pending):
            record = self.pending.get(req_id)
            if preserved_transfer is not None and req_id == preserved_transfer.get("req_id"):
                continue
            self.pending.pop(req_id, None)
            self.responses.append((req_id, {
                "ok": False,
                "error": "not_leader",
                "leader_hint": hint,
            }))
        self.lease_deadlines = {}
        self.expiry_pending.clear()

    # ------------------------------------------------------------------
    # RPC handlers

    def _handle_prevote_request(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        granted = False
        if term > self.current_term:
            up_to_date = (
                int(p.get("last_log_term", 0)) > self.last_log_term
                or (
                    int(p.get("last_log_term", 0)) == self.last_log_term
                    and int(p.get("last_log_index", 0)) >= self.last_log_index
                )
            )
            fresh_contact = self.since_leader_contact < min(150, self.election_timeout)
            # Dual-quorum counting below supplies the joint-safety rule.  Do
            # not reject votes merely because the voter has not yet received
            # an uncommitted config entry; that would deadlock recovery after
            # the original leader crashes.
            granted = up_to_date and (not fresh_contact or bool(p.get("force", False)))
        if self.node_id not in self.active_members:
            granted = False
        response = {
            "term": self.current_term,
            "prevote_term": int(p.get("prevote_term", term)),
            "vote_granted": bool(granted),
        }
        return [self._message(msg.src, "PreVoteResponse", response)]

    def _handle_request_vote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [self._message(msg.src, "RequestVoteResp", {
                "term": self.current_term, "vote_granted": False,
            })]
        forced_handoff = (
            term > self.current_term
            and p.get("force", False)
            and self.transfer is not None
            and self.transfer.get("target") == msg.src
            and self.pending.get(self.transfer.get("req_id")) is not None
            and (p.get("transfer_req_id") is None or p.get("transfer_req_id") == self.transfer.get("req_id"))
        )
        if term > self.current_term:
            if forced_handoff:
                # Do not report success merely because a vote request arrived;
                # wait for TransferAck from the newly elected target.
                self.transfer["handoff"] = True
            # Step down through the common path so every other unconfirmed
            # client request is failed promptly.
            self._step_down(None)
            self.current_term = term
            self.voted_for = None
        up_to_date = (
            int(p.get("last_log_term", 0)) > self.last_log_term
            or (
                int(p.get("last_log_term", 0)) == self.last_log_term
                and int(p.get("last_log_index", 0)) >= self.last_log_index
            )
        )
        can_vote = self.voted_for is None or self.voted_for == msg.src
        granted = bool(up_to_date and can_vote and self.node_id in self.active_members)
        if granted:
            self.voted_for = msg.src
            self.role = "follower"
            self.election_elapsed = 0
        self._persist()
        return [self._message(msg.src, "RequestVoteResp", {
            "term": self.current_term, "vote_granted": bool(granted),
        })]

    def _handle_append_entries(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [self._message(msg.src, "AppendEntriesResp", {
                "term": self.current_term, "success": False,
                "last_log_index": self.last_log_index, "snapshot_index": self.snapshot_index,
            })]
        if term > self.current_term or self.role != "follower" or self.pending:
            self._step_down(msg.src)
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = "follower"
        self._contact_leader(msg.src)

        prev = int(p.get("prev_log_index", 0))
        prev_term = int(p.get("prev_log_term", 0))
        incoming = copy.deepcopy(p.get("entries", []) or [])
        success = True
        if prev < self.snapshot_index:
            success = False
        elif prev == self.snapshot_index:
            if self.snapshot_term != prev_term:
                success = False
        elif prev > self.last_log_index or self._term_at(prev) != prev_term:
            success = False

        changed = False
        if success and incoming:
            # Reject malformed non-contiguous batches rather than creating a
            # hole in the log.
            expected = prev + 1
            for entry in incoming:
                if int(entry.get("index", expected)) != expected:
                    success = False
                    break
                expected += 1
            if success:
                # Never repair a conflicting suffix by deleting committed
                # state.  Valid Raft leaders never do this; rejecting the batch
                # is the safe response for a malformed/stale one.
                for entry in incoming:
                    idx = int(entry["index"])
                    existing = self._entry_at(idx) if idx > self.snapshot_index else None
                    if idx <= self.commit_index and existing is not None and int(existing["term"]) != int(entry["term"]):
                        success = False
                        break
            if success:
                for entry in incoming:
                    idx = int(entry["index"])
                    if idx <= self.snapshot_index:
                        continue
                    existing = self._entry_at(idx)
                    if existing is not None:
                        if int(existing["term"]) != int(entry["term"]):
                            self._truncate_from(idx)
                            changed = True
                            existing = None
                    if existing is None:
                        self.log.append(copy.deepcopy(entry))
                        self.log.sort(key=lambda e: e["index"])
                        changed = True
        if not success:
            response = {
                "term": self.current_term,
                "success": False,
                "last_log_index": self.last_log_index,
                "snapshot_index": self.snapshot_index,
            }
            if changed or term > 0:
                self._persist()
            return [self._message(msg.src, "AppendEntriesResp", response)]

        match = prev
        if incoming:
            match = int(incoming[-1]["index"])
        leader_commit = int(p.get("leader_commit", 0))
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, self.last_log_index)
            self._apply_committed()
            changed = True
        self._rebuild_active_config()
        # This persist is before AppendEntriesResp(success=True), including when
        # the log or durable commit state changed above.
        self._persist()
        return [self._message(msg.src, "AppendEntriesResp", {
            "term": self.current_term,
            "success": True,
            "match_index": match,
            "last_log_index": self.last_log_index,
            "snapshot_index": self.snapshot_index,
        })]

    def _handle_append_response(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term > self.current_term:
            self._step_down(msg.src)
            self.current_term = term
            self.voted_for = None
            self._persist()
            return []
        if self.role != "leader" or term != self.current_term:
            return []
        if not p.get("success", False):
            peer = msg.src
            next_i = self.next_index.get(peer, self.last_log_index + 1)
            snapshot_at = int(p.get("snapshot_index", 0))
            if snapshot_at > 0 and next_i <= snapshot_at:
                if snapshot_at > self.last_log_index:
                    # The follower has a committed snapshot beyond this
                    # leader's log; this leader is stale and must not keep
                    # trying to replicate from an older prefix.
                    self._step_down(msg.src)
                    return []
                if snapshot_at >= self.snapshot_index:
                    # The follower's snapshot is newer than ours, but our log
                    # still contains that point.  Resume immediately after it
                    # instead of repeatedly sending the same old AppendEntries.
                    self.next_index[peer] = snapshot_at + 1
                    return self._send_append_to(peer)
                return self._send_append_to(peer)
            follower_last = int(p.get("last_log_index", 0))
            if follower_last < next_i - 1:
                next_i = follower_last + 1
            self.next_index[peer] = max(1, next_i - 1)
            return self._send_append_to(peer)
        peer = msg.src
        match = int(p.get("match_index", 0))
        self.match_index[peer] = max(self.match_index.get(peer, 0), match)
        self.next_index[peer] = self.match_index[peer] + 1
        changed = self._advance_commit()
        msgs: list[Message] = []
        if changed:
            msgs.extend(self._send_append_all())
        if self._stepdown_requested:
            msgs.extend(self._send_append_all())
        return msgs

    def _handle_install_snapshot(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [self._message(msg.src, "InstallSnapshotResp", {
                "term": self.current_term, "success": False,
                "match_index": self.snapshot_index,
            })]
        if term > self.current_term or self.role != "follower" or self.pending:
            self._step_down(msg.src)
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = "follower"
        self._contact_leader(msg.src)
        index = int(p.get("last_included_index", 0))
        snap_term = int(p.get("last_included_term", 0))
        if index <= self.commit_index:
            # Our committed state is at least as new.  The leader will send
            # subsequent AppendEntries for any missing suffix.
            self._persist()
            return [self._message(msg.src, "InstallSnapshotResp", {
                "term": self.current_term, "success": True, "match_index": index,
            })]
        state = copy.deepcopy(p.get("state", {}))
        self.snapshot_index = index
        self.snapshot_term = snap_term
        self.snapshot_data = state
        self.kv = copy.deepcopy(state.get("kv", {}))
        self.revision = int(state.get("revision", 0))
        self.leases = {}
        for lid, value in state.get("leases", {}).items():
            self.leases[str(lid)] = {
                "ttl_ms": int(value.get("ttl_ms", 1)),
                "keys": set(value.get("keys", [])),
                "generation": int(value.get("generation", 0)),
            }
        self.dedup = copy.deepcopy(state.get("dedup", {}))
        self.committed_members = _sorted_members(state.get("members", self.committed_members))
        self.applied_joint = bool(state.get("in_joint", False))
        self.joint_old = _sorted_members(state.get("joint_old")) if state.get("joint_old") is not None else None
        self.joint_new = _sorted_members(state.get("joint_new")) if state.get("joint_new") is not None else None
        self.joint_req_id = state.get("joint_req_id")
        self.joint_change = state.get("joint_change")
        self.log = []
        self.commit_index = max(self.commit_index, index)
        self.last_applied = index
        self._rebuild_active_config()
        # Snapshot installation is durable before the success response.
        self._persist()
        return [self._message(msg.src, "InstallSnapshotResp", {
            "term": self.current_term, "success": True, "match_index": index,
        })]

    def _handle_install_response(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term > self.current_term:
            self._step_down(msg.src)
            self.current_term = term
            self.voted_for = None
            self._persist()
            return []
        if self.role != "leader" or term != self.current_term or not p.get("success", False):
            return []
        peer = msg.src
        match = int(p.get("match_index", self.snapshot_index))
        self.match_index[peer] = max(self.match_index.get(peer, 0), match)
        self.next_index[peer] = match + 1
        changed = self._advance_commit()
        msgs = self._send_append_all() if changed else []
        return msgs

    def _handle_read_index(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [self._message(msg.src, "ReadIndexResp", {
                "term": self.current_term, "success": False, "index": int(p.get("index", 0)),
            })]
        if term > self.current_term or self.role != "follower" or self.pending:
            self._step_down(msg.src)
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = "follower"
        self._contact_leader(msg.src)
        self._persist()
        token_ok = p.get("config_token") is None or p.get("config_token") == self._config_token()
        return [self._message(msg.src, "ReadIndexResp", {
            "term": self.current_term, "success": bool(token_ok), "index": int(p.get("index", 0)),
        })]

    def _handle_read_response(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term > self.current_term:
            self._step_down(msg.src)
            self.current_term = term
            self.voted_for = None
            self._persist()
            return []
        if self.role != "leader" or term != self.current_term or not p.get("success", False):
            return []
        index = int(p.get("index", 0))
        for req_id, record in list(self.pending.items()):
            if record.get("kind") != "get" or int(record.get("read_index", -1)) != index:
                continue
            votes = record.setdefault("read_votes", {self.node_id})
            votes.add(msg.src)
            if self._quorum(votes, for_vote=True):
                record["read_confirmed"] = True
                self._complete_read_if_ready(record)
        return []

    # ------------------------------------------------------------------
    # Public interface

    def _propose_due_leases(self, now_ms: int) -> list[Message]:
        if self.role != "leader":
            return []
        msgs: list[Message] = []
        now = self._last_now if self._last_now is not None else int(now_ms)
        for lid, deadline in list(self.lease_deadlines.items()):
            if lid not in self.leases:
                self.lease_deadlines.pop(lid, None)
                self.expiry_pending.discard(lid)
                continue
            if now >= deadline and lid not in self.expiry_pending:
                self.expiry_pending.add(lid)
                self._append_entry("lease_expire", {
                    "lease_id": lid,
                    "generation": int(self.leases[lid].get("generation", 0)),
                })
                msgs.extend(self._send_append_all())
                if self._advance_commit():
                    msgs.extend(self._send_append_all())
        return msgs

    def on_tick(self, now_ms: int) -> list[Message]:
        self._advance_clock(now_ms)
        if self.role != "leader" and self.transfer is not None:
            transfer = self.transfer
            if int(self._last_now) - int(transfer["start"]) >= 700:
                req_id = transfer["req_id"]
                self.pending.pop(req_id, None)
                self.responses.append((req_id, {"ok": False, "error": "transfer_timeout"}))
                self.transfer = None
            else:
                # Do not campaign the old leader while its handoff is in flight.
                return []
        if self.role == "leader":
            msgs: list[Message] = []
            if self._stepdown_requested:
                # Propagate the final commit before relinquishing leadership.
                msgs.extend(self._send_append_all())
                self._step_down(None)
                return msgs
            if self.heartbeat_elapsed >= 50:
                msgs.extend(self._send_append_all())
                self.heartbeat_elapsed = 0
            # Retry unconfirmed ReadIndex rounds on the heartbeat cadence.
            if self.heartbeat_elapsed == 0:
                for record in list(self.pending.values()):
                    if record.get("kind") == "get" and not record.get("read_confirmed"):
                        msgs.extend(self._send_read_round(record))
            msgs.extend(self._propose_due_leases(now_ms))
            now = self._last_now if self._last_now is not None else int(now_ms)
            if self.transfer is not None:
                transfer = self.transfer
                target = transfer["target"]
                if now - int(transfer["start"]) >= 700:
                    req_id = transfer["req_id"]
                    response = {"ok": False, "error": "transfer_timeout"}
                    self.pending.pop(req_id, None)
                    self.responses.append((req_id, response))
                    self.transfer = None
                elif not transfer.get("timeout_sent") and self.match_index.get(target, 0) >= self.last_log_index:
                    transfer["timeout_sent"] = True
                    payload = {
                        "term": self.current_term,
                        "target": target,
                        "transfer_from": self.node_id,
                        "transfer_req_id": transfer["req_id"],
                    }
                    msgs.append(self._message(target, "TimeoutNow", payload))
            return msgs

        if self.election_elapsed >= self.election_timeout:
            if self.node_id not in self.active_members:
                self.role = "follower"
                return []
            if self.role == "follower" and self.since_leader_contact < min(150, self.election_timeout):
                return []
            return self._start_prevote(now_ms)
        return []

    def on_message(self, now_ms: int, msg: Message) -> list[Message]:
        self._advance_clock(now_ms)
        kind = msg.kind
        if kind == "PreVoteRequest":
            return self._handle_prevote_request(now_ms, msg)
        if kind == "PreVoteResponse":
            p = msg.payload
            if self.role != "candidate" or self.prevote_term is None:
                return []
            if int(p.get("prevote_term", -1)) != self.prevote_term:
                return []
            if p.get("vote_granted", False):
                self.prevote_votes.add(msg.src)
                if self._quorum(self.prevote_votes, for_vote=True):
                    return self._start_election(now_ms, force=False)
            return []
        if kind == "RequestVote":
            return self._handle_request_vote(now_ms, msg)
        if kind == "RequestVoteResp":
            p = msg.payload
            term = int(p.get("term", 0))
            if term > self.current_term:
                self._step_down(msg.src)
                self.current_term = term
                self.voted_for = None
                self._persist()
                return []
            if self.role != "candidate" or term != self.current_term:
                return []
            if p.get("vote_granted", False):
                self.votes.add(msg.src)
                if self.node_id in self.active_members and self._quorum(self.votes, for_vote=True):
                    return self._become_leader(now_ms)
            return []
        if kind == "AppendEntries":
            return self._handle_append_entries(now_ms, msg)
        if kind == "AppendEntriesResp":
            return self._handle_append_response(now_ms, msg)
        if kind == "InstallSnapshot":
            return self._handle_install_snapshot(now_ms, msg)
        if kind == "InstallSnapshotResp":
            return self._handle_install_response(now_ms, msg)
        if kind == "ReadIndex":
            return self._handle_read_index(now_ms, msg)
        if kind == "ReadIndexResp":
            return self._handle_read_response(now_ms, msg)
        if kind == "TimeoutNow":
            p = msg.payload
            if p.get("target", self.node_id) != self.node_id:
                return []
            # TimeoutNow bypasses PreVote and fresh-leader-contact checks.
            return self._start_election(
                now_ms,
                force=True,
                transfer_from=p.get("transfer_from", msg.src),
                transfer_req_id=p.get("transfer_req_id"),
            )
        if kind == "TransferAck":
            p = msg.payload
            transfer = self.transfer
            if transfer is None or transfer.get("target") != p.get("new_leader"):
                return []
            if p.get("transfer_req_id") is not None and p.get("transfer_req_id") != transfer.get("req_id"):
                return []
            req_id = transfer["req_id"]
            response = {"ok": True, "new_leader": p.get("new_leader")}
            self.dedup[req_id] = response
            self.pending.pop(req_id, None)
            self.responses.append((req_id, response))
            self.transfer = None
            self._persist()
            if self.role == "leader":
                self._step_down(None)
            return []
        return []

    def client_request(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        self._advance_clock(now_ms)
        early_msgs = self._propose_due_leases(now_ms)
        immediate, msgs = self._client_request_impl(now_ms, req_id, op)
        return immediate, early_msgs + msgs

    def _client_request_impl(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        self._advance_clock(now_ms)
        if self.role != "leader" or self._stepdown_requested:
            hint = None if self._stepdown_requested else self.leader_id
            return {"ok": False, "error": "not_leader", "leader_hint": hint}, []
        req_id = str(req_id)
        if req_id in self.dedup and op.get("type") != "get":
            return copy.deepcopy(self.dedup[req_id]), []
        if req_id in self.pending:
            # Retries of an outstanding request must not create duplicate log
            # entries.  Transfer catch-up can still be advanced by the tick.
            return None, []
        typ = op.get("type")
        if typ in ("put", "delete", "cas", "get") and "key" not in op:
            return {"ok": False, "error": "invalid_operation"}, []
        if typ == "lease_revoke" and "lease_id" not in op:
            return {"ok": False, "error": "invalid_lease"}, []
        if self.transfer is not None and typ in {
            "put", "delete", "cas", "txn", "lease_grant", "lease_keepalive",
            "lease_revoke", "config_add", "config_remove", "config_set",
        }:
            return {"ok": False, "error": "transfer_in_progress"}, []

        if typ == "get":
            record = {
                "kind": "get", "owner": self.node_id, "req_id": req_id,
                "op": copy.deepcopy(op), "read_index": self.commit_index,
                "read_votes": {self.node_id}, "read_confirmed": False,
            }
            self.pending[req_id] = record
            msgs: list[Message] = []
            if self._current_term_committed():
                msgs = self._send_read_round(record)
            return None, msgs

        if typ == "transfer_leader":
            if self.transfer is not None:
                return {"ok": False, "error": "transfer_in_progress"}, []
            target = op.get("target")
            if not isinstance(target, str) or target == self.node_id or target not in self.active_members:
                return {"ok": False, "error": "invalid_target"}, []
            self.transfer = {
                "target": target, "req_id": req_id, "start": int(now_ms),
                "timeout_sent": False,
            }
            self.pending[req_id] = {"kind": "transfer", "owner": self.node_id, "op": copy.deepcopy(op)}
            return None, self._send_append_all()

        if typ in ("config_add", "config_remove", "config_set"):
            return self._config_request(now_ms, req_id, op)

        if typ == "put":
            lid = op.get("lease_id")
            if lid is not None and lid not in self.leases:
                return {"ok": False, "error": "lease_not_found"}, []
            data = {"key": str(op["key"]), "value": copy.deepcopy(op.get("value")), "lease_id": lid}
        elif typ == "delete":
            data = {"key": str(op["key"])}
        elif typ == "cas":
            data = {
                "key": str(op["key"]), "expected": copy.deepcopy(op.get("expected")),
                "new": copy.deepcopy(op.get("new")),
            }
        elif typ == "txn":
            data = copy.deepcopy(op)
            data.pop("type", None)
        elif typ == "lease_grant":
            ttl = op.get("ttl_ms")
            if isinstance(ttl, bool) or not isinstance(ttl, int) or ttl <= 0:
                return {"ok": False, "error": "invalid_ttl"}, []
            lid = op.get("lease_id")
            if not isinstance(lid, str) or not lid:
                return {"ok": False, "error": "invalid_lease"}, []
            if lid in self.leases:
                return {"ok": False, "error": "lease_exists"}, []
            data = {"lease_id": lid, "ttl_ms": ttl}
        elif typ == "lease_keepalive":
            lid = op.get("lease_id")
            if lid not in self.leases:
                return {"ok": False, "error": "lease_not_found"}, []
            data = {"lease_id": lid}
        elif typ == "lease_revoke":
            data = {"lease_id": str(op["lease_id"])}
        else:
            return {"ok": False, "error": "invalid_operation"}, []

        entry = self._append_entry(typ, data, req_id)
        self.pending[req_id] = {"kind": "command", "owner": self.node_id, "op": copy.deepcopy(op)}
        msgs = self._send_append_all()
        if self._advance_commit():
            msgs.extend(self._send_append_all())
        if self._stepdown_requested:
            msgs.extend(self._send_append_all())
        return None, msgs

    def poll_responses(self) -> list[tuple[str, dict[str, Any]]]:
        result = self.responses
        self.responses = []
        return result

    def debug_state(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "role": self.role,
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "last_log_index": self.last_log_index,
            "last_log_term": self.last_log_term,
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "log_length": len(self.log),
            "members": sorted(self.active_members),
            "in_joint": self.active_phase == "joint",
            "leader_id": self.leader_id,
            "revision": self.revision,
            "kv": {
                key: {
                    "value": copy.deepcopy(self.kv[key].get("value")),
                    "mod_revision": int(self.kv[key]["mod_revision"]),
                    "version": int(self.kv[key]["version"]),
                    "lease_id": self.kv[key].get("lease_id"),
                }
                for key in sorted(self.kv)
            },
            "leases": {
                lid: {
                    "ttl_ms": int(self.leases[lid]["ttl_ms"]),
                    "keys": sorted(self.leases[lid]["keys"]),
                    "generation": int(self.leases[lid].get("generation", 0)),
                }
                for lid in sorted(self.leases)
            },
        }
