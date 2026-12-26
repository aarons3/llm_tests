"""Crash-safe Raft consensus with an MVCC transactional key-value state machine.

The simulator deliberately has no wall clock.  All timestamps used by this module
are node-local timers; only the leader uses them, and only to *propose* lease
expiry entries.  Replicas never make a state-machine decision from a timestamp.

The implementation below intentionally keeps the persistent representation
JSON friendly.  In particular, lease key sets are stored as sorted lists and
all client values are copied rather than shared between nodes.
"""

from __future__ import annotations

import copy
import random
from typing import Any

from sim import DiskStorage, Message


# ---------------------------------------------------------------------------
# Small utilities


def _strict_eq(a: Any, b: Any) -> bool:
    """JSON equality with Raft/MVCC's strict type semantics.

    Python's ``True == 1`` is not desirable here.  The recursive cases also
    make equality strict inside lists and dictionaries.
    """
    if type(a) is not type(b):
        return False
    if isinstance(a, list):
        return len(a) == len(b) and all(_strict_eq(x, y) for x, y in zip(a, b))
    if isinstance(a, dict):
        if set(a) != set(b):
            return False
        return all(_strict_eq(a[k], b[k]) for k in a)
    return a == b


def _ordered_compare(a: Any, b: Any, op: str) -> bool:
    # bool is an int subclass in Python, but is explicitly not orderable in
    # the transaction language.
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


def _json_leases(leases: dict[str, dict[str, Any]]) -> dict[str, Any]:
    return {
        lease_id: {
            "ttl_ms": int(spec["ttl_ms"]),
            "keys": sorted(spec["keys"]),
        }
        for lease_id, spec in leases.items()
    }


def _config(members: list[str] | None = None) -> dict[str, Any]:
    return {
        "members": sorted(members or []),
        "joint_old": [],
        "joint_new": [],
        "in_joint": False,
        "final_pending": False,
        "config_pending": False,
    }


def _copy_config(c: dict[str, Any]) -> dict[str, Any]:
    return {
        "members": list(c.get("members", [])),
        "joint_old": list(c.get("joint_old", [])),
        "joint_new": list(c.get("joint_new", [])),
        "in_joint": bool(c.get("in_joint", False)),
        "final_pending": bool(c.get("final_pending", False)),
        "config_pending": bool(c.get("config_pending", False)),
    }


def _snapshot_config(snap: dict[str, Any]) -> dict[str, Any]:
    raw = snap.get("config")
    if raw is not None:
        return _copy_config(raw)
    c = _config(snap.get("members", []))
    c["joint_old"] = list(snap.get("joint_old", []))
    c["joint_new"] = list(snap.get("joint_new", []))
    c["in_joint"] = bool(snap.get("in_joint", False))
    c["final_pending"] = bool(snap.get("final_pending", False))
    c["config_pending"] = bool(snap.get("config_pending", c["in_joint"] or c["final_pending"]))
    return c


def _union_config(c: dict[str, Any]) -> list[str]:
    result = set(c.get("members", []))
    result.update(c.get("joint_old", []))
    result.update(c.get("joint_new", []))
    return sorted(result)


def _transition_config(old: dict[str, Any], entry: dict[str, Any], committed: bool) -> dict[str, Any]:
    """Return the configuration represented by a config log entry.

    ``old`` is the configuration before the entry.  An uncommitted final entry
    retains the old/joint information needed for a clean rollback.  A committed
    final entry clears that information.
    """
    command = entry.get("command", {})
    if command.get("kind") != "config":
        return _copy_config(old)
    new_members = sorted(command.get("new_members", []))
    old_members = sorted(command.get("old_members", old.get("members", [])))
    phase = command.get("phase", "final")
    if phase == "joint":
        return {
            "members": old_members,
            "joint_old": old_members,
            "joint_new": new_members,
            "in_joint": True,
            "final_pending": False,
            # A joint configuration remains active until C_new commits.
            "config_pending": True,
        }
    if committed:
        return _config(new_members)
    return {
        "members": new_members,
        "joint_old": old_members,
        "joint_new": new_members,
        "in_joint": False,
        "final_pending": True,
        "config_pending": True,
    }


class RaftKVNode:
    """A single Raft node and its deterministic MVCC state machine."""

    HEARTBEAT_MS = 50
    MIN_ELECTION_MS = 150
    MAX_ELECTION_MS = 300
    TRANSFER_TIMEOUT_MS = 700

    def __init__(
        self,
        node_id: str,
        cluster_members: list[str],
        storage: DiskStorage,
        rng: random.Random,
        snapshot_threshold: int = 50,
    ) -> None:
        # Only the supplied per-node RNG is used; no global RNG or wall clock.
        self.node_id = node_id
        self.storage = storage
        self.rng = rng
        self.snapshot_threshold = max(1, int(snapshot_threshold))

        initial = _config(sorted(set(cluster_members)))
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[dict[str, Any]] = []
        self.snapshot_index = 0
        self.snapshot_term = 0
        self.snapshot: dict[str, Any] = {
            "kv": {},
            "revision": 0,
            "leases": {},
            "dedup": {},
            "config": _copy_config(initial),
        }
        self.base_config = _copy_config(initial)
        self.config = _copy_config(initial)
        self.applied_config = _copy_config(initial)

        self.kv: dict[str, dict[str, Any]] = {}
        self.revision = 0
        self.leases: dict[str, dict[str, Any]] = {}
        self.dedup: dict[str, dict[str, Any]] = {}
        self.commit_index = 0
        self.last_applied = 0

        self.role = "follower"
        self.leader_id: str | None = None
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.votes: set[str] = set()
        self.pre_votes: set[str] = set()
        self.pre_vote = False
        self.pre_vote_term = 0
        self.election_started: int | None = None

        self.pending: dict[str, dict[str, Any]] = {}
        self.responses: list[tuple[str, dict[str, Any]]] = []
        self.read_acks: dict[str, set[str]] = {}
        self.read_tokens: dict[str, int] = {}
        self._token_counter = 0

        self.transfer: dict[str, Any] | None = None
        self._forced_transfer: dict[str, Any] | None = None

        # These are leader-local monitoring timers, never state-machine state.
        self.leader_deadlines: dict[str, int] = {}
        self.expiry_pending: set[str] = set()
        self._step_down_after_apply = False

        # Relative timers are initialized on the first event, not at t=0.
        self.last_now: int | None = None
        self.last_contact: int | None = None
        self.election_deadline: int | None = None
        self.heartbeat_due: int | None = None
        # Do not initialize a deadline at t=0: the simulator may start each
        # node at a different non-zero, skewed local timestamp.

        self._load_persistent()

    # ------------------------------------------------------------------
    # Persistence and restoration

    def _persist(self) -> None:
        """Write one self-contained, JSON-serializable durable image."""
        state = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": copy.deepcopy(self.log),
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "snapshot": copy.deepcopy(self.snapshot),
            "base_config": _copy_config(self.base_config),
            "config": _copy_config(self.config),
            "applied_config": _copy_config(self.applied_config),
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "state": {
                "kv": copy.deepcopy(self.kv),
                "revision": self.revision,
                "leases": _json_leases(self.leases),
                "dedup": copy.deepcopy(self.dedup),
            },
        }
        self.storage.write(state)

    @staticmethod
    def _leases_from_json(raw: dict[str, Any]) -> dict[str, dict[str, Any]]:
        result: dict[str, dict[str, Any]] = {}
        for lease_id, spec in (raw or {}).items():
            result[str(lease_id)] = {
                "ttl_ms": int(spec.get("ttl_ms", 0)),
                "keys": set(spec.get("keys", [])),
            }
        return result

    def _load_persistent(self) -> None:
        raw = self.storage.read()
        if not raw:
            return
        self.current_term = int(raw.get("current_term", 0))
        self.voted_for = raw.get("voted_for")
        self.log = copy.deepcopy(raw.get("log", []))
        self.snapshot_index = int(raw.get("snapshot_index", 0))
        self.snapshot_term = int(raw.get("snapshot_term", 0))
        self.snapshot = copy.deepcopy(raw.get("snapshot", self.snapshot))
        self.base_config = _copy_config(raw.get("base_config", _snapshot_config(self.snapshot)))
        self.config = _copy_config(raw.get("config", self.base_config))
        self.applied_config = _copy_config(raw.get("applied_config", self.config))
        self.commit_index = int(raw.get("commit_index", self.snapshot_index))
        self.last_applied = int(raw.get("last_applied", self.snapshot_index))
        state = raw.get("state", {})
        self.kv = copy.deepcopy(state.get("kv", self.snapshot.get("kv", {})))
        self.revision = int(state.get("revision", self.snapshot.get("revision", 0)))
        self.leases = self._leases_from_json(state.get("leases", self.snapshot.get("leases", {})))
        self.dedup = copy.deepcopy(state.get("dedup", self.snapshot.get("dedup", {})))

        # A snapshot is the authoritative state at snapshot_index.  If the
        # durable image did not contain a current state, replay from it.
        if not state and self.snapshot_index:
            self._restore_state(self.snapshot)
            self.last_applied = self.snapshot_index
        self.commit_index = max(self.commit_index, self.snapshot_index)
        self.last_applied = max(self.last_applied, self.snapshot_index)
        self._rebuild_config()
        # Apply any committed entries not represented by the durable current
        # state.  Normally last_applied == commit_index after every write.
        if self.last_applied < self.commit_index:
            self._apply_committed()
        self.role = "follower"
        self.leader_id = None

    def _restore_state(self, snap: dict[str, Any]) -> None:
        self.kv = copy.deepcopy(snap.get("kv", {}))
        self.revision = int(snap.get("revision", 0))
        self.leases = self._leases_from_json(snap.get("leases", {}))
        self.dedup = copy.deepcopy(snap.get("dedup", {}))

    # ------------------------------------------------------------------
    # Log and configuration helpers

    def _last_log_index(self) -> int:
        return self.log[-1]["index"] if self.log else self.snapshot_index

    def _last_log_term(self) -> int:
        return self.log[-1]["term"] if self.log else self.snapshot_term

    def _entry_at(self, index: int) -> dict[str, Any] | None:
        if index <= self.snapshot_index:
            return None
        pos = index - self.snapshot_index - 1
        if 0 <= pos < len(self.log) and self.log[pos].get("index") == index:
            return self.log[pos]
        for entry in self.log:
            if entry.get("index") == index:
                return entry
        return None

    def _rebuild_config(self) -> None:
        """Reconstruct current and applied configs from snapshot + log.

        The current config includes uncommitted config entries (so a joint
        configuration is used for quorum decisions immediately).  The applied
        config is used for snapshots and is advanced only by applied entries.
        """
        applied = _copy_config(self.base_config)
        current = _copy_config(applied)
        for entry in sorted(self.log, key=lambda e: e["index"]):
            command = entry.get("command", {})
            if command.get("kind") != "config":
                continue
            if entry["index"] <= self.last_applied:
                applied = _transition_config(applied, entry, committed=True)
                current = _copy_config(applied)
            else:
                current = _transition_config(current, entry, committed=False)
        self.applied_config = applied
        self.config = current

    def _quorum_sets(self) -> list[set[str]]:
        c = self.config
        if c.get("final_pending") and c.get("joint_new"):
        # C_new is the final phase and, by contract, needs only its own
        # majority.  The old servers are still sent the entry for rollback /
        # catch-up, but do not count toward this commit.
            return [set(c["joint_new"])]
        if c.get("in_joint") and c.get("joint_old") and c.get("joint_new"):
            return [set(c["joint_old"]), set(c["joint_new"])]
        return [set(c.get("members", []))]

    @staticmethod
    def _has_majority(voters: set[str], members: set[str]) -> bool:
        return len(voters & members) >= (len(members) // 2 + 1)

    def _vote_quorum(self, voters: set[str]) -> bool:
        return all(self._has_majority(voters, members) for members in self._quorum_sets())

    def _match_quorum(self, index: int) -> bool:
        for members in self._quorum_sets():
            replicated = {
                nid for nid in members if int(self.match_index.get(nid, 0)) >= index
            }
            if not self._has_majority(replicated, members):
                return False
        return True

    def _current_term_committed(self) -> bool:
        if self.snapshot_term == self.current_term and self.snapshot_index > 0:
            return True
        return any(
            e.get("term") == self.current_term and e["index"] <= self.commit_index
            for e in self.log
        )

    def _config_change_active(self) -> bool:
        if self.config.get("config_pending") or self.config.get("in_joint") or self.config.get("final_pending"):
            return True
        return any(
            e["index"] > self.last_applied
            and e.get("command", {}).get("kind") == "config"
            for e in self.log
        )

    # ------------------------------------------------------------------
    # Timers and role transitions

    def _ensure_clock(self, now_ms: int) -> None:
        if self.last_now is None:
            self.last_now = now_ms
        else:
            self.last_now = now_ms
        # last_contact means actual leader contact, not merely the first
        # event.  Keeping those separate lets a first PreVote be granted.
        if self.election_deadline is None:
            self._reset_election_timer(now_ms)

    def _reset_election_timer(self, now_ms: int, initialize: bool = False) -> None:
        timeout = self.rng.randint(self.MIN_ELECTION_MS, self.MAX_ELECTION_MS)
        self.election_deadline = now_ms + timeout
        if initialize:
            self.last_contact = now_ms

    def _reset_leader_contact(self, now_ms: int) -> None:
        self.last_contact = now_ms
        self._reset_election_timer(now_ms)

    def _arm_leases(self, now_ms: int) -> None:
        if self.role != "leader":
            return
        for lease_id, spec in self.leases.items():
            if lease_id not in self.leader_deadlines and lease_id not in self.expiry_pending:
                self.leader_deadlines[lease_id] = now_ms + int(spec["ttl_ms"])

    def _clear_leader_timers(self) -> None:
        self.leader_deadlines.clear()
        self.expiry_pending.clear()
        self.heartbeat_due = None

    def _not_leader_response(self) -> dict[str, Any]:
        return {"ok": False, "error": "not_leader", "leader_hint": self.leader_id}

    def _queue_response(self, req_id: str, response: dict[str, Any]) -> None:
        self.responses.append((req_id, copy.deepcopy(response)))

    def _fail_pending(self, preserve_transfer: bool = False) -> None:
        for req_id, p in list(self.pending.items()):
            if p.get("kind") == "transfer" and preserve_transfer:
                continue
            # Successful final config/transfer responses are queued and their
            # pending records removed before a deliberate step-down.
            self._queue_response(req_id, self._not_leader_response())
            del self.pending[req_id]
        self.read_acks.clear()
        self.read_tokens.clear()

    def _step_down(self, now_ms: int, term: int, leader_id: str | None, preserve_transfer: bool = False) -> None:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = "follower"
        self.leader_id = leader_id
        self.pre_vote = False
        self.votes.clear()
        self.pre_votes.clear()
        self.next_index.clear()
        self.match_index.clear()
        self.transfer = self.transfer if preserve_transfer and self.transfer else None
        self._fail_pending(preserve_transfer=preserve_transfer)
        self._clear_leader_timers()
        self._reset_election_timer(now_ms)
        self._persist()

    def _final_config_needed(self) -> dict[str, Any] | None:
        """Return a final config command when a committed joint entry needs C_new."""
        if not self.applied_config.get("in_joint"):
            return None
        if any(
            e.get("command", {}).get("kind") == "config"
            and e.get("command", {}).get("phase") == "final"
            for e in self.log
        ):
            return None
        joint_command: dict[str, Any] | None = None
        joint_index = -1
        for entry in sorted(self.log, key=lambda e: e["index"]):
            command = entry.get("command", {})
            if command.get("kind") != "config":
                continue
            if entry["index"] <= self.last_applied and command.get("phase") == "joint":
                joint_command = command
                joint_index = entry["index"]
            if joint_command is not None and entry["index"] > joint_index:
                if command.get("phase") == "final":
                    return None
        if joint_command is not None:
            return {
                "kind": "config", "phase": "final",
                "old_members": sorted(joint_command.get("old_members", [])),
                "new_members": sorted(joint_command.get("new_members", [])),
                "req_id": joint_command.get("req_id"),
            }
        # The joint entry may have been compacted into a snapshot.  The
        # applied config still contains both sides and is sufficient to finish.
        if self.applied_config.get("in_joint"):
            return {
                "kind": "config", "phase": "final",
                "old_members": list(self.applied_config.get("joint_old", [])),
                "new_members": list(self.applied_config.get("joint_new", [])),
                "req_id": None,
            }
        return None

    def _become_leader(self, now_ms: int) -> list[Message]:
        self.role = "leader"
        self.leader_id = self.node_id
        self.pre_vote = False
        self.votes.clear()
        self.pre_votes.clear()
        self.next_index = {nid: self._last_log_index() + 1 for nid in _union_config(self.config)}
        self.match_index = {nid: 0 for nid in _union_config(self.config)}
        self.match_index[self.node_id] = self._last_log_index()
        self.heartbeat_due = now_ms + self.HEARTBEAT_MS
        self._arm_leases(now_ms)
        # Make a forced handoff durable as well as notifying the old leader.
        # Other replicas can then resolve a retry of the same req_id.
        if self._forced_transfer and self._forced_transfer.get("req_id") is not None:
            self._append_entry({
                "kind": "transfer_complete",
                "req_id": self._forced_transfer["req_id"],
                "new_leader": self.node_id,
            })
        # Finish a joint configuration whose final entry was lost in a
        # rollback before adding the usual current-term commit barrier.
        final_needed = self._final_config_needed()
        if final_needed is not None:
            self._append_entry(final_needed)
        # A current-term no-op is the commit barrier required before ReadIndex
        # and before admitting a configuration replacement.
        entry = self._append_entry({"kind": "noop"})
        msgs = self._advance_commit()
        msgs.extend(self._broadcast_append())
        if self._forced_transfer:
            handoff = self._forced_transfer
            req_id = handoff.get("req_id")
            if req_id is not None:
                response = {"ok": True, "new_leader": self.node_id}
                self.dedup[req_id] = copy.deepcopy(response)
                if self.snapshot_index == self.last_applied:
                    self.snapshot.setdefault("dedup", {})[req_id] = copy.deepcopy(response)
                self._persist()
            msgs.append(Message(self.node_id, handoff["leader"], "LeaderHandoff", {
                "term": self.current_term,
                "leader": self.node_id,
                "transfer_req_id": handoff.get("req_id"),
            }))
            self._forced_transfer = None
        return msgs

    def _start_prevote(self, now_ms: int) -> list[Message]:
        if self.role == "leader" or self.pre_vote:
            return []
        self.role = "follower"
        self.pre_vote = True
        self.pre_vote_term = self.current_term + 1
        self.pre_votes = {self.node_id}
        self.election_started = now_ms
        self._reset_election_timer(now_ms)
        if self._vote_quorum(self.pre_votes):
            return self._start_election(now_ms, force=False)
        payload = {
            "term": self.pre_vote_term,
            "candidate_id": self.node_id,
            "last_log_index": self._last_log_index(),
            "last_log_term": self._last_log_term(),
            "force": False,
        }
        return [
            Message(self.node_id, nid, "PreVote", copy.deepcopy(payload))
            for nid in _union_config(self.config)
            if nid != self.node_id
        ]

    def _start_election(self, now_ms: int, force: bool = False) -> list[Message]:
        self.current_term += 1
        self.voted_for = self.node_id
        self.role = "candidate"
        self.leader_id = None
        self.pre_vote = False
        self.votes = {self.node_id}
        self.pre_votes.clear()
        self.election_started = now_ms
        self._reset_election_timer(now_ms)
        self._persist()  # durable term/vote before any RequestVote RPC
        if self._vote_quorum(self.votes):
            return self._become_leader(now_ms)
        payload = {
            "term": self.current_term,
            "candidate_id": self.node_id,
            "last_log_index": self._last_log_index(),
            "last_log_term": self._last_log_term(),
            "force": bool(force),
        }
        if self._forced_transfer:
            payload["transfer_req_id"] = self._forced_transfer.get("req_id")
            payload["transfer_leader"] = self._forced_transfer.get("leader")
        return [
            Message(self.node_id, nid, "RequestVote", copy.deepcopy(payload))
            for nid in _union_config(self.config)
            if nid != self.node_id
        ]

    # ------------------------------------------------------------------
    # AppendEntries construction and replication

    def _append_entry(self, command: dict[str, Any]) -> dict[str, Any]:
        entry = {
            "index": self._last_log_index() + 1,
            "term": self.current_term,
            "command": copy.deepcopy(command),
        }
        self.log.append(entry)
        self.match_index[self.node_id] = entry["index"]
        self.next_index[self.node_id] = entry["index"] + 1
        if command.get("kind") == "config":
            self.config = _transition_config(self.config, entry, committed=False)
        self._persist()
        return entry

    def _snapshot_message(self, nid: str) -> Message | None:
        if self.snapshot_index <= 0:
            return None
        payload = {
            "term": self.current_term,
            "leader_id": self.node_id,
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "snapshot": copy.deepcopy(self.snapshot),
        }
        return Message(self.node_id, nid, "InstallSnapshot", payload)

    def _broadcast_append(self, read_token: str | None = None, read_index: int | None = None,
                          recipients: list[str] | None = None,
                          read_tokens: dict[str, int] | None = None) -> list[Message]:
        if self.role != "leader":
            return []
        msgs: list[Message] = []
        # Include both sides of a joint configuration for replication, even
        # when the final C_new commit itself uses only the new majority.
        recipients = _union_config(self.config) if recipients is None else recipients
        for nid in recipients:
            if nid == self.node_id:
                continue
            # A newly added member has no leader-local next_index yet.  Start
            # at the beginning so it can catch up (or receive a snapshot),
            # rather than incorrectly sending a heartbeat past its empty log.
            if nid not in self.next_index:
                self.next_index[nid] = 1
            next_i = self.next_index[nid]
            if next_i <= self.snapshot_index:
                snap_msg = self._snapshot_message(nid)
                if snap_msg is not None:
                    msgs.append(snap_msg)
                continue
            prev_i = next_i - 1
            prev_term = self.snapshot_term if prev_i == self.snapshot_index else (
                self._entry_at(prev_i)["term"] if self._entry_at(prev_i) is not None else 0
            )
            entries = [copy.deepcopy(e) for e in self.log if e["index"] >= next_i]
            payload = {
                "term": self.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_i,
                "prev_log_term": prev_term,
                "entries": entries,
                "leader_commit": self.commit_index,
            }
            if read_token is not None:
                payload["read_index_token"] = read_token
                payload["read_index"] = int(read_index or self.commit_index)
            if read_tokens:
                payload["read_index_tokens"] = {
                    str(token): int(index) for token, index in read_tokens.items()
                }
            msgs.append(Message(self.node_id, nid, "AppendEntries", payload))
        return msgs

    def _send_timeout_now(self, target: str) -> list[Message]:
        if not self.transfer:
            return []
        payload = {
            "term": self.current_term,
            "leader_id": self.node_id,
            "target": target,
            "transfer_req_id": self.transfer.get("req_id"),
        }
        self.transfer["timeout_now_sent"] = True
        return [Message(self.node_id, target, "TimeoutNow", payload)]

    # ------------------------------------------------------------------
    # Commit and state-machine application

    def _advance_commit(self) -> list[Message]:
        if self.role != "leader":
            return []
        msgs: list[Message] = []
        while True:
            new_commit = self.commit_index
            for entry in self.log:
                if entry["index"] <= self.commit_index or entry["term"] != self.current_term:
                    continue
                if self._match_quorum(entry["index"]):
                    new_commit = max(new_commit, entry["index"])
            if new_commit <= self.commit_index:
                break
            self.commit_index = new_commit
            msgs.extend(self._apply_committed())
            self._persist()
            # Applying C_old,new automatically appends C_new.  Replicate that
            # entry before looking for its (new-majority) commit.
            if msgs:
                msgs.extend(self._broadcast_append())
            if self.role != "leader":
                break
        return msgs

    def _apply_committed(self) -> list[Message]:
        msgs: list[Message] = []
        while self.last_applied < self.commit_index:
            index = self.last_applied + 1
            entry = self._entry_at(index)
            if entry is None:
                # This can happen only after an InstallSnapshot whose snapshot
                # index is ahead of last_applied; restore and continue.
                if index <= self.snapshot_index:
                    self.last_applied = self.snapshot_index
                    continue
                break
            # The entry is now applied for configuration reconstruction;
            # this also preserves any later, still-uncommitted C_new entry.
            self.last_applied = index
            msgs.extend(self._apply_entry(entry))
            if self._step_down_after_apply:
                self._step_down_after_apply = False
                if self.role == "leader":
                    # Role/timer changes are outside the deterministic KV
                    # transition; the response has already been queued.
                    self._step_down(self.last_now or 0, self.current_term, None)
            self._maybe_compact()
            # Complete reads whose ReadIndex has now been applied.
            for req_id, p in list(self.pending.items()):
                if p.get("kind") == "read" and p.get("read_index") is not None:
                    if self.last_applied >= int(p["read_index"]):
                        self._finish_read(req_id)
        return msgs

    def _detach_key(self, key: str) -> None:
        for spec in self.leases.values():
            spec["keys"].discard(key)

    def _bump_revision(self) -> int:
        self.revision += 1
        return self.revision

    def _put(self, op: dict[str, Any]) -> dict[str, Any]:
        key = str(op["key"])
        lease_id = op.get("lease_id")
        if lease_id is not None and lease_id not in self.leases:
            return {"ok": False, "error": "lease_not_found"}
        value = copy.deepcopy(op.get("value"))
        old = self.kv.get(key)
        self._detach_key(key)
        rev = self._bump_revision()
        self.kv[key] = {
            "value": value,
            "mod_revision": rev,
            "version": (int(old["version"]) + 1) if old is not None else 1,
            "lease_id": lease_id,
        }
        if lease_id is not None:
            self.leases[lease_id]["keys"].add(key)
        return {"ok": True, "value": copy.deepcopy(value), "revision": rev,
                "mod_revision": rev, "version": self.kv[key]["version"]}

    def _delete(self, op: dict[str, Any]) -> dict[str, Any]:
        key = str(op["key"])
        old = self.kv.get(key)
        if old is None:
            return {"ok": True, "existed": False}
        self._detach_key(key)
        del self.kv[key]
        self._bump_revision()
        return {"ok": True, "existed": True}

    def _cas(self, op: dict[str, Any]) -> dict[str, Any]:
        key = str(op["key"])
        old = self.kv.get(key)
        previous = copy.deepcopy(old["value"]) if old is not None else None
        if not _strict_eq(previous, op.get("expected")):
            return {"ok": True, "swapped": False, "previous": previous}
        new_value = copy.deepcopy(op.get("new"))
        rev = self._bump_revision()
        # CAS preserves an existing lease attachment; put is the operation
        # that explicitly changes lease attachment.
        lease_id = old.get("lease_id") if old is not None else None
        self.kv[key] = {
            "value": new_value,
            "mod_revision": rev,
            "version": (int(old["version"]) + 1) if old is not None else 1,
            "lease_id": lease_id,
        }
        return {"ok": True, "swapped": True, "previous": previous,
                "revision": rev, "mod_revision": rev, "version": self.kv[key]["version"]}

    def _get_response(self, key: str) -> dict[str, Any]:
        old = self.kv.get(key)
        if old is None:
            return {"ok": True, "found": False, "value": None, "revision": self.revision}
        return {
            "ok": True,
            "found": True,
            "value": copy.deepcopy(old["value"]),
            "revision": self.revision,
            "mod_revision": int(old["mod_revision"]),
            "version": int(old["version"]),
        }

    def _compare_one(self, pred: dict[str, Any]) -> bool:
        key = str(pred["key"])
        target = pred.get("target", "value")
        old = self.kv.get(key)
        if target == "exists":
            actual: Any = old is not None
        elif target == "version":
            actual = int(old["version"]) if old is not None else 0
        elif target == "mod_revision":
            actual = int(old["mod_revision"]) if old is not None else 0
        else:
            actual = copy.deepcopy(old["value"]) if old is not None else None
        expected = pred.get("value")
        op = pred.get("op", "=")
        if op == "=":
            return _strict_eq(actual, expected)
        if op == "!=":
            return not _strict_eq(actual, expected)
        return _ordered_compare(actual, expected, op)

    def _txn(self, op: dict[str, Any]) -> dict[str, Any]:
        succeeded = all(self._compare_one(p) for p in op.get("compare", []))
        branch = op.get("success" if succeeded else "failure", [])
        # Validate every sub-operation and lease reference before changing
        # even one key.  This makes the whole transaction atomic on both
        # lease_not_found and malformed branch operations.
        for sub in branch:
            if sub.get("type") not in {"put", "delete", "get"}:
                return {"ok": False, "error": "invalid_op"}
            if sub.get("type") == "put" and sub.get("lease_id") is not None:
                if sub.get("lease_id") not in self.leases:
                    return {"ok": False, "error": "lease_not_found"}

        responses: list[dict[str, Any]] = []
        mutated_keys: set[str] = set()
        # All mutations in one txn receive one MVCC revision.  The provisional
        # revision is also visible to a later get in the same branch.
        provisional_rev = self.revision + 1
        for sub in branch:
            typ = sub.get("type")
            if typ == "get":
                get_response = self._get_response(str(sub["key"]))
                if mutated_keys:
                    get_response["revision"] = provisional_rev
                responses.append(get_response)
            elif typ == "put":
                key = str(sub["key"])
                lease_id = sub.get("lease_id")
                old = self.kv.get(key)
                self._detach_key(key)
                self.kv[key] = {
                    "value": copy.deepcopy(sub.get("value")),
                    "mod_revision": provisional_rev,
                    "version": (int(old["version"]) + 1) if old is not None else 1,
                    "lease_id": lease_id,
                }
                if lease_id is not None:
                    self.leases[lease_id]["keys"].add(key)
                mutated_keys.add(key)
                responses.append({"ok": True, "value": copy.deepcopy(sub.get("value")),
                                  "revision": provisional_rev, "mod_revision": provisional_rev,
                                  "version": self.kv[key]["version"]})
            elif typ == "delete":
                key = str(sub["key"])
                old = self.kv.get(key)
                if old is None:
                    responses.append({"ok": True, "existed": False})
                else:
                    self._detach_key(key)
                    del self.kv[key]
                    mutated_keys.add(key)
                    responses.append({"ok": True, "existed": True})
            else:
                # Unsupported sub-ops are treated as a non-mutating failed
                # sub-operation rather than partially applying a transaction.
                responses.append({"ok": False, "error": "invalid_op"})
        if mutated_keys:
            self.revision = provisional_rev
            for key in mutated_keys:
                if key in self.kv:
                    self.kv[key]["mod_revision"] = self.revision
        return {"ok": True, "succeeded": succeeded, "responses": responses}

    def _lease_revoke_or_expire(self, lease_id: str, internal: bool = False) -> dict[str, Any] | None:
        spec = self.leases.get(lease_id)
        if spec is None:
            return None if internal else {"ok": True, "revoked": False, "deleted_keys": []}
        deleted = sorted(spec["keys"])
        for key in deleted:
            if key in self.kv:
                del self.kv[key]
            self._detach_key(key)
        del self.leases[lease_id]
        if deleted:
            self._bump_revision()
        self.leader_deadlines.pop(lease_id, None)
        self.expiry_pending.discard(lease_id)
        if internal:
            return None
        return {"ok": True, "revoked": True, "deleted_keys": deleted}

    def _apply_client(self, op: dict[str, Any], req_id: str) -> dict[str, Any]:
        if req_id in self.dedup:
            return copy.deepcopy(self.dedup[req_id])
        typ = op.get("type")
        if typ == "put":
            response = self._put(op)
        elif typ == "delete":
            response = self._delete(op)
        elif typ == "cas":
            response = self._cas(op)
        elif typ == "txn":
            response = self._txn(op)
        elif typ == "lease_grant":
            lease_id = str(op["lease_id"])
            ttl = op.get("ttl_ms")
            if lease_id in self.leases:
                response = {"ok": False, "error": "lease_exists"}
            elif isinstance(ttl, bool) or not isinstance(ttl, int) or ttl <= 0:
                response = {"ok": False, "error": "invalid_ttl"}
            else:
                self.leases[lease_id] = {"ttl_ms": ttl, "keys": set()}
                response = {"ok": True, "lease_id": lease_id, "ttl_ms": ttl}
        elif typ == "lease_keepalive":
            lease_id = str(op["lease_id"])
            spec = self.leases.get(lease_id)
            if spec is None:
                response = {"ok": False, "error": "lease_not_found"}
            else:
                response = {"ok": True, "lease_id": lease_id, "ttl_ms": int(spec["ttl_ms"])}
        elif typ == "lease_revoke":
            response = self._lease_revoke_or_expire(str(op["lease_id"])) or {
                "ok": True, "revoked": False, "deleted_keys": []
            }
        else:
            response = {"ok": False, "error": "invalid_op"}
        self.dedup[req_id] = copy.deepcopy(response)
        return response

    def _apply_entry(self, entry: dict[str, Any]) -> list[Message]:
        command = entry.get("command", {})
        kind = command.get("kind")
        msgs: list[Message] = []
        if kind == "noop":
            return msgs
        if kind == "transfer_complete":
            req_id = command.get("req_id")
            response = {"ok": True, "new_leader": command.get("new_leader")}
            if req_id is not None:
                self.dedup[req_id] = copy.deepcopy(response)
                if req_id in self.pending:
                    self._queue_response(req_id, response)
                    del self.pending[req_id]
                if self.transfer and self.transfer.get("req_id") == req_id:
                    self.transfer = None
            return msgs
        if kind == "lease_expire":
            self._lease_revoke_or_expire(str(command["lease_id"]), internal=True)
            return msgs
        if kind == "config":
            # Update the applied view; current was already advanced when the
            # entry was appended.  Rebuild also covers entries received from a
            # different leader after a restart.
            self.applied_config = _transition_config(self.applied_config, entry, committed=True)
            self._rebuild_config()
            if command.get("phase") == "joint" and self.role == "leader":
                # C_old,new is committed: automatically append the final C_new
                # unless a conflicting/legacy replication already supplied it.
                has_final = any(
                    e["index"] > entry["index"]
                    and e.get("command", {}).get("kind") == "config"
                    and e.get("command", {}).get("phase") == "final"
                    for e in self.log
                )
                if not has_final:
                    final_command = {
                    "kind": "config",
                    "phase": "final",
                    "old_members": sorted(command.get("old_members", [])),
                    "new_members": sorted(command.get("new_members", [])),
                    "req_id": command.get("req_id"),
                    }
                    self._append_entry(final_command)
                    msgs.extend(self._broadcast_append())
            if command.get("phase") == "final":
                req_id = command.get("req_id")
                response = {"ok": True, "members": sorted(command.get("new_members", []))}
                if req_id is not None:
                    self.dedup[req_id] = copy.deepcopy(response)
                    if req_id in self.pending:
                        self._queue_response(req_id, response)
                        del self.pending[req_id]
                # Excluding the leader is a successful handoff of membership,
                # not a failed client request.  Queue first, then step down.
                # Publish the final commit index before a deliberate
                # step-down, so every replica learns that C_new is committed.
                if self.role == "leader":
                    self._persist()
                    recipients = sorted(set(command.get("old_members", [])) |
                                        set(command.get("new_members", [])))
                    msgs.extend(self._broadcast_append(recipients=recipients))
                if self.role == "leader" and self.node_id not in command.get("new_members", []):
                    # The response was queued above exactly once when this
                    # node owned the request.  The actual role change is
                    # deferred until _apply_committed returns from this entry.
                    self._step_down_after_apply = True
            return msgs
        if kind == "client":
            req_id = str(command["req_id"])
            response = self._apply_client(command["op"], req_id)
            if self.role == "leader" and req_id in self.pending:
                self._queue_response(req_id, response)
                del self.pending[req_id]
            return msgs
        if kind == "read_barrier":
            req_id = str(command["req_id"])
            response = self._get_response(str(command["op"]["key"]))
            self.dedup[req_id] = copy.deepcopy(response)
            if self.role == "leader" and req_id in self.pending:
                self._queue_response(req_id, response)
                del self.pending[req_id]
            return msgs
        return msgs

    def _maybe_compact(self) -> None:
        if self.last_applied <= self.snapshot_index:
            return
        if self.last_applied - self.snapshot_index < self.snapshot_threshold:
            return
        entry = self._entry_at(self.last_applied)
        if entry is None:
            return
        snap = {
            "kv": copy.deepcopy(self.kv),
            "revision": self.revision,
            "leases": _json_leases(self.leases),
            "dedup": copy.deepcopy(self.dedup),
            # Use the applied (not pending) configuration at this index.
            "config": _copy_config(self.applied_config),
            # Flat aliases make the snapshot self-describing to storage
            # inspection tools as well as to InstallSnapshot receivers.
            "members": list(self.applied_config["members"]),
            "joint_old": list(self.applied_config["joint_old"]),
            "joint_new": list(self.applied_config["joint_new"]),
            "in_joint": bool(self.applied_config["in_joint"]),
            "final_pending": bool(self.applied_config["final_pending"]),
            "config_pending": bool(self.applied_config["config_pending"]),
        }
        self.snapshot = snap
        self.base_config = _copy_config(self.applied_config)
        self.snapshot_index = self.last_applied
        self.snapshot_term = int(entry["term"])
        self.log = [e for e in self.log if e["index"] > self.snapshot_index]
        self._persist()

    def _propose_due_expiries(self, now_ms: int) -> list[Message]:
        """Propose due lease expiries in log order, never applying them locally."""
        msgs: list[Message] = []
        if self.role != "leader":
            return msgs
        for lease_id, deadline in list(self.leader_deadlines.items()):
            if (lease_id in self.leases and lease_id not in self.expiry_pending
                    and now_ms >= deadline):
                self.expiry_pending.add(lease_id)
                self._append_entry({"kind": "lease_expire", "lease_id": lease_id})
                msgs.extend(self._advance_commit())
                msgs.extend(self._broadcast_append())
        return msgs

    # ------------------------------------------------------------------
    # Client operations

    def _client_result(self, req_id: str, msgs: list[Message],
                       fallback: dict[str, Any] | None = None) -> tuple[dict[str, Any] | None, list[Message]]:
        # If a one-node quorum (or an already-committed retry) completed the
        # request synchronously, return that response directly and consume its
        # queued copy so poll_responses cannot duplicate it.
        if req_id not in self.pending:
            for i, (rid, response) in enumerate(self.responses):
                if rid == req_id:
                    self.responses.pop(i)
                    return response, msgs
            if fallback is not None:
                return fallback, msgs
        return None, msgs

    def _pending_or_dedup(self, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, bool]:
        if req_id in self.pending:
            return None, True
        # Reads are deliberately re-executed on a retry: returning an old
        # cached read could violate linearizability after a later write.
        if req_id in self.dedup and op.get("type") != "get":
            return copy.deepcopy(self.dedup[req_id]), True
        return None, False

    def _start_read(self, req_id: str, op: dict[str, Any], now_ms: int) -> tuple[dict[str, Any] | None, list[Message]]:
        if not self._current_term_committed():
            # A current-term log barrier is a valid fallback ReadIndex
            # mechanism and also handles a brand-new leader cleanly.
            self.pending[req_id] = {"kind": "read_barrier", "op": copy.deepcopy(op)}
            entry = self._append_entry({"kind": "read_barrier", "req_id": req_id, "op": copy.deepcopy(op)})
            self.pending[req_id]["entry_index"] = entry["index"]
            msgs = self._advance_commit()
            msgs.extend(self._broadcast_append())
            return self._client_result(req_id, msgs)
        self._token_counter += 1
        token = f"{self.node_id}:{self.current_term}:{self._token_counter}"
        self.pending[req_id] = {
            "kind": "read", "op": copy.deepcopy(op), "token": token,
            "read_index": None,
        }
        self.read_acks[token] = {self.node_id}
        self.read_tokens[token] = self.commit_index
        msgs = self._broadcast_append(read_token=token, read_index=self.commit_index)
        if self._vote_quorum(self.read_acks[token]):
            self.pending[req_id]["read_index"] = self.commit_index
            if self.last_applied >= self.commit_index:
                self._finish_read(req_id)
        return self._client_result(req_id, msgs)

    def _finish_read(self, req_id: str) -> None:
        p = self.pending.get(req_id)
        if not p or p.get("kind") != "read":
            return
        response = self._get_response(str(p["op"]["key"]))
        self.dedup[req_id] = copy.deepcopy(response)
        if self.snapshot_index == self.last_applied:
            self.snapshot.setdefault("dedup", {})[req_id] = copy.deepcopy(response)
        self._queue_response(req_id, response)
        token = p.get("token")
        if token:
            self.read_acks.pop(token, None)
            self.read_tokens.pop(token, None)
        del self.pending[req_id]
        self._persist()

    def _start_config(self, req_id: str, op: dict[str, Any], now_ms: int) -> tuple[dict[str, Any] | None, list[Message]]:
        typ = op.get("type")
        if typ == "config_set" and not op.get("members"):
            return {"ok": False, "error": "cannot_remove_last"}, []
        # A retry after a leader crash may find the original joint/final entry
        # already in the log.  Attach to it rather than rejecting a new config
        # change while that original request is still in progress.
        for entry in self.log:
            command = entry.get("command", {})
            if command.get("kind") == "config" and command.get("req_id") == req_id:
                self.pending[req_id] = {"kind": "config", "special": True}
                final_needed = self._final_config_needed()
                if final_needed is not None:
                    self._append_entry(final_needed)
                msgs = self._advance_commit()
                msgs.extend(self._broadcast_append())
                return self._client_result(req_id, msgs)
        if self._config_change_active():
            return {"ok": False, "error": "config_in_progress"}, []
        if typ == "config_set" and not self._current_term_committed():
            return {"ok": False, "error": "config_in_progress"}, []
        old = sorted(self.config.get("members", []))
        if typ == "config_add":
            nid = str(op["node_id"])
            new = sorted(set(old) | {nid})
        elif typ == "config_remove":
            nid = str(op["node_id"])
            new = sorted(set(old) - {nid})
            if not new:
                return {"ok": False, "error": "cannot_remove_last"}, []
        else:
            raw = op.get("members", [])
            if not raw:
                return {"ok": False, "error": "cannot_remove_last"}, []
            new = sorted(set(str(x) for x in raw))
        if new == old:
            response = {"ok": True, "members": new}
            self.dedup[req_id] = copy.deepcopy(response)
            self._persist()
            return response, []
        self.pending[req_id] = {"kind": "config", "op": copy.deepcopy(op), "special": True}
        command = {
            "kind": "config", "phase": "joint",
            "old_members": old, "new_members": new, "req_id": req_id,
        }
        self._append_entry(command)
        msgs = self._advance_commit()
        msgs.extend(self._broadcast_append())
        return self._client_result(req_id, msgs)

    def _start_transfer(self, req_id: str, op: dict[str, Any], now_ms: int) -> tuple[dict[str, Any] | None, list[Message]]:
        target = str(op.get("target", ""))
        for entry in self.log:
            command = entry.get("command", {})
            if command.get("kind") == "transfer_complete" and command.get("req_id") == req_id:
                response = {"ok": True, "new_leader": command.get("new_leader")}
                if entry["index"] <= self.last_applied:
                    self.dedup[req_id] = copy.deepcopy(response)
                    self._persist()
                    return response, []
                self.pending[req_id] = {"kind": "transfer_complete", "special": True}
                msgs = self._advance_commit()
                msgs.extend(self._broadcast_append())
                return self._client_result(req_id, msgs)
        if self.transfer is not None:
            return {"ok": False, "error": "transfer_in_progress"}, []
        if not target or target == self.node_id or target not in _union_config(self.config):
            return {"ok": False, "error": "invalid_target"}, []
        self.transfer = {
            "req_id": req_id, "target": target, "start": now_ms,
            "deadline": now_ms + self.TRANSFER_TIMEOUT_MS, "timeout_now_sent": False,
        }
        self.pending[req_id] = {"kind": "transfer", "target": target, "special": True}
        # Replicate/catch up first.  TimeoutNow is sent once the target's
        # match index covers the leader's last log entry.
        msgs = self._broadcast_append()
        if self._last_log_index() == 0:
            msgs.extend(self._send_timeout_now(target))
        return None, msgs

    def client_request(self, now_ms: int, req_id: str, op: dict[str, Any]) -> tuple[dict[str, Any] | None, list[Message]]:
        self._ensure_clock(now_ms)
        req_id = str(req_id)
        op = copy.deepcopy(op)
        if self.role != "leader":
            cached = self.dedup.get(req_id)
            if cached and cached.get("ok"):
                typ = op.get("type")
                if typ == "transfer_leader":
                    return self._client_result(req_id, [], fallback=copy.deepcopy(cached))
                if typ in {"config_add", "config_remove", "config_set"}:
                    # The explicit self-exclusion exceptions are safe to
                    # replay; other non-leader requests remain redirects.
                    if self.node_id not in cached.get("members", []):
                        return self._client_result(req_id, [], fallback=copy.deepcopy(cached))
            return self._not_leader_response(), []
        immediate, done = self._pending_or_dedup(req_id, op)
        if done:
            if immediate is not None:
                return self._client_result(req_id, [], fallback=immediate)
            return None, []
        typ = op.get("type")
        if self.transfer is not None and typ in {
            "put", "delete", "cas", "txn", "lease_grant", "lease_keepalive",
            "lease_revoke", "config_add", "config_remove", "config_set",
        }:
            return {"ok": False, "error": "transfer_in_progress"}, []
        if typ == "get":
            return self._start_read(req_id, op, now_ms)
        if typ == "transfer_leader":
            return self._start_transfer(req_id, op, now_ms)
        if typ in {"config_add", "config_remove", "config_set"}:
            return self._start_config(req_id, op, now_ms)
        if typ not in {"put", "delete", "cas", "txn", "lease_grant", "lease_keepalive", "lease_revoke"}:
            return {"ok": False, "error": "invalid_op"}, []

        # Order any due expiry before this mutating request.  In particular,
        # a keepalive cannot resurrect a lease whose deadline has elapsed.
        expiry_msgs = self._propose_due_expiries(now_ms)
        if self.role != "leader":
            return self._not_leader_response(), expiry_msgs
        # Keepalive refreshes only the leader's monitoring deadline.  The
        # replicated entry makes the operation durable and idempotent; no
        # replica uses this timestamp to mutate state.
        if typ == "lease_keepalive":
            lease_id = str(op.get("lease_id", ""))
            if lease_id in self.leases and lease_id not in self.expiry_pending:
                self.leader_deadlines[lease_id] = now_ms + int(self.leases[lease_id]["ttl_ms"])
        self.pending[req_id] = {"kind": "mutation", "op": copy.deepcopy(op)}
        self._append_entry({"kind": "client", "req_id": req_id, "op": op})
        msgs = expiry_msgs
        msgs.extend(self._advance_commit())
        msgs.extend(self._broadcast_append())
        self._arm_leases(now_ms)
        return self._client_result(req_id, msgs)

    # ------------------------------------------------------------------
    # Message handlers

    def _handle_prevote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        granted = False
        if term > self.current_term:
            # A node may grant a PreVote while its own PreVote is in flight;
            # PreVote is not a durable vote and does not block this response.
            candidate_last = (int(p.get("last_log_term", 0)), int(p.get("last_log_index", 0)))
            my_last = (self._last_log_term(), self._last_log_index())
            fresh_contact = self.last_contact is not None and now_ms - self.last_contact < self.MIN_ELECTION_MS
            if (candidate_last >= my_last and not fresh_contact
                    and str(p.get("candidate_id", msg.src)) in _union_config(self.config)):
                granted = True
        return [Message(self.node_id, msg.src, "PreVoteResp", {
            "term": term, "vote_granted": granted, "candidate_id": p.get("candidate_id"),
        })]

    def _handle_request_vote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        candidate = str(p.get("candidate_id", msg.src))
        if term < self.current_term:
            return [Message(self.node_id, msg.src, "RequestVoteResp", {
                "term": self.current_term, "vote_granted": False,
            })]
        # An actual RequestVote supersedes any local PreVote attempt.
        self.pre_vote = False
        self.pre_votes.clear()
        preserve = False
        if term > self.current_term:
            # A forced transfer vote must not cause the old leader to forget a
            # handoff which is still in progress.
            preserve = bool(
                self.role == "leader" and self.transfer is not None
                and self.transfer.get("target") == candidate
            )
            self._step_down(now_ms, term, None, preserve_transfer=preserve)
        elif self.role == "leader" and term == self.current_term and candidate != self.node_id:
            # A same-term vote request does not by itself prove a new leader;
            # remain leader unless a valid AppendEntries arrives.
            pass
        granted = False
        if self.voted_for in (None, candidate):
            candidate_last = (int(p.get("last_log_term", 0)), int(p.get("last_log_index", 0)))
            my_last = (self._last_log_term(), self._last_log_index())
            if (candidate_last >= my_last
                    and candidate in _union_config(self.config)):
                self.voted_for = candidate
                granted = True
        # Persist term/vote before a positive vote RPC response.
        self._persist()
        if granted and p.get("force") and self._forced_transfer is None:
            self._forced_transfer = {
                "leader": msg.src, "req_id": p.get("transfer_req_id"),
            }
        return [Message(self.node_id, msg.src, "RequestVoteResp", {
            "term": self.current_term, "vote_granted": granted,
        })]

    def _handle_request_vote_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term > self.current_term:
            self._step_down(now_ms, term, None)
            return []
        if self.role != "candidate" or term != self.current_term or not p.get("vote_granted"):
            return []
        self.votes.add(msg.src)
        if self._vote_quorum(self.votes):
            return self._become_leader(now_ms)
        return []

    def _handle_prevote_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if not self.pre_vote or int(p.get("term", 0)) != self.pre_vote_term:
            return []
        if not p.get("vote_granted"):
            return []
        self.pre_votes.add(msg.src)
        if self._vote_quorum(self.pre_votes):
            return self._start_election(now_ms, force=False)
        return []

    def _handle_append_entries(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [Message(self.node_id, msg.src, "AppendEntriesResp", {
                "term": self.current_term, "success": False,
                "read_index_token": p.get("read_index_token"),
                "read_index_tokens": p.get("read_index_tokens", {}),
            })]
        # A valid current/higher-term AppendEntries establishes leadership and
        # converts a candidate/leader to follower.
        if term > self.current_term:
            self._step_down(now_ms, term, p.get("leader_id"))
        else:
            if self.role != "follower":
                self._step_down(now_ms, term, p.get("leader_id"))
            else:
                self.leader_id = p.get("leader_id")
        self.pre_vote = False
        self.pre_votes.clear()
        self._reset_leader_contact(now_ms)
        prev_i = int(p.get("prev_log_index", 0))
        prev_t = int(p.get("prev_log_term", 0))
        success = True
        conflict_index = None
        conflict_term = None
        changed = False
        if prev_i < self.snapshot_index:
            success = False
            conflict_index = self.snapshot_index + 1
        elif prev_i > self._last_log_index():
            success = False
            conflict_index = self._last_log_index() + 1
        elif prev_i > self.snapshot_index:
            prev_entry = self._entry_at(prev_i)
            if prev_entry is None or int(prev_entry["term"]) != prev_t:
                success = False
                conflict_index = prev_i
                conflict_term = prev_entry["term"] if prev_entry is not None else None
        elif prev_i == self.snapshot_index and self.snapshot_term != prev_t:
            success = False
            conflict_index = self.snapshot_index
            conflict_term = self.snapshot_term

        if success:
            for incoming in p.get("entries", []):
                idx = int(incoming["index"])
                if idx <= self.snapshot_index:
                    continue
                existing = self._entry_at(idx)
                if existing is not None:
                    if int(existing["term"]) != int(incoming["term"]):
                        # Never truncate a committed prefix.  A correct Raft
                        # leader cannot produce this case; refusing is safer
                        # than rolling back applied state.
                        if idx <= self.commit_index:
                            success = False
                            conflict_index = idx
                            break
                        self.log = [e for e in self.log if e["index"] < idx]
                        changed = True
                        existing = None
                    else:
                        continue
                if existing is None:
                    # Entries are expected contiguous.  If a gap exists, ask
                    # the leader to retry rather than creating a corrupt log.
                    if idx != self._last_log_index() + 1:
                        success = False
                        conflict_index = self._last_log_index() + 1
                        break
                    self.log.append(copy.deepcopy(incoming))
                    changed = True
            if success and changed:
                self._rebuild_config()
        leader_commit = int(p.get("leader_commit", 0))
        if success:
            self.commit_index = max(self.commit_index, min(leader_commit, self._last_log_index()))
            if self.commit_index > self.last_applied:
                self._apply_committed()
        # Log changes, term changes, and applied dedup/state must be durable
        # before a positive AppendEntries response is emitted.
        self._persist()
        match_i = prev_i + len(p.get("entries", [])) if success else prev_i
        response = {
            "term": self.current_term,
            "success": success,
            "match_index": match_i if success else None,
            "conflict_index": conflict_index,
            "conflict_term": conflict_term,
            "snapshot_index": self.snapshot_index,
            "read_index_token": p.get("read_index_token"),
            "read_index_tokens": p.get("read_index_tokens", {}),
        }
        return [Message(self.node_id, msg.src, "AppendEntriesResp", response)]

    def _handle_append_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term > self.current_term:
            self._step_down(now_ms, term, None)
            return []
        if self.role != "leader" or term != self.current_term:
            return []
        tokens = set()
        if p.get("read_index_token"):
            tokens.add(p["read_index_token"])
        tokens.update((p.get("read_index_tokens") or {}).keys())
        if p.get("success"):
            for token in tokens:
                self.read_acks.setdefault(token, set()).add(msg.src)
                if token not in self.read_tokens or not self._vote_quorum(self.read_acks[token]):
                    continue
                read_index = self.read_tokens[token]
                for req_id, pending in list(self.pending.items()):
                    if pending.get("kind") == "read" and pending.get("token") == token:
                        pending["read_index"] = read_index
                        if self.last_applied >= read_index:
                            self._finish_read(req_id)
        if not p.get("success"):
            # Conflict optimization; installing a snapshot is handled below.
            conflict = p.get("conflict_index")
            for nid in list(self.next_index):
                if nid == msg.src and conflict is not None:
                    self.next_index[nid] = max(1, min(self.next_index.get(nid, 1), int(conflict)))
            return []
        match_i = int(p.get("match_index") or 0)
        self.match_index[msg.src] = max(int(self.match_index.get(msg.src, 0)), match_i)
        self.next_index[msg.src] = self.match_index[msg.src] + 1
        msgs = self._advance_commit()
        self._arm_leases(now_ms)
        # If this acknowledgement completed transfer catch-up, send TimeoutNow.
        if self.transfer and msg.src == self.transfer.get("target"):
            if not self.transfer.get("timeout_now_sent") and self.match_index.get(msg.src, 0) >= self._last_log_index():
                msgs.extend(self._send_timeout_now(msg.src))
        return msgs

    def _handle_install_snapshot(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            return [Message(self.node_id, msg.src, "InstallSnapshotResp", {
                "term": self.current_term, "success": False,
            })]
        if term > self.current_term:
            self._step_down(now_ms, term, p.get("leader_id"))
        elif self.role != "follower":
            self._step_down(now_ms, term, p.get("leader_id"))
        else:
            self.leader_id = p.get("leader_id")
        self.pre_vote = False
        self.pre_votes.clear()
        self._reset_leader_contact(now_ms)
        snap_i = int(p.get("snapshot_index", 0))
        snap_t = int(p.get("snapshot_term", 0))
        snap = copy.deepcopy(p.get("snapshot", {}))
        if snap_i < self.snapshot_index:
            self._persist()
            return [Message(self.node_id, msg.src, "InstallSnapshotResp", {
                "term": self.current_term, "success": True, "match_index": self.snapshot_index,
            })]
        old_last_applied = self.last_applied
        self.snapshot_index = snap_i
        self.snapshot_term = snap_t
        self.snapshot = snap
        self.base_config = _snapshot_config(snap)
        if snap_i >= old_last_applied and self.commit_index <= snap_i:
            # The snapshot supersedes the complete old suffix.  Any entries
            # after it are uncommitted from this follower's perspective and
            # will be resent by the leader.
            self.log = []
        else:
            self.log = [e for e in self.log if e["index"] > snap_i]
        if snap_i >= old_last_applied:
            self._restore_state(snap)
            self.last_applied = snap_i
            self.applied_config = _copy_config(self.base_config)
            self.config = _copy_config(self.base_config)
        self.commit_index = max(self.commit_index, snap_i)
        self._rebuild_config()
        if self.last_applied < self.commit_index:
            self._apply_committed()
        # The snapshot and any resulting log/state changes are durable before
        # the successful InstallSnapshot response.
        self._persist()
        return [Message(self.node_id, msg.src, "InstallSnapshotResp", {
            "term": self.current_term, "success": True, "match_index": snap_i,
        })]

    def _handle_install_snapshot_resp(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if int(p.get("term", 0)) > self.current_term:
            self._step_down(now_ms, int(p.get("term", 0)), None)
            return []
        if self.role != "leader" or not p.get("success"):
            return []
        match_i = int(p.get("match_index") or self.snapshot_index)
        self.match_index[msg.src] = max(self.match_index.get(msg.src, 0), match_i)
        self.next_index[msg.src] = match_i + 1
        return self._advance_commit()

    def _handle_timeout_now(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        if p.get("target") not in (None, self.node_id):
            return []
        if int(p.get("term", 0)) < self.current_term:
            return []
        if self.role == "leader":
            self._step_down(now_ms, self.current_term, None)
        self._forced_transfer = {
            "leader": msg.src, "req_id": p.get("transfer_req_id"),
        }
        # TimeoutNow explicitly bypasses PreVote and fresh-leader-contact
        # restrictions.  The term/vote is persisted before RequestVote RPCs.
        return self._start_election(now_ms, force=True)

    def _handle_leader_handoff(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        req_id = p.get("transfer_req_id")
        target = p.get("leader")
        if self.transfer and self.transfer.get("req_id") == req_id and self.transfer.get("target") == target:
            response = {"ok": True, "new_leader": target}
            self.dedup[req_id] = copy.deepcopy(response)
            self._persist()
            self._queue_response(req_id, response)
            self.transfer = None
            if req_id in self.pending:
                del self.pending[req_id]
            if self.role == "leader" and int(p.get("term", 0)) > self.current_term:
                self._step_down(now_ms, int(p.get("term", 0)), target)
            else:
                self.leader_id = target
                self._reset_leader_contact(now_ms)
        return []

    def on_message(self, now_ms: int, msg: Message) -> list[Message]:
        self._ensure_clock(now_ms)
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
            # If this is the new leader of an in-progress transfer, preserve
            # the successful response before the generic step-down logic.
            if self.role == "leader" and self.transfer and msg.payload.get("leader_id") == self.transfer.get("target"):
                if int(msg.payload.get("term", 0)) > self.current_term:
                    req_id = self.transfer.get("req_id")
                    response = {"ok": True, "new_leader": self.transfer.get("target")}
                    self.dedup[req_id] = copy.deepcopy(response)
                    self._persist()
                    self._queue_response(req_id, response)
                    self.transfer = None
                    if req_id in self.pending:
                        del self.pending[req_id]
            return self._handle_append_entries(now_ms, msg)
        if kind == "AppendEntriesResp":
            return self._handle_append_resp(now_ms, msg)
        if kind == "InstallSnapshot":
            return self._handle_install_snapshot(now_ms, msg)
        if kind == "InstallSnapshotResp":
            return self._handle_install_snapshot_resp(now_ms, msg)
        if kind == "TimeoutNow":
            return self._handle_timeout_now(now_ms, msg)
        if kind == "LeaderHandoff":
            return self._handle_leader_handoff(now_ms, msg)
        return []

    # ------------------------------------------------------------------
    # Tick and public response/debug APIs

    def on_tick(self, now_ms: int) -> list[Message]:
        self._ensure_clock(now_ms)
        msgs: list[Message] = []
        if self.role == "leader":
            if self.heartbeat_due is None or now_ms >= self.heartbeat_due:
                read_tokens = {
                    p["token"]: self.read_tokens.get(p["token"], self.commit_index)
                    for p in self.pending.values()
                    if p.get("kind") == "read" and p.get("token")
                }
                msgs.extend(self._broadcast_append(read_tokens=read_tokens))
                self.heartbeat_due = now_ms + self.HEARTBEAT_MS
            # Only the leader proposes deterministic lease expiration entries.
            msgs.extend(self._propose_due_expiries(now_ms))
            if self.transfer and now_ms >= int(self.transfer["deadline"]):
                req_id = self.transfer["req_id"]
                self._queue_response(req_id, {"ok": False, "error": "transfer_timeout"})
                self.transfer = None
                if req_id in self.pending:
                    del self.pending[req_id]
            self._arm_leases(now_ms)
        else:
            if self.transfer and now_ms >= int(self.transfer["deadline"]):
                req_id = self.transfer["req_id"]
                self._queue_response(req_id, {"ok": False, "error": "transfer_timeout"})
                self.transfer = None
                if req_id in self.pending:
                    del self.pending[req_id]
            if self.election_deadline is not None and now_ms >= self.election_deadline:
                if self.role == "candidate":
                    # Abandon an unsuccessful actual election without changing
                    # the durable term; pre-vote can try the next term.
                    self.role = "follower"
                    self.votes.clear()
                    self.pre_vote = False
                    self._reset_election_timer(now_ms)
                    msgs.extend(self._start_prevote(now_ms))
                elif not self.pre_vote:
                    msgs.extend(self._start_prevote(now_ms))
                else:
                    # Retry pre-vote after its randomized timeout, without
                    # incrementing current_term or voted_for.
                    self.pre_vote = False
                    self.pre_votes.clear()
                    msgs.extend(self._start_prevote(now_ms))
        return msgs

    def poll_responses(self) -> list[tuple[str, dict[str, Any]]]:
        result = self.responses
        self.responses = []
        return result

    def debug_state(self) -> dict[str, Any]:
        members = _union_config(self.config) if self.config.get("in_joint") else sorted(self.config.get("members", []))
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
            "members": sorted(members),
            "in_joint": bool(self.config.get("in_joint")),
            "leader_id": self.leader_id,
        }

