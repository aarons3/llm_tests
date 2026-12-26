"""A deterministic, crash-safe Raft replicated MVCC key-value store.

The implementation deliberately keeps all state-machine operations in the Raft
log.  Wall-clock values are used only for RPC timers (and for deciding when the
leader should *log* a lease expiry), never for applying a state-machine entry.
"""

from __future__ import annotations

import copy
import random
from typing import Any

from sim import DiskStorage, Message


class RaftKVNode:
    """One Raft node implementing consensus and the transactional KV store."""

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
        self.node_id = node_id
        self.storage = storage
        self.rng = rng
        self.snapshot_threshold = max(1, int(snapshot_threshold))
        self.initial_members = sorted(set(cluster_members))

        # Durable Raft state.
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[dict[str, Any]] = []
        self.snapshot_index = 0
        self.snapshot_term = 0
        self.commit_index = 0
        self.last_applied = 0

        # State machine.  A KV value is a dict so its metadata is explicit.
        self.kv: dict[str, dict[str, Any]] = {}
        self.revision = 0
        self.leases: dict[str, dict[str, Any]] = {}
        self.dedup: dict[str, dict[str, Any]] = {}

        # Configuration at last_applied.  In a joint configuration members is
        # the union, while joint_old/joint_new retain the two quorums.
        self.members = list(self.initial_members)
        self.joint_old: list[str] | None = None
        self.joint_new: list[str] | None = None
        self.in_joint = False
        self.config_req_id: str | None = None
        self.config_change: str | None = None
        self.config_target: str | None = None
        self.snapshot_config = self._simple_config(self.initial_members)
        # A snapshot is a historical state-machine image, not the live state.
        # These fields are needed because live writes may advance after the
        # snapshot while the leader still has to serve lagging followers.
        self.snapshot_kv: dict[str, dict[str, Any]] = {}
        self.snapshot_revision = 0
        self.snapshot_leases: dict[str, dict[str, Any]] = {}
        self.snapshot_dedup: dict[str, dict[str, Any]] = {}

        # Volatile Raft state.
        self.role = "follower"
        self.leader_id: str | None = None
        self.match_index: dict[str, int] = {}
        self.next_index: dict[str, int] = {}
        self.votes: set[str] = set()
        self.pre_vote_term: int | None = None
        self.pre_vote_votes: set[str] = set()
        self.election_stage: str | None = None

        # Local timers.  They are initialized on the first clock observation,
        # not at time zero (the simulator can start with non-zero/skewed clocks).
        self._clock_initialized = False
        self._last_tick = 0
        self.election_elapsed = 0
        self.election_timeout = self.rng.randint(self.MIN_ELECTION_MS, self.MAX_ELECTION_MS)
        self.heartbeat_elapsed = 0
        self.leader_contact_age: int | None = None

        # Leader-only lease timers.  These are not replicated state.
        self.lease_deadlines: dict[str, int] = {}
        self.expiry_pending: set[str] = set()
        self._lease_timer_events: list[tuple[str, str, int]] = []

        # Client requests which are waiting for a log entry to apply.
        self.pending: dict[str, dict[str, Any]] = {}
        self.response_queue: list[tuple[str, dict[str, Any]]] = []
        self.config_requests: dict[str, dict[str, Any]] = {}
        self.transfer: dict[str, Any] | None = None
        self._step_down_after_apply = False

        self._load_persistent()
        if self.commit_index > self.last_applied:
            # Recover a committed suffix even if a crash happened between the
            # snapshot/image write and application of that suffix.
            self._apply_committed()
        # Also initializes a fresh node's durable state.  In particular, no RPC
        # is emitted before this write.
        self._persist()

    # ------------------------------------------------------------------
    # Persistence and serialization

    @staticmethod
    def _simple_config(
        members: list[str], req_id: str | None = None,
        change: str | None = None, target: str | None = None,
    ) -> dict[str, Any]:
        return {
            "members": sorted(set(members)),
            "joint_old": None,
            "joint_new": None,
            "in_joint": False,
            "req_id": req_id,
            "change": change,
            "target": target,
        }

    @staticmethod
    def _joint_config(
        old: list[str], new: list[str], req_id: str | None = None,
        change: str | None = None, target: str | None = None,
    ) -> dict[str, Any]:
        old_s = sorted(set(old))
        new_s = sorted(set(new))
        return {
            "members": sorted(set(old_s) | set(new_s)),
            "joint_old": old_s,
            "joint_new": new_s,
            "in_joint": True,
            "req_id": req_id,
            "change": change,
            "target": target,
        }

    def _config_from_fields(
        self, members: list[str], old: Any, new: Any, joint: Any,
        req_id: str | None = None, change: str | None = None, target: str | None = None,
    ) -> dict[str, Any]:
        if joint and old is not None and new is not None:
            return self._joint_config(list(old), list(new), req_id, change, target)
        return self._simple_config(list(members), req_id, change, target)

    def _json_kv(self) -> dict[str, Any]:
        return copy.deepcopy(self.kv)

    @staticmethod
    def _leases_to_json(leases: dict[str, dict[str, Any]]) -> dict[str, Any]:
        return {
            lid: {"ttl_ms": int(lease["ttl_ms"]), "keys": sorted(lease["keys"])}
            for lid, lease in leases.items()
        }

    def _json_leases(self) -> dict[str, Any]:
        return self._leases_to_json(self.leases)

    def _persist(self) -> None:
        """Write a complete, JSON-serializable durable image."""
        state = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": copy.deepcopy(self.log),
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "kv": self._json_kv(),
            "revision": self.revision,
            "leases": self._json_leases(),
            "dedup": copy.deepcopy(self.dedup),
            "members": sorted(set(self.members)),
            "joint_old": self.joint_old,
            "joint_new": self.joint_new,
            "in_joint": self.in_joint,
            "config_req_id": self.config_req_id,
            "config_change": self.config_change,
            "config_target": self.config_target,
            "snapshot_config": copy.deepcopy(self.snapshot_config),
            "snapshot_kv": copy.deepcopy(self.snapshot_kv),
            "snapshot_revision": self.snapshot_revision,
            "snapshot_leases": self._leases_to_json(self.snapshot_leases),
            "snapshot_dedup": copy.deepcopy(self.snapshot_dedup),
        }
        self.storage.write(state)

    def _load_persistent(self) -> None:
        data = self.storage.read() if self.storage.has_data() else None
        if not data:
            return
        self.current_term = int(data.get("current_term", 0))
        self.voted_for = data.get("voted_for")
        self.log = copy.deepcopy(data.get("log", []))
        self.snapshot_index = int(data.get("snapshot_index", 0))
        self.snapshot_term = int(data.get("snapshot_term", 0))
        self.commit_index = int(data.get("commit_index", self.snapshot_index))
        self.last_applied = int(data.get("last_applied", self.snapshot_index))
        self.kv = copy.deepcopy(data.get("kv", data.get("snapshot_kv", {})))
        self.revision = int(data.get("revision", data.get("snapshot_revision", 0)))
        current_leases_data = data.get("leases", data.get("snapshot_leases", {}))
        self.leases = {
            str(lid): {
                "ttl_ms": int(lease.get("ttl_ms", 0)),
                "keys": set(lease.get("keys", [])),
            }
            for lid, lease in current_leases_data.items()
        }
        self.dedup = copy.deepcopy(data.get("dedup", data.get("snapshot_dedup", {})))
        self.members = sorted(set(data.get("members", self.initial_members)))
        self.joint_old = data.get("joint_old")
        self.joint_new = data.get("joint_new")
        self.in_joint = bool(data.get("in_joint", False))
        self.config_req_id = data.get("config_req_id")
        self.config_change = data.get("config_change")
        self.config_target = data.get("config_target")
        self.snapshot_config = copy.deepcopy(
            data.get(
                "snapshot_config",
                self._config_from_fields(
                    self.members, self.joint_old, self.joint_new, self.in_joint
                ),
            )
        )
        self.snapshot_kv = copy.deepcopy(data.get("snapshot_kv", self.kv if self.snapshot_index == self.last_applied else {}))
        self.snapshot_revision = int(data.get("snapshot_revision", self.revision if self.snapshot_index == self.last_applied else 0))
        snapshot_leases_data = data.get("snapshot_leases")
        if snapshot_leases_data is None and self.snapshot_index == self.last_applied:
            snapshot_leases_data = data.get("leases", {})
        self.snapshot_leases = {
            str(lid): {"ttl_ms": int(lease.get("ttl_ms", 0)), "keys": set(lease.get("keys", []))}
            for lid, lease in (snapshot_leases_data or {}).items()
        }
        snapshot_dedup_data = data.get("snapshot_dedup")
        if snapshot_dedup_data is None and self.snapshot_index == self.last_applied:
            snapshot_dedup_data = data.get("dedup", {})
        self.snapshot_dedup = copy.deepcopy(snapshot_dedup_data or {})
        # A crash can happen between a write and the next tick.  Keep all
        # indexes within the durable log/snapshot bounds.
        last_index = self._last_log_info()[0]
        self.commit_index = max(self.snapshot_index, min(self.commit_index, last_index))
        self.last_applied = max(self.snapshot_index, min(self.last_applied, self.commit_index))
        if self.last_applied == self.snapshot_index and self.snapshot_index:
            # The snapshot contains the state machine at this point.
            pass

    # ------------------------------------------------------------------
    # Clock and timers

    def _ensure_clock(self, now_ms: int) -> None:
        now_ms = int(now_ms)
        if not self._clock_initialized:
            self._clock_initialized = True
            self._last_tick = now_ms
            self.election_elapsed = 0
            self.heartbeat_elapsed = 0
            self.election_timeout = self.rng.randint(self.MIN_ELECTION_MS, self.MAX_ELECTION_MS)
            return
        delta = max(0, now_ms - self._last_tick)
        self._last_tick = now_ms
        self.election_elapsed += delta
        self.heartbeat_elapsed += delta
        if self.leader_contact_age is not None:
            self.leader_contact_age += delta

    def _reset_election_timer(self) -> None:
        self.election_elapsed = 0
        self.election_timeout = self.rng.randint(self.MIN_ELECTION_MS, self.MAX_ELECTION_MS)

    def _reset_leader_contact(self) -> None:
        self.leader_contact_age = 0
        self._reset_election_timer()

    # ------------------------------------------------------------------
    # Configuration and quorum helpers

    def _last_log_info(self) -> tuple[int, int]:
        if self.log:
            return int(self.log[-1]["index"]), int(self.log[-1]["term"])
        return self.snapshot_index, self.snapshot_term

    def _entry_at(self, index: int) -> dict[str, Any] | None:
        if index <= self.snapshot_index or index <= 0:
            return None
        pos = index - self.snapshot_index - 1
        if 0 <= pos < len(self.log):
            entry = self.log[pos]
            if int(entry["index"]) == index:
                return entry
        return None

    def _config_at_index(self, index: int) -> dict[str, Any]:
        if self.snapshot_index:
            cfg = copy.deepcopy(self.snapshot_config)
        else:
            cfg = self._simple_config(self.initial_members)
        for entry in self.log:
            if int(entry["index"]) > index:
                break
            cmd = entry.get("command", {})
            if cmd.get("type") != "config":
                continue
            old = cmd.get("joint_old")
            new = cmd.get("joint_new")
            if old is not None and new is not None:
                cfg = self._joint_config(
                    list(old), list(new), cmd.get("req_id"), cmd.get("change"), cmd.get("target")
                )
            else:
                cfg = self._simple_config(
                    list(cmd.get("members", [])), cmd.get("req_id"), cmd.get("change"), cmd.get("target")
                )
        return cfg

    def _visible_config(self) -> dict[str, Any]:
        # An uncommitted joint entry is visible as the in-flight union.  An
        # uncommitted simple C_new entry is not active yet: retain the preceding
        # committed configuration so conflicting truncations roll back cleanly.
        latest: dict[str, Any] | None = None
        for entry in self.log:
            if entry.get("command", {}).get("type") == "config":
                latest = entry
        if latest is not None:
            if int(latest["index"]) > self.commit_index:
                cmd = latest.get("command", {})
                if cmd.get("joint_old") is not None and cmd.get("joint_new") is not None:
                    return self._config_at_index(int(latest["index"]))
                before = self._config_at_index(int(latest["index"]) - 1)
                if before.get("in_joint"):
                    # C_new has been appended, which is the debug phase boundary
                    # in the public contract.  Quorum tracking still uses the
                    # unfinished joint transition until this entry commits.
                    return self._simple_config(
                        list(cmd.get("members", [])), cmd.get("req_id"),
                        cmd.get("change"), cmd.get("target"),
                    )
                return self._config_at_index(self.commit_index)
            return self._config_at_index(int(latest["index"]))
        return self._config_from_fields(
            self.members, self.joint_old, self.joint_new, self.in_joint,
            self.config_req_id, self.config_change, self.config_target,
        )

    def _known_members(self) -> list[str]:
        known = set(self.initial_members) | set(self.members)
        for value in (self.joint_old, self.joint_new):
            if value:
                known.update(value)
        for entry in self.log:
            cmd = entry.get("command", {})
            if cmd.get("type") == "config":
                for key in ("members", "joint_old", "joint_new"):
                    value = cmd.get(key)
                    if value:
                        known.update(value)
        return sorted(known)

    @staticmethod
    def _majority(members: list[str]) -> int:
        return len(members) // 2 + 1

    def _joint_transition(self) -> tuple[list[str], list[str], dict[str, Any] | None] | None:
        """Return (old, new, final_entry) for an unfinished joint transition.

        The snapshot can itself be the joint entry, so its configuration is
        included as well as config entries still present in the log.
        """
        joint_cmd: dict[str, Any] | None = None
        joint_index = -1
        if self.snapshot_index and self.snapshot_config.get("in_joint"):
            joint_cmd = self.snapshot_config
            joint_index = self.snapshot_index
        final_entry: dict[str, Any] | None = None
        for entry in self.log:
            cmd = entry.get("command", {})
            if cmd.get("type") != "config":
                continue
            if cmd.get("joint_old") is not None and cmd.get("joint_new") is not None:
                joint_cmd = cmd
                joint_index = int(entry["index"])
                final_entry = None
            elif joint_cmd is not None and int(entry["index"]) > joint_index:
                if final_entry is None:
                    final_entry = entry
        if joint_cmd is None:
            return None
        if final_entry is not None and self.commit_index >= int(final_entry["index"]):
            return None
        return list(joint_cmd["joint_old"]), list(joint_cmd["joint_new"]), final_entry

    def _unfinished_simple_config(self) -> tuple[list[str], dict[str, Any]] | None:
        for entry in self.log:
            cmd = entry.get("command", {})
            if cmd.get("type") != "config" or int(entry["index"]) <= self.commit_index:
                continue
            if cmd.get("joint_old") is not None:
                continue
            before = self._config_at_index(int(entry["index"]) - 1)
            if before.get("in_joint"):
                continue  # the joint transition helper handles C_new
            return list(before["members"]), entry
        return None

    def _quorum_for_entry(self, index: int) -> dict[str, Any]:
        """Return the configuration whose quorum commits this log entry.

        While a joint transition is unfinished, every entry except the final
        C_new entry conservatively requires both quorums.  C_new itself requires
        only the new majority, after the joint entry has already committed.
        """
        transition = self._joint_transition()
        if transition is not None:
            old, new, final_entry = transition
            if final_entry is not None and index == int(final_entry["index"]):
                return self._simple_config(list(final_entry["command"].get("members", new)))
            return {"kind": "joint", "old": old, "new": new}
        simple_transition = self._unfinished_simple_config()
        if simple_transition is not None:
            old_members, _ = simple_transition
            return {"kind": "simple", "members": old_members}
        before = self._config_at_index(index - 1)
        entry = self._entry_at(index)
        cmd = entry.get("command", {}) if entry else {}
        if before.get("in_joint"):
            if cmd.get("type") == "config" and cmd.get("joint_old") is None:
                return self._simple_config(list(cmd.get("members", before["members"])))
            return {
                "kind": "joint",
                "old": list(before["joint_old"]),
                "new": list(before["joint_new"]),
            }
        if cmd.get("type") == "config" and cmd.get("joint_old") is not None:
            return {
                "kind": "joint",
                "old": list(cmd["joint_old"]),
                "new": list(cmd["joint_new"]),
            }
        return {"kind": "simple", "members": list(before["members"])}

    def _election_config(self) -> dict[str, Any]:
        transition = self._joint_transition()
        if transition is not None:
            old, new, _ = transition
            return {"kind": "joint", "old": old, "new": new}
        simple_transition = self._unfinished_simple_config()
        if simple_transition is not None:
            old_members, _ = simple_transition
            return {"kind": "simple", "members": old_members}
        return self._visible_config()

    def _has_quorum(self, voters: set[str], cfg: dict[str, Any]) -> bool:
        if cfg.get("kind") == "joint":
            old = set(cfg["old"])
            new = set(cfg["new"])
            return (
                len(voters & old) >= self._majority(sorted(old))
                and len(voters & new) >= self._majority(sorted(new))
            )
        members = set(cfg.get("members", []))
        return len(voters & members) >= self._majority(sorted(members))

    def _is_replicated(self, index: int, cfg: dict[str, Any]) -> bool:
        if cfg.get("kind") == "joint":
            old = set(cfg["old"])
            new = set(cfg["new"])
            old_count = sum(1 for nid in old if self.match_index.get(nid, 0) >= index)
            new_count = sum(1 for nid in new if self.match_index.get(nid, 0) >= index)
            return (
                old_count >= self._majority(sorted(old))
                and new_count >= self._majority(sorted(new))
            )
        members = set(cfg.get("members", []))
        count = sum(1 for nid in members if self.match_index.get(nid, 0) >= index)
        return count >= self._majority(sorted(members))

    def _current_term_committed(self) -> bool:
        if self.snapshot_index and self.snapshot_index <= self.commit_index:
            if self.snapshot_term == self.current_term:
                return True
        return any(
            int(entry["index"]) <= self.commit_index
            and int(entry["term"]) == self.current_term
            for entry in self.log
        )

    def _config_change_pending(self) -> bool:
        if self.in_joint:
            return True
        for entry in self.log:
            if int(entry["index"]) > self.commit_index:
                if entry.get("command", {}).get("type") == "config":
                    return True
        return bool(self.config_requests)

    # ------------------------------------------------------------------
    # Log and RPC construction

    def _append_entry(self, command: dict[str, Any], term: int | None = None) -> dict[str, Any]:
        index = self._last_log_info()[0] + 1
        entry = {
            "index": index,
            "term": self.current_term if term is None else term,
            "command": copy.deepcopy(command),
        }
        self.log.append(entry)
        if self.role == "leader":
            self.match_index[self.node_id] = index
        # Durable log append precedes every RPC that can carry this entry.
        self._persist()
        return entry

    def _snapshot_payload(self) -> dict[str, Any]:
        cfg = self.snapshot_config
        return {
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "kv": copy.deepcopy(self.snapshot_kv),
            "revision": self.snapshot_revision,
            "leases": self._leases_to_json(self.snapshot_leases),
            "dedup": copy.deepcopy(self.snapshot_dedup),
            "members": list(cfg.get("members", [])),
            "joint_old": cfg.get("joint_old"),
            "joint_new": cfg.get("joint_new"),
            "in_joint": bool(cfg.get("in_joint", False)),
            "snapshot_config": copy.deepcopy(cfg),
        }

    def _append_entries_message(self, dst: str) -> Message | None:
        last_index, last_term = self._last_log_info()
        nxt = self.next_index.get(dst, last_index + 1)
        if nxt > last_index + 1:
            nxt = last_index + 1
            self.next_index[dst] = nxt
        if nxt <= self.snapshot_index:
            return None
        prev_index = nxt - 1
        if prev_index == self.snapshot_index:
            prev_term = self.snapshot_term
        else:
            prev = self._entry_at(prev_index)
            if prev is None:
                # This can happen only for a stale next_index after a snapshot
                # install; restart from the snapshot instead.
                self.next_index[dst] = self.snapshot_index + 1
                return None
            prev_term = int(prev["term"])
        entries = [copy.deepcopy(e) for e in self.log if int(e["index"]) >= nxt]
        payload = {
            "term": self.current_term,
            "leader_id": self.node_id,
            "prev_log_index": prev_index,
            "prev_log_term": prev_term,
            "entries": entries,
            "leader_commit": self.commit_index,
        }
        return Message(self.node_id, dst, "AppendEntries", payload)

    def _broadcast(self) -> list[Message]:
        # Persist first: all subsequent messages are outgoing RPCs.
        self._persist()
        messages: list[Message] = []
        if self.role != "leader":
            return messages
        for dst in self._known_members():
            if dst == self.node_id:
                continue
            self.next_index.setdefault(dst, self._last_log_info()[0] + 1)
            self.match_index.setdefault(dst, 0)
            if self.next_index[dst] <= self.snapshot_index and self.snapshot_index:
                payload = {
                    "term": self.current_term,
                    "leader_id": self.node_id,
                    **self._snapshot_payload(),
                }
                messages.append(Message(self.node_id, dst, "InstallSnapshot", payload))
                continue
            msg = self._append_entries_message(dst)
            if msg is not None:
                messages.append(msg)
            elif self.next_index[dst] <= self.snapshot_index:
                # _append_entries_message adjusted next_index to snapshot+1;
                # send the snapshot on the next round if necessary.
                payload = {
                    "term": self.current_term,
                    "leader_id": self.node_id,
                    **self._snapshot_payload(),
                }
                messages.append(Message(self.node_id, dst, "InstallSnapshot", payload))
        return messages

    def _request_vote_messages(self, pre_vote: bool, force: bool = False) -> list[Message]:
        self._persist()
        term = self.pre_vote_term if pre_vote else self.current_term
        last_index, last_term = self._last_log_info()
        kind = "PreVote" if pre_vote else "RequestVote"
        messages: list[Message] = []
        for dst in self._known_members():
            if dst == self.node_id:
                continue
            payload = {
                "term": term,
                "candidate_id": self.node_id,
                "last_log_index": last_index,
                "last_log_term": last_term,
                "force": force,
            }
            messages.append(Message(self.node_id, dst, kind, payload))
        return messages

    # ------------------------------------------------------------------
    # Elections

    def _become_follower(
        self, term: int | None = None, leader_id: str | None = None,
        preserve_transfer: bool = False,
    ) -> None:
        changed = False
        if term is not None and term > self.current_term:
            self.current_term = term
            self.voted_for = None
            changed = True
        self.role = "follower"
        # A term change invalidates any previous leader hint, including a
        # leader's hint pointing to itself.
        self.leader_id = leader_id
        self.votes.clear()
        self.pre_vote_votes.clear()
        self.pre_vote_term = None
        self.election_stage = None
        self.lease_deadlines.clear()
        self.expiry_pending.clear()
        self._lease_timer_events.clear()
        if changed:
            self._persist()
        self._fail_pending(preserve_transfer=preserve_transfer)

    def _fail_pending(self, preserve_transfer: bool = False) -> None:
        preserved_req = None
        if preserve_transfer and self.transfer is not None and self.transfer.get("awaiting_handoff"):
            preserved_req = self.transfer["req_id"]
        if not self.pending:
            if preserved_req is None:
                self.transfer = None
            return
        hint = self.leader_id
        for req_id, info in list(self.pending.items()):
            if req_id == preserved_req:
                continue
            if req_id in self.dedup:
                response = copy.deepcopy(self.dedup[req_id])
            else:
                response = {"ok": False, "error": "not_leader", "leader_hint": hint}
            self._queue_response(req_id, response)
            self.pending.pop(req_id, None)
        self.config_requests.clear()
        # A transfer is also represented in pending while it is active.  Only
        # a target-initiated handoff may remain pending for confirmation.
        if preserved_req is None:
            self.transfer = None

    def _start_prevote(self) -> list[Message]:
        if self.role == "leader":
            return []
        self.role = "candidate"
        self.election_stage = "prevote"
        self.pre_vote_term = self.current_term + 1
        self.pre_vote_votes = {self.node_id}
        self.votes.clear()
        self._reset_election_timer()
        messages = self._request_vote_messages(pre_vote=True)
        # A one-node cluster can complete its pre-vote without network I/O.
        if self._has_quorum(self.pre_vote_votes, self._election_config()):
            return self._start_actual_election()
        return messages

    def _candidate_allowed(self, cfg: dict[str, Any]) -> bool:
        if cfg.get("kind") == "joint":
            return self.node_id in set(cfg["old"]) | set(cfg["new"])
        return self.node_id in set(cfg.get("members", []))

    def _start_actual_election(self) -> list[Message]:
        cfg = self._election_config()
        if not self._candidate_allowed(cfg):
            self.role = "follower"
            self.election_stage = None
            self.pre_vote_term = None
            self.pre_vote_votes.clear()
            self._reset_election_timer()
            return []
        self.role = "candidate"
        self.election_stage = "vote"
        self.current_term += 1
        self.voted_for = self.node_id
        self.leader_id = None
        self.votes = {self.node_id}
        self.pre_vote_term = None
        self.pre_vote_votes.clear()
        self._reset_election_timer()
        # This write is deliberately before RequestVote messages.
        self._persist()
        cfg = self._election_config()
        if self._has_quorum(self.votes, cfg) and self._candidate_allowed(cfg):
            return self._become_leader()
        return self._request_vote_messages(pre_vote=False)

    def _become_leader(self) -> list[Message]:
        cfg = self._election_config()
        if not self._candidate_allowed(cfg):
            self.role = "follower"
            self.election_stage = None
            self.voted_for = None
            self.votes.clear()
            self._reset_election_timer()
            self._persist()
            self._fail_pending()
            return []
        self.role = "leader"
        self.leader_id = self.node_id
        self.election_stage = None
        self.pre_vote_term = None
        self.votes.clear()
        self.lease_deadlines.clear()
        self.expiry_pending.clear()
        now = self._last_tick
        for lid, lease in self.leases.items():
            self.lease_deadlines[lid] = now + int(lease["ttl_ms"])
        last_index = self._last_log_info()[0]
        for nid in self._known_members():
            self.next_index[nid] = last_index + 1
            self.match_index[nid] = last_index if nid == self.node_id else 0
        self.match_index[self.node_id] = last_index
        self.heartbeat_elapsed = 0
        # A current-term no-op is the commit/read barrier for a new leader.
        self._append_entry({"type": "noop"})
        outgoing = self._advance_commit()
        outgoing.extend(self._broadcast())
        return outgoing

    def _complete_prevote_if_possible(self) -> list[Message]:
        if self.role != "candidate" or self.election_stage != "prevote":
            return []
        cfg = self._election_config()
        if self._has_quorum(self.pre_vote_votes, cfg) and self._candidate_allowed(cfg):
            return self._start_actual_election()
        if self._has_quorum(self.pre_vote_votes, cfg) and not self._candidate_allowed(cfg):
            self.role = "follower"
            self.election_stage = None
            self.pre_vote_term = None
            self.pre_vote_votes.clear()
            self._reset_election_timer()
        return []

    def _complete_election_if_possible(self) -> list[Message]:
        if self.role != "candidate" or self.election_stage != "vote":
            return []
        cfg = self._election_config()
        if self._has_quorum(self.votes, cfg) and self._candidate_allowed(cfg):
            return self._become_leader()
        if self._has_quorum(self.votes, cfg) and not self._candidate_allowed(cfg):
            self.role = "follower"
            self.election_stage = None
            self.votes.clear()
            self._reset_election_timer()
        return []

    # ------------------------------------------------------------------
    # State-machine primitives

    @staticmethod
    def _strict_equal(a: Any, b: Any) -> bool:
        # bool is an int subclass in Python, so type equality is intentional.
        # Recurse through JSON containers as well, so [True] does not equal
        # [1] merely because Python's container equality uses == recursively.
        if type(a) is not type(b):
            return False
        if isinstance(a, list):
            return len(a) == len(b) and all(
                RaftKVNode._strict_equal(x, y) for x, y in zip(a, b)
            )
        if isinstance(a, dict):
            return a.keys() == b.keys() and all(
                RaftKVNode._strict_equal(a[k], b[k]) for k in a
            )
        return a == b

    @staticmethod
    def _ordered_compare(a: Any, b: Any, op: str) -> bool:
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

    def _detach_from_lease(self, key: str) -> None:
        item = self.kv.get(key)
        if item is None:
            return
        lid = item.get("lease_id")
        if lid is not None and lid in self.leases:
            self.leases[lid]["keys"].discard(key)

    def _put_state(self, key: str, value: Any, lease_id: str | None, mod_revision: int) -> None:
        old = self.kv.get(key)
        self._detach_from_lease(key)
        version = 1 if old is None else int(old.get("version", 0)) + 1
        self.kv[key] = {
            "value": copy.deepcopy(value),
            "mod_revision": mod_revision,
            "version": version,
            "lease_id": lease_id,
        }
        if lease_id is not None and lease_id in self.leases:
            self.leases[lease_id]["keys"].add(key)

    def _delete_state(self, key: str) -> bool:
        if key not in self.kv:
            return False
        self._detach_from_lease(key)
        del self.kv[key]
        return True

    def _get_response(self, key: str) -> dict[str, Any]:
        item = self.kv.get(key)
        if item is None:
            return {"ok": True, "found": False, "value": None}
        return {"ok": True, "found": True, "value": copy.deepcopy(item["value"])}

    def _compare_value(self, item: dict[str, Any] | None, predicate: dict[str, Any]) -> bool:
        target = predicate.get("target")
        op = predicate.get("op", "=")
        expected = predicate.get("value")
        if item is None:
            if target == "exists":
                actual: Any = False
            elif target == "version" or target == "mod_revision":
                actual = 0
            elif target == "value":
                actual = None
            else:
                return False
        else:
            if target == "exists":
                actual = True
            elif target == "version":
                actual = int(item.get("version", 0))
            elif target == "mod_revision":
                actual = int(item.get("mod_revision", 0))
            elif target == "value":
                actual = item.get("value")
            else:
                return False
        if op in ("=", "!="):
            equal = self._strict_equal(actual, expected)
            return equal if op == "=" else not equal
        return self._ordered_compare(actual, expected, op)

    def _execute_simple(self, op: dict[str, Any]) -> dict[str, Any]:
        typ = op.get("type")
        if typ == "put":
            key = op.get("key")
            lid = op.get("lease_id")
            if lid is not None and lid not in self.leases:
                return {"ok": False, "error": "lease_not_found"}
            self.revision += 1
            self._put_state(key, op.get("value"), lid, self.revision)
            return {"ok": True, "value": copy.deepcopy(op.get("value"))}
        if typ == "delete":
            key = op.get("key")
            existed = key in self.kv
            if existed:
                self.revision += 1
                self._delete_state(key)
            return {"ok": True, "existed": existed}
        if typ == "cas":
            key = op.get("key")
            item = self.kv.get(key)
            previous = item.get("value") if item is not None else None
            if self._strict_equal(previous, op.get("expected")):
                self.revision += 1
                # CAS has no lease attachment argument, so it detaches any old
                # lease just like a put with lease_id=None.
                self._put_state(key, op.get("new"), None, self.revision)
                return {"ok": True, "swapped": True, "previous": copy.deepcopy(previous)}
            return {"ok": True, "swapped": False, "previous": copy.deepcopy(previous)}
        if typ == "get":
            return self._get_response(op.get("key"))
        if typ == "lease_grant":
            lid = op.get("lease_id")
            ttl = op.get("ttl_ms")
            if isinstance(ttl, bool) or not isinstance(ttl, int) or ttl <= 0:
                return {"ok": False, "error": "invalid_ttl"}
            if lid in self.leases:
                return {"ok": False, "error": "lease_exists"}
            self.leases[lid] = {"ttl_ms": ttl, "keys": set()}
            return {"ok": True, "lease_id": lid, "ttl_ms": ttl}
        if typ == "lease_keepalive":
            lid = op.get("lease_id")
            if lid not in self.leases:
                return {"ok": False, "error": "lease_not_found"}
            return {"ok": True, "lease_id": lid, "ttl_ms": int(self.leases[lid]["ttl_ms"])}
        if typ == "lease_revoke":
            return self._revoke_lease(op.get("lease_id"))
        return {"ok": False, "error": "unsupported_op"}

    def _revoke_lease(self, lid: str) -> dict[str, Any]:
        if lid not in self.leases:
            return {"ok": True, "revoked": False, "deleted_keys": []}
        lease = self.leases[lid]
        attached = set(lease["keys"])
        deleted: list[str] = []
        for key in sorted(attached):
            item = self.kv.get(key)
            if item is not None and item.get("lease_id") == lid:
                del self.kv[key]
                deleted.append(key)
        lease["keys"].clear()
        del self.leases[lid]
        if deleted:
            self.revision += 1
        return {"ok": True, "revoked": True, "deleted_keys": deleted}

    def _expire_lease(self, lid: str) -> None:
        if lid not in self.leases:
            return
        lease = self.leases[lid]
        attached = set(lease["keys"])
        deleted = 0
        for key in sorted(attached):
            item = self.kv.get(key)
            if item is not None and item.get("lease_id") == lid:
                del self.kv[key]
                deleted += 1
        lease["keys"].clear()
        del self.leases[lid]
        if deleted:
            self.revision += 1
        self.lease_deadlines.pop(lid, None)
        self.expiry_pending.discard(lid)

    def _execute_txn(self, op: dict[str, Any]) -> dict[str, Any]:
        compares = op.get("compare", [])
        succeeded = True
        for predicate in compares:
            if not self._compare_value(self.kv.get(predicate.get("key")), predicate):
                succeeded = False
                break
        branch = op.get("success" if succeeded else "failure", [])
        if not isinstance(branch, list):
            return {"ok": False, "error": "invalid_txn"}
        # Validate every lease reference in the selected branch before changing
        # anything.  Thus an unknown lease aborts the whole transaction.
        for sub in branch:
            if not isinstance(sub, dict):
                return {"ok": False, "error": "invalid_txn"}
            if sub.get("type") == "put":
                lid = sub.get("lease_id")
                if lid is not None and lid not in self.leases:
                    return {"ok": False, "error": "lease_not_found"}
            elif sub.get("type") not in ("put", "delete", "get", "cas"):
                return {"ok": False, "error": "invalid_txn"}

        work_kv = copy.deepcopy(self.kv)
        work_leases = copy.deepcopy(self.leases)
        work_revision = self.revision
        mutated = False
        responses: list[dict[str, Any]] = []

        # Use temporary state-machine helpers without touching the real state.
        saved_kv, saved_leases, saved_revision = self.kv, self.leases, self.revision
        self.kv, self.leases, self.revision = work_kv, work_leases, work_revision
        try:
            for sub in branch:
                typ = sub.get("type")
                if typ == "put":
                    if not mutated:
                        self.revision += 1
                        mutated = True
                    self._put_state(
                        sub.get("key"), sub.get("value"), sub.get("lease_id"), self.revision
                    )
                    responses.append({"ok": True, "value": copy.deepcopy(sub.get("value"))})
                elif typ == "delete":
                    existed = sub.get("key") in self.kv
                    if existed:
                        if not mutated:
                            self.revision += 1
                            mutated = True
                        self._delete_state(sub.get("key"))
                    responses.append({"ok": True, "existed": existed})
                elif typ == "get":
                    responses.append(self._get_response(sub.get("key")))
                elif typ == "cas":
                    key = sub.get("key")
                    item = self.kv.get(key)
                    previous = item.get("value") if item is not None else None
                    if self._strict_equal(previous, sub.get("expected")):
                        if not mutated:
                            self.revision += 1
                            mutated = True
                        self._put_state(key, sub.get("new"), None, self.revision)
                        responses.append(
                            {"ok": True, "swapped": True, "previous": copy.deepcopy(previous)}
                        )
                    else:
                        responses.append(
                            {"ok": True, "swapped": False, "previous": copy.deepcopy(previous)}
                        )
        finally:
            # If there was a mutation, the temporary objects are the new state;
            # otherwise discard them and retain the original objects.
            if mutated:
                self.kv, self.leases, self.revision = work_kv, work_leases, self.revision
            else:
                self.kv, self.leases, self.revision = saved_kv, saved_leases, saved_revision
        return {"ok": True, "succeeded": succeeded, "responses": responses}

    def _execute_client(self, op: dict[str, Any]) -> dict[str, Any]:
        if op.get("type") == "txn":
            return self._execute_txn(op)
        return self._execute_simple(op)

    # ------------------------------------------------------------------
    # Apply, client completion, snapshots

    def _queue_response(self, req_id: str, response: dict[str, Any]) -> None:
        # req_id identifies one logical invocation; never emit two different
        # completion records for it (an error followed by a retry's success).
        self.response_queue = [
            (rid, old) for rid, old in self.response_queue if rid != req_id
        ]
        self.response_queue.append((req_id, copy.deepcopy(response)))

    def _complete_client_at_apply(self, req_id: str | None, response: dict[str, Any]) -> None:
        if req_id is None:
            return
        self.dedup[req_id] = copy.deepcopy(response)
        if self.role == "leader" and req_id in self.pending:
            self._queue_response(req_id, response)
            self.pending.pop(req_id, None)
            self.config_requests.pop(req_id, None)

    def _append_final_config(self, joint_entry: dict[str, Any]) -> bool:
        if self.role != "leader":
            return False
        cmd = joint_entry.get("command", {})
        new_members = list(cmd.get("joint_new", cmd.get("members", [])))
        # Do not duplicate a final entry which is already in the log.  A
        # compacted joint snapshot has no joint entry left in the log.
        seen_joint = int(joint_entry["index"]) <= self.snapshot_index
        for entry in self.log:
            c = entry.get("command", {})
            if c.get("type") != "config":
                continue
            if c.get("joint_old") is not None and c.get("joint_new") is not None:
                if int(entry["index"]) == int(joint_entry["index"]):
                    seen_joint = True
                continue
            if seen_joint and sorted(set(c.get("members", []))) == sorted(set(new_members)):
                return False
        final_cmd = {
            "type": "config",
            "members": sorted(set(new_members)),
            "joint_old": None,
            "joint_new": None,
            "req_id": cmd.get("req_id"),
            "change": cmd.get("change", "config_set"),
            "target": cmd.get("target"),
        }
        self._append_entry(final_cmd)
        return True

    def _apply_committed(self) -> list[Message]:
        if self.last_applied >= self.commit_index:
            return []
        outgoing: list[Message] = []
        changed = False
        while self.last_applied < self.commit_index:
            index = self.last_applied + 1
            entry = self._entry_at(index)
            if entry is None:
                # This indicates an invalid durable image; do not apply a
                # different entry or advance the state machine blindly.
                break
            self.last_applied = index
            changed = True
            cmd = entry.get("command", {})
            typ = cmd.get("type")
            before_cfg = self._config_at_index(index - 1)
            if typ == "client":
                response = self._execute_client(cmd.get("op", {}))
                self._complete_client_at_apply(cmd.get("req_id"), response)
                if self.role == "leader" and cmd.get("op", {}).get("type") in (
                    "lease_grant",
                    "lease_keepalive",
                ) and response.get("ok"):
                    self._lease_timer_events.append(
                        (cmd["op"]["type"], cmd["op"].get("lease_id"), int(response.get("ttl_ms", 0)))
                    )
            elif typ == "read_barrier":
                response = self._execute_client(cmd.get("op", {"type": "get"}))
                self._complete_client_at_apply(cmd.get("req_id"), response)
            elif typ == "lease_expire":
                self._expire_lease(cmd.get("lease_id"))
            elif typ == "config":
                old = cmd.get("joint_old")
                new = cmd.get("joint_new")
                if old is not None and new is not None:
                    cfg = self._joint_config(
                        list(old), list(new), cmd.get("req_id"), cmd.get("change"), cmd.get("target")
                    )
                    self.config_req_id = cmd.get("req_id")
                    self.config_change = cmd.get("change")
                    self.config_target = cmd.get("target")
                    self.members = cfg["members"]
                    self.joint_old = cfg["joint_old"]
                    self.joint_new = cfg["joint_new"]
                    self.in_joint = True
                    # The leader finishes a committed joint change by appending
                    # C_new.  This is a log operation, not a state-machine
                    # transition, and is persisted before replication starts.
                    if self.role == "leader" and self._append_final_config(entry):
                        outgoing.extend(self._broadcast())
                else:
                    new_members = sorted(set(cmd.get("members", [])))
                    self.config_req_id = cmd.get("req_id")
                    self.config_change = cmd.get("change")
                    self.config_target = cmd.get("target")
                    self.members = new_members
                    self.joint_old = None
                    self.joint_new = None
                    self.in_joint = False
                    # A simple entry following a joint entry is the completion
                    # of that client request.  (Standalone simple entries are
                    # also handled for recovered/legacy logs.)
                    req_id = cmd.get("req_id")
                    if req_id is not None:
                        response = {"ok": True, "members": new_members}
                        self.dedup[req_id] = copy.deepcopy(response)
                        if self.role == "leader" and req_id in self.pending:
                            self._queue_response(req_id, response)
                            self.pending.pop(req_id, None)
                            self.config_requests.pop(req_id, None)
                        if self.role == "leader" and self.node_id not in new_members:
                            self._step_down_after_apply = True
                # Keep the applied configuration fields synchronized even for
                # a simple entry with no client request.
                if self.in_joint:
                    self.members = sorted(set(self.joint_old or []) | set(self.joint_new or []))
            # Lease expiry/revoke timer bookkeeping is local only.
            if typ == "client" and cmd.get("op", {}).get("type") == "lease_revoke":
                self.lease_deadlines.pop(cmd["op"].get("lease_id"), None)
                self.expiry_pending.discard(cmd["op"].get("lease_id"))
            if self.last_applied - self.snapshot_index >= self.snapshot_threshold:
                self._compact_snapshot()
        if changed:
            self._persist()
        # Process timer events only after the deterministic state-machine apply.
        # The clock is used solely to arm the leader's local expiry timer.
        if self.role == "leader" and self._lease_timer_events:
            now = self._last_tick
            for action, lid, ttl in self._lease_timer_events:
                if lid in self.leases and ttl > 0:
                    self.lease_deadlines[lid] = now + ttl
            self._lease_timer_events.clear()
        if self._step_down_after_apply and self.role == "leader":
            # Propagate the committed C_new before leaving.  Otherwise a new
            # cluster whose old servers have crashed could remain stuck in the
            # joint election quorum even though C_new is already committed.
            self._step_down_after_apply = False
            outgoing.extend(self._broadcast())
            self.leader_id = None
            self._become_follower()
        return outgoing

    def _compact_snapshot(self) -> None:
        if self.last_applied <= self.snapshot_index:
            return
        entry = self._entry_at(self.last_applied)
        if entry is None:
            return
        self.snapshot_index = self.last_applied
        self.snapshot_term = int(entry["term"])
        self.snapshot_config = self._config_from_fields(
            self.members, self.joint_old, self.joint_new, self.in_joint,
            self.config_req_id, self.config_change, self.config_target,
        )
        self.snapshot_kv = copy.deepcopy(self.kv)
        self.snapshot_revision = self.revision
        self.snapshot_leases = copy.deepcopy(self.leases)
        self.snapshot_dedup = copy.deepcopy(self.dedup)
        self.log = [e for e in self.log if int(e["index"]) > self.snapshot_index]
        self._persist()

    def _advance_commit(self) -> list[Message]:
        if self.role != "leader":
            return []
        last_index = self._last_log_info()[0]
        # Figure 8: only a current-term entry can directly advance commit_index.
        # Once it is quorum-replicated, all preceding entries are committed too.
        candidate = None
        for index in range(last_index, self.commit_index, -1):
            entry = self._entry_at(index)
            if entry is None or int(entry["term"]) != self.current_term:
                continue
            if self._is_replicated(index, self._quorum_for_entry(index)):
                candidate = index
                break
        if candidate is not None:
            transition = self._joint_transition()
            if transition is not None:
                old, new, final_entry = transition
                if final_entry is not None and candidate == int(final_entry["index"]):
                    # C_new uses only the new quorum.  Do not let that commit
                    # implicitly commit intervening entries which still require
                    # the old AND new quorums.
                    dual = {"kind": "joint", "old": old, "new": new}
                    for index in range(self.commit_index + 1, candidate):
                        if not self._is_replicated(index, dual):
                            candidate = None
                            break
        if candidate is None:
            return []
        self.commit_index = candidate
        return self._apply_committed()

    # ------------------------------------------------------------------
    # Client API

    def _not_leader(self) -> dict[str, Any]:
        return {"ok": False, "error": "not_leader", "leader_hint": self.leader_id}

    def _logged_request(self, req_id: str) -> dict[str, Any] | None:
        """Find an existing replicated invocation of a client request id."""
        for entry in reversed(self.log):
            cmd = entry.get("command", {})
            if cmd.get("req_id") == req_id:
                return entry
        return None

    def client_request(
        self, now_ms: int, req_id: str, op: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, list[Message]]:
        self._ensure_clock(now_ms)
        if self.role != "leader":
            return self._not_leader(), []
        if req_id in self.dedup:
            self.response_queue = [
                (rid, response) for rid, response in self.response_queue if rid != req_id
            ]
            return copy.deepcopy(self.dedup[req_id]), []
        if req_id in self.pending:
            return None, []
        logged = self._logged_request(req_id)
        if logged is not None:
            # The response may already be available, but dedup is checked above
            # for the usual case.  A joint config entry deliberately has no
            # response until its final C_new entry applies.
            if req_id not in self.pending:
                cmd = logged.get("command", {})
                self.pending[req_id] = {
                    "op": copy.deepcopy(op),
                    "index": logged["index"],
                    "kind": cmd.get("type", "client"),
                }
                if cmd.get("type") == "config" and cmd.get("joint_old") is not None:
                    self.config_requests[req_id] = {
                        "old": list(cmd["joint_old"]),
                        "new": list(cmd["joint_new"]),
                        "change": cmd.get("change", "config_set"),
                    }
            outgoing = self._apply_committed()
            outgoing.extend(self._broadcast())
            outgoing.extend(self._advance_commit())
            return None, outgoing
        if not isinstance(op, dict):
            return {"ok": False, "error": "invalid_op"}, []
        typ = op.get("type")
        paused = {
            "put",
            "delete",
            "cas",
            "txn",
            "lease_grant",
            "lease_keepalive",
            "lease_revoke",
            "config_add",
            "config_remove",
            "config_set",
        }
        if self.transfer is not None and typ in paused:
            return {"ok": False, "error": "transfer_in_progress"}, []
        if typ == "transfer_leader":
            if self.transfer is not None:
                return {"ok": False, "error": "transfer_in_progress"}, []
            return self._start_transfer(now_ms, req_id, op)
        if typ == "config_set" or typ in ("config_add", "config_remove"):
            # Validate the requested result before reporting a busy cluster;
            # in particular an empty replacement always has a precise error.
            if typ == "config_set":
                new_members = op.get("members")
                if isinstance(new_members, list) and not new_members:
                    return {"ok": False, "error": "cannot_remove_last"}, []
                if not isinstance(new_members, list):
                    return {"ok": False, "error": "invalid_config"}, []
                if any(not isinstance(x, str) or not x for x in new_members):
                    return {"ok": False, "error": "invalid_config"}, []
                new_members = sorted(set(new_members))
                old_members = sorted(set(self.members))
                change = "config_set"
                target = None
            elif typ == "config_add":
                target = op.get("node_id")
                if not isinstance(target, str) or not target:
                    return {"ok": False, "error": "invalid_target"}, []
                new_members = sorted(set(self.members) | {target})
                old_members = sorted(set(self.members))
                change = "config_add"
            else:
                target = op.get("node_id")
                if not isinstance(target, str) or not target:
                    return {"ok": False, "error": "invalid_target"}, []
                new_members = sorted(set(self.members) - {target})
                if not new_members:
                    return {"ok": False, "error": "cannot_remove_last"}, []
                old_members = sorted(set(self.members))
                change = "config_remove"
            if self._config_change_pending() or not self._current_term_committed():
                return {"ok": False, "error": "config_in_progress"}, []
            command = {
                "type": "config",
                "members": new_members,
                "joint_old": old_members,
                "joint_new": new_members,
                "req_id": req_id,
                "change": change,
                "target": target,
            }
            entry = self._append_entry(command)
            self.pending[req_id] = {"op": copy.deepcopy(op), "index": entry["index"], "kind": "config"}
            self.config_requests[req_id] = {
                "old": old_members,
                "new": new_members,
                "change": change,
            }
            outgoing = self._broadcast()
            outgoing.extend(self._advance_commit())
            return None, outgoing
        if typ == "get":
            command = {"type": "read_barrier", "req_id": req_id, "op": copy.deepcopy(op)}
        elif typ in ("put", "delete", "cas", "txn", "lease_grant", "lease_keepalive", "lease_revoke"):
            command = {"type": "client", "req_id": req_id, "op": copy.deepcopy(op)}
        else:
            return {"ok": False, "error": "unsupported_op"}, []
        entry = self._append_entry(command)
        self.pending[req_id] = {"op": copy.deepcopy(op), "index": entry["index"], "kind": typ}
        outgoing = self._broadcast()
        outgoing.extend(self._advance_commit())
        return None, outgoing

    def _start_transfer(
        self, now_ms: int, req_id: str, op: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, list[Message]]:
        target = op.get("target")
        visible = self._visible_config()
        members = set(visible.get("members", []))
        if not isinstance(target, str) or target == self.node_id or target not in members:
            return {"ok": False, "error": "invalid_target"}, []
        self.transfer = {
            "req_id": req_id,
            "target": target,
            "deadline": int(now_ms) + self.TRANSFER_TIMEOUT_MS,
            "timeout_sent": False,
            "last_timeout_sent": None,
        }
        self.pending[req_id] = {"op": copy.deepcopy(op), "kind": "transfer"}
        self.next_index[target] = 1
        self.match_index[target] = 0
        # Catch the target up from the beginning, using snapshot install when
        # the leader has compacted its log.
        return None, self._broadcast()

    def poll_responses(self) -> list[tuple[str, dict[str, Any]]]:
        result = self.response_queue
        self.response_queue = []
        return result

    # ------------------------------------------------------------------
    # Message handlers

    def _handle_prevote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        candidate = p.get("candidate_id")
        granted = False
        vote_cfg = self._election_config()
        if vote_cfg.get("kind") == "joint":
            allowed_voters = set(vote_cfg["old"]) | set(vote_cfg["new"])
        else:
            allowed_voters = set(vote_cfg.get("members", []))
        candidate_in_config = candidate in allowed_voters
        if (
            term > self.current_term
            and candidate_in_config
            and self._log_up_to_date(int(p.get("last_log_index", 0)), int(p.get("last_log_term", 0)))
        ):
            fresh_contact = self.leader_contact_age is not None and self.leader_contact_age < self.MIN_ELECTION_MS
            if not fresh_contact:
                granted = True
        # Pre-vote never changes current_term or voted_for.  The extra persist
        # also makes the persistence-before-RPC rule explicit for grant replies.
        self._persist()
        return [Message(self.node_id, msg.src, "PreVoteResp", {
            "term": term,
            "vote_granted": granted,
            "pre_vote": True,
        })]

    def _handle_request_vote(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        candidate = p.get("candidate_id")
        if term < self.current_term:
            self._persist()
            return [Message(self.node_id, msg.src, "RequestVoteResp", {
                "term": self.current_term, "vote_granted": False,
            })]
        if term > self.current_term:
            # Complete a successful handoff before the generic step-down fails
            # outstanding requests.
            handoff = self.transfer is not None and self.transfer.get("target") == msg.src
            if handoff:
                # Do not report success until the target actually becomes a
                # leader and sends AppendEntries/InstallSnapshot.
                self.transfer["awaiting_handoff"] = True
            self._become_follower(
                term=term, leader_id=msg.src if handoff else None,
                preserve_transfer=handoff,
            )
        granted = False
        vote_cfg = self._election_config()
        if vote_cfg.get("kind") == "joint":
            allowed_voters = set(vote_cfg["old"]) | set(vote_cfg["new"])
        else:
            allowed_voters = set(vote_cfg.get("members", []))
        candidate_in_config = candidate in allowed_voters
        if candidate_in_config and self._log_up_to_date(int(p.get("last_log_index", 0)), int(p.get("last_log_term", 0))):
            if self.voted_for is None or self.voted_for == candidate:
                granted = True
        if granted:
            self.voted_for = candidate
            self._reset_election_timer()
            # A vote is not leader contact; only AppendEntries/InstallSnapshot
            # refresh leader_contact_age for the PreVote freshness check.
        # A granted vote is durable and must be written before the response RPC.
        self._persist()
        return [Message(self.node_id, msg.src, "RequestVoteResp", {
            "term": self.current_term,
            "vote_granted": granted,
            "force": bool(p.get("force", False)),
        })]

    def _log_up_to_date(self, candidate_index: int, candidate_term: int) -> bool:
        my_index, my_term = self._last_log_info()
        return (candidate_term, candidate_index) >= (my_term, my_index)

    def _handle_prevote_resp(self, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term > self.current_term and self.transfer is not None and self.transfer.get("target") == msg.src:
            self.transfer["awaiting_handoff"] = True
            self._become_follower(term=term, leader_id=msg.src, preserve_transfer=True)
            return []
        if self.role != "candidate" or self.election_stage != "prevote":
            return []
        if self.pre_vote_term != term:
            return []
        if p.get("vote_granted"):
            self.pre_vote_votes.add(msg.src)
        return self._complete_prevote_if_possible()

    def _handle_request_vote_resp(self, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term > self.current_term:
            handoff = self.transfer is not None and self.transfer.get("target") == msg.src
            if handoff:
                self.transfer["awaiting_handoff"] = True
            self._become_follower(
                term=term, leader_id=msg.src if handoff else None,
                preserve_transfer=handoff,
            )
            return []
        if self.role != "candidate" or self.election_stage != "vote" or term != self.current_term:
            return []
        if p.get("vote_granted"):
            self.votes.add(msg.src)
        return self._complete_election_if_possible()

    def _handle_append_entries(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            self._persist()
            return [Message(self.node_id, msg.src, "AppendEntriesResp", {
                "term": self.current_term, "success": False,
            })]
        if (
            self.transfer is not None and self.transfer.get("target") == msg.src
            and term >= self.current_term
            and (term > self.current_term or p.get("leader_id") == msg.src)
        ):
            self._complete_transfer_success(msg.src)
        if term > self.current_term:
            self._become_follower(term=term, leader_id=p.get("leader_id"))
        else:
            self.role = "follower"
            self.election_stage = None
            self.pre_vote_term = None
            self.pre_vote_votes.clear()
            self.votes.clear()
            self.lease_deadlines.clear()
            self.expiry_pending.clear()
            self.leader_id = p.get("leader_id", self.leader_id)
            self._fail_pending()
        self.leader_id = p.get("leader_id", self.leader_id)
        self._reset_leader_contact()

        prev_index = int(p.get("prev_log_index", 0))
        prev_term = int(p.get("prev_log_term", 0))
        entries = copy.deepcopy(p.get("entries", []))
        success = False
        conflict_index = prev_index + 1
        if prev_index == self.snapshot_index:
            if prev_term == self.snapshot_term:
                success = True
        elif prev_index == 0:
            success = True
        else:
            prev = self._entry_at(prev_index)
            if prev is not None and int(prev["term"]) == prev_term:
                success = True
            elif prev is not None:
                conflict_index = prev_index
        if not success:
            self._persist()
            return [Message(self.node_id, msg.src, "AppendEntriesResp", {
                "term": self.current_term,
                "success": False,
                "conflict_index": conflict_index,
            })]

        log_changed = False
        incoming_last = prev_index
        for offset, raw in enumerate(entries):
            index = int(raw.get("index", prev_index + offset + 1))
            incoming_last = index
            if index <= self.snapshot_index:
                continue
            existing = self._entry_at(index)
            if existing is not None:
                if int(existing["term"]) != int(raw.get("term", 0)):
                    # Only a same-index term mismatch authorizes truncation.
                    self.log = [e for e in self.log if int(e["index"]) < index]
                    self.log.append(copy.deepcopy(raw))
                    log_changed = True
                # Same-term entries are never replaced, even if a malformed
                # sender supplied a different command.
                continue
            if index == self._last_log_info()[0] + 1:
                self.log.append(copy.deepcopy(raw))
                log_changed = True
            else:
                # A gap is not a valid AppendEntries prefix.
                success = False
                break
        if log_changed:
            self._persist()
        leader_commit = int(p.get("leader_commit", 0))
        commit_limit = incoming_last
        if leader_commit > self.commit_index:
            self.commit_index = max(self.commit_index, min(leader_commit, commit_limit))
        self._apply_committed()
        self._persist()
        return [Message(self.node_id, msg.src, "AppendEntriesResp", {
            "term": self.current_term,
            "success": success,
            "match_index": incoming_last if success else None,
            "conflict_index": conflict_index,
        })]

    def _handle_append_resp(self, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term > self.current_term:
            handoff = self.transfer is not None and self.transfer.get("target") == msg.src
            if handoff:
                self.transfer["awaiting_handoff"] = True
            self._become_follower(
                term=term, leader_id=msg.src if handoff else None,
                preserve_transfer=handoff,
            )
            return []
        if self.role != "leader" or term != self.current_term:
            return []
        dst = msg.src
        if p.get("success"):
            match = int(p.get("match_index", 0) or 0)
            if match > self.match_index.get(dst, 0):
                self.match_index[dst] = match
            self.next_index[dst] = self.match_index.get(dst, 0) + 1
            outgoing = self._advance_commit()
            last_index = self._last_log_info()[0]
            if self.next_index.get(dst, last_index + 1) <= last_index:
                self._persist()
                msg_out = self._append_entries_message(dst)
                if msg_out is not None:
                    outgoing.append(msg_out)
            return outgoing
        # Log inconsistency: back off, or use the follower's conflict hint.
        conflict = int(p.get("conflict_index", 0) or 0)
        old_next = self.next_index.get(dst, self._last_log_info()[0] + 1)
        new_next = max(1, min(old_next - 1, conflict if conflict > 0 else old_next - 1))
        self.next_index[dst] = new_next
        self._persist()
        msg_out = self._append_entries_message(dst)
        return [msg_out] if msg_out is not None else []

    def _handle_install_snapshot(self, now_ms: int, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term < self.current_term:
            self._persist()
            return [Message(self.node_id, msg.src, "InstallSnapshotResp", {
                "term": self.current_term, "success": False,
            })]
        if (
            self.transfer is not None and self.transfer.get("target") == msg.src
            and term >= self.current_term
            and (term > self.current_term or p.get("leader_id") == msg.src)
        ):
            self._complete_transfer_success(msg.src)
        if term > self.current_term:
            self._become_follower(term=term, leader_id=p.get("leader_id"))
        else:
            self.role = "follower"
            self.leader_id = p.get("leader_id", self.leader_id)
            self._fail_pending()
        self.leader_id = p.get("leader_id", self.leader_id)
        self._reset_leader_contact()
        index = int(p.get("snapshot_index", 0))
        snap_term = int(p.get("snapshot_term", 0))
        if index <= self.snapshot_index:
            self._persist()
            return [Message(self.node_id, msg.src, "InstallSnapshotResp", {
                "term": self.current_term, "success": True, "match_index": self.snapshot_index,
            })]
        # Do not rewind a state machine which has already applied beyond the
        # snapshot.  The leader can instead use the existing log prefix.
        if index <= self.last_applied:
            existing = self._entry_at(index)
            match = index if existing is not None and int(existing["term"]) == snap_term else self._last_log_info()[0]
            self._persist()
            return [Message(self.node_id, msg.src, "InstallSnapshotResp", {
                "term": self.current_term, "success": True, "match_index": match,
            })]
        cfg = self._config_from_fields(
            list(p.get("members", self.members)),
            p.get("joint_old"), p.get("joint_new"), p.get("in_joint", False),
        )
        if "snapshot_config" in p:
            cfg = copy.deepcopy(p["snapshot_config"])
        self.snapshot_index = index
        self.snapshot_term = snap_term
        self.snapshot_config = cfg
        self.snapshot_kv = copy.deepcopy(p.get("kv", {}))
        self.snapshot_revision = int(p.get("revision", 0))
        self.snapshot_leases = {
            str(lid): {"ttl_ms": int(lease.get("ttl_ms", 0)), "keys": set(lease.get("keys", []))}
            for lid, lease in p.get("leases", {}).items()
        }
        self.snapshot_dedup = copy.deepcopy(p.get("dedup", {}))
        self.kv = copy.deepcopy(self.snapshot_kv)
        self.revision = self.snapshot_revision
        self.leases = copy.deepcopy(self.snapshot_leases)
        self.dedup = copy.deepcopy(self.snapshot_dedup)
        self.members = list(cfg["members"])
        self.joint_old = cfg.get("joint_old")
        self.joint_new = cfg.get("joint_new")
        self.in_joint = bool(cfg.get("in_joint", False))
        self.config_req_id = cfg.get("req_id")
        self.config_change = cfg.get("change")
        self.config_target = cfg.get("target")
        # If the old log has the same snapshot term at its boundary it can be
        # retained; otherwise discard it and let the leader send later entries.
        old_boundary = next((e for e in self.log if int(e["index"]) == index), None)
        if old_boundary is not None and int(old_boundary["term"]) == snap_term:
            self.log = [e for e in self.log if int(e["index"]) > index]
            self.commit_index = max(index, min(self.commit_index, self._last_log_info()[0]))
        else:
            self.log = []
            # No old committed suffix can survive an incompatible snapshot.
            self.commit_index = index
        self.last_applied = index
        self.lease_deadlines.clear()
        self.expiry_pending.clear()
        self._persist()
        # If retained entries were already committed, apply them now rather
        # than leaving commit_index ahead of the restored state machine.
        self._apply_committed()
        return [Message(self.node_id, msg.src, "InstallSnapshotResp", {
            "term": self.current_term, "success": True, "match_index": index,
        })]

    def _handle_install_resp(self, msg: Message) -> list[Message]:
        p = msg.payload
        term = int(p.get("term", 0))
        if term > self.current_term:
            handoff = self.transfer is not None and self.transfer.get("target") == msg.src
            if handoff:
                self.transfer["awaiting_handoff"] = True
            self._become_follower(
                term=term, leader_id=msg.src if handoff else None,
                preserve_transfer=handoff,
            )
            return []
        if self.role != "leader" or term != self.current_term:
            return []
        if p.get("success"):
            dst = msg.src
            match = int(p.get("match_index", 0) or 0)
            self.match_index[dst] = max(self.match_index.get(dst, 0), match)
            self.next_index[dst] = self.match_index[dst] + 1
            return self._advance_commit()
        return []

    def _complete_transfer_success(self, target: str) -> None:
        if self.transfer is None:
            return
        req_id = self.transfer["req_id"]
        self.transfer = None
        self.pending.pop(req_id, None)
        self._queue_response(req_id, {"ok": True, "new_leader": target})
        self.leader_id = target

    def _handle_timeout_now(self, now_ms: int, msg: Message) -> list[Message]:
        # TimeoutNow is the explicit leadership-transfer bypass of Pre-Vote.
        # Use the sender's term as well: a target which has missed elections
        # must not reject the handoff with a term older than the old leader.
        requested_term = int(msg.payload.get("term", 0))
        # Duplicate TimeoutNow packets must not repeatedly increment the target
        # term after it has already voted for itself.
        if requested_term > 0 and requested_term <= self.current_term and self.voted_for == self.node_id:
            return []
        self._fail_pending()
        if not self._candidate_allowed(self._election_config()):
            self.role = "follower"
            self.election_stage = None
            self._reset_election_timer()
            return []
        self.role = "candidate"
        self.election_stage = "vote"
        forced_term = max(self.current_term + 1, requested_term)
        self.current_term = forced_term
        self.voted_for = self.node_id
        self.leader_id = None
        self.votes = {self.node_id}
        self.pre_vote_term = None
        self.pre_vote_votes.clear()
        self._reset_election_timer()
        self._persist()
        if self._has_quorum(self.votes, self._election_config()):
            return self._become_leader()
        return self._request_vote_messages(pre_vote=False, force=True)

    def on_message(self, now_ms: int, msg: Message) -> list[Message]:
        self._ensure_clock(now_ms)
        kind = msg.kind
        if kind == "PreVote":
            return self._handle_prevote(now_ms, msg)
        if kind == "RequestVote":
            return self._handle_request_vote(now_ms, msg)
        if kind == "PreVoteResp":
            return self._handle_prevote_resp(msg)
        if kind == "RequestVoteResp":
            return self._handle_request_vote_resp(msg)
        if kind == "AppendEntries":
            return self._handle_append_entries(now_ms, msg)
        if kind == "AppendEntriesResp":
            return self._handle_append_resp(msg)
        if kind == "InstallSnapshot":
            return self._handle_install_snapshot(now_ms, msg)
        if kind == "InstallSnapshotResp":
            return self._handle_install_resp(msg)
        if kind == "TimeoutNow":
            return self._handle_timeout_now(now_ms, msg)
        return []

    # ------------------------------------------------------------------
    # Tick driver

    def on_tick(self, now_ms: int) -> list[Message]:
        self._ensure_clock(now_ms)
        outgoing: list[Message] = []
        if (
            self.role != "leader" and self.transfer is not None
            and int(now_ms) >= int(self.transfer["deadline"])
        ):
            req_id = self.transfer["req_id"]
            self.transfer = None
            self.pending.pop(req_id, None)
            self._queue_response(req_id, {"ok": False, "error": "transfer_timeout"})
        if (
            self.role != "leader" and self.transfer is not None
            and self.transfer.get("awaiting_handoff")
        ):
            # The target already forced an election.  Wait for its leadership
            # RPC or the original deadline rather than starting a competing
            # election on the old leader.
            return outgoing
        if self.role == "leader":
            # A committed joint config may have been restored by a crash or by
            # a new leader; finish it before accepting another config change.
            if self.in_joint and not any(
                e.get("command", {}).get("type") == "config"
                and e.get("command", {}).get("joint_old") is None
                and int(e["index"]) > self.commit_index
                for e in self.log
            ):
                joint = next(
                    (e for e in reversed(self.log)
                     if e.get("command", {}).get("type") == "config"
                     and e.get("command", {}).get("joint_old") is not None
                     and int(e["index"]) <= self.commit_index),
                    None,
                )
                if joint is None and self.snapshot_config.get("in_joint") and self.snapshot_index <= self.commit_index:
                    # The joint entry itself may have been compacted.  Its
                    # snapshot configuration retains the request metadata.
                    joint = {
                        "index": self.snapshot_index,
                        "command": copy.deepcopy(self.snapshot_config),
                    }
                if joint is not None:
                    if self._append_final_config(joint):
                        outgoing.extend(self._broadcast())
            # Leader-local lease expiration: only this action can cause replicas
            # to delete a lease, and it does so through a committed log entry.
            expiry_appended = False
            for lid, deadline in list(self.lease_deadlines.items()):
                if lid in self.leases and int(now_ms) >= deadline and lid not in self.expiry_pending:
                    self._append_entry({"type": "lease_expire", "lease_id": lid})
                    self.expiry_pending.add(lid)
                    expiry_appended = True
            if expiry_appended:
                outgoing.extend(self._broadcast())
            if self.transfer is not None:
                tr = self.transfer
                if int(now_ms) >= int(tr["deadline"]):
                    req_id = tr["req_id"]
                    self.transfer = None
                    self.pending.pop(req_id, None)
                    self._queue_response(req_id, {"ok": False, "error": "transfer_timeout"})
                else:
                    target = tr["target"]
                    last_index = self._last_log_info()[0]
                    if not tr["timeout_sent"] and self.match_index.get(target, 0) >= last_index:
                        self._persist()
                        outgoing.append(Message(self.node_id, target, "TimeoutNow", {
                            "term": self.current_term + 1,
                        }))
                        tr["timeout_sent"] = True
                        tr["last_timeout_sent"] = int(now_ms)
                    elif tr["timeout_sent"] and (
                        tr.get("last_timeout_sent") is None
                        or int(now_ms) - int(tr["last_timeout_sent"]) >= self.HEARTBEAT_MS
                    ):
                        # Retry TimeoutNow if the target crashed or a packet was
                        # lost, while still respecting the overall deadline.
                        self._persist()
                        outgoing.append(Message(self.node_id, target, "TimeoutNow", {
                            "term": self.current_term + 1,
                        }))
                        tr["last_timeout_sent"] = int(now_ms)
            if self.heartbeat_elapsed >= self.HEARTBEAT_MS:
                self.heartbeat_elapsed = 0
                outgoing.extend(self._broadcast())
            # A single-node leader may be able to commit a newly appended lease
            # expiry or final config entry without waiting for another RPC.
            # Always check, since _broadcast() is empty for a one-node cluster.
            outgoing.extend(self._advance_commit())
            return outgoing

        if self.election_elapsed >= self.election_timeout:
            if self.transfer is not None:
                # An unrelated election cancels an unconfirmed handoff.
                self._fail_pending()
            if self.election_stage == "prevote":
                # No pre-vote quorum: back off and try a fresh pre-vote later.
                self.role = "follower"
                self.election_stage = None
                self.pre_vote_term = None
                self.pre_vote_votes.clear()
                self._reset_election_timer()
            else:
                outgoing.extend(self._start_prevote())
        return outgoing

    # ------------------------------------------------------------------
    # Debugging

    def debug_state(self) -> dict[str, Any]:
        last_index, last_term = self._last_log_info()
        cfg = self._visible_config()
        return {
            "node_id": self.node_id,
            "role": self.role,
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "last_log_index": last_index,
            "last_log_term": last_term,
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "log_length": len(self.log),
            "members": sorted(set(cfg.get("members", []))),
            "in_joint": bool(cfg.get("in_joint", False)),
            "leader_id": self.leader_id,
            # Additional read-only telemetry is useful for MVCC/lease tests.
            "revision": self.revision,
            "kv": copy.deepcopy(self.kv),
            "leases": self._json_leases(),
            "dedup": copy.deepcopy(self.dedup),
        }
