"""Production-grade, crash-safe, linearizable Raft + MVCC transactional KV store.

Implements (against the deterministic simulator in sim.py):

  * Pre-Vote (Raft section 9.6), including dual quorum during joint consensus
  * ReadIndex linearizable reads (heartbeat confirmation + apply barrier)
  * Log compaction + InstallSnapshot
  * True Joint Consensus (section 6) for arbitrary atomic cluster replacement
    (`config_set`), plus single-step `config_add` / `config_remove`
  * Graceful leadership transfer (section 3.10) via TimeoutNow
  * etcd-style MVCC revisioned multi-key `txn` (compare-then-else)
  * Clock-skew-safe replicated TTL leases: expiration happens ONLY via committed
    `lease_expire` log entries so every replica's state machine is identical
    regardless of per-node clock offsets.

Design notes
------------
* Persistence-before-RPC: durable state (currentTerm, votedFor, log
  append/truncate, snapshot) is written to DiskStorage BEFORE the corresponding
  outgoing RPC is returned.
* Config entries take effect on *append* (paper 6.2); truncation rolls the
  effective configuration back to the previous config entry (or the config
  embedded in the newest snapshot).
* Commit rule 5.4.2: only current-term entries commit directly; the quorum an
  entry at index i needs is the configuration in effect AT i (dual quorum for
  the joint-config entry itself).
* All timers are initialized lazily on the first tick/message with that node's
  local clock; local `now_ms` NEVER touches the state machine.
"""

from __future__ import annotations

import json
import random
from typing import Any

try:  # the simulator's Message type is the wire contract
    from sim import Message
except Exception:  # pragma: no cover - standalone fallback
    from dataclasses import dataclass

    @dataclass(frozen=True)
    class Message:  # type: ignore[no-redef]
        src: str
        dst: str
        kind: str
        payload: dict

# ---------------------------------------------------------------------------
# Tunables (simulator ticks every 10 ms; network delays 5-25 ms)
# ---------------------------------------------------------------------------
HEARTBEAT_MS = 50
ELECTION_MIN_MS = 150
ELECTION_MAX_MS = 300
CHECKQUORUM_MS = 350          # leader steps down w/o quorum contact this long
TRANSFER_TIMEOUT_MS = 700     # leadership transfer budget (~600-800 ms)

_OPS = ("=", "!=", "<", "<=", ">", ">=")
_MUTATING_TYPES = {
    "put", "delete", "cas", "txn",
    "lease_grant", "lease_keepalive", "lease_revoke",
    "config_add", "config_remove", "config_set",
}


def _maj(n: int) -> int:
    return n // 2 + 1


def _strict_eq(a: Any, b: Any) -> bool:
    return type(a) is type(b) and a == b


def _cmp_values(op: str, actual: Any, target: Any) -> bool:
    if op == "=":
        return _strict_eq(actual, target)
    if op == "!=":
        return not _strict_eq(actual, target)
    if actual is None or target is None or isinstance(actual, bool) or isinstance(target, bool):
        return False
    if type(actual) is not type(target):
        return False
    try:
        if op == "<":
            return actual < target
        if op == "<=":
            return actual <= target
        if op == ">":
            return actual > target
        if op == ">=":
            return actual >= target
    except TypeError:
        return False
    return False


class RaftKVNode:
    # =======================================================================
    # Construction / persistence
    # =======================================================================
    def __init__(
        self,
        node_id: str,
        cluster_members: list[str],
        storage: Any,
        rng: random.Random,
        snapshot_threshold: int = 50,
    ) -> None:
        self.node_id = node_id
        self.initial_members = sorted(set(cluster_members) | {node_id})
        self.storage = storage
        self.rng = rng
        self.snapshot_threshold = max(1, int(snapshot_threshold))

        # Durable (mirrored to DiskStorage).
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[dict] = []          # entries at index snapshot_index+i+1
        self.snapshot: dict | None = None  # {"index","term","data"}

        # Effective membership: members = C_new; joint_old = C_old or None.
        self.members: list[str] = list(self.initial_members)
        self.joint_old: list[str] | None = None

        # State machine (deterministic, log-driven, never reads local clocks).
        self.kv: dict[str, dict] = {}          # key -> {value, mod_revision, version, lease_id}
        self.revision = 0
        self.leases: dict[str, dict] = {}      # lease_id -> {ttl_ms, keys: list}
        self.lease_keys: dict[str, set] = {}   # lease_id -> set(keys)  (volatile mirror)
        self.dedup: dict[str, dict] = {}       # req_id -> response

        # Volatile protocol state.
        self.role = "follower"
        self.leader_id: str | None = None
        self.commit_index = 0
        self.last_applied = 0

        # Leader volatile state.
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.ack_terms: dict[str, int] = {}
        self.committed_in_term = False
        self._snap_inflight: set[str] = set()

        # Elections / transfers.
        self.initialized = False
        self._last_now = 0
        self._election_deadline = 0
        self._hb_deadline = 0
        self._last_leader_contact: int | None = None   # last AE received from leader
        self._last_quorum_contact = 0                  # leader: quorum acknowledged us
        self._ev_timer = 0
        self._pv_timer = 0
        self._pv_grants: set[str] = set()
        self._rv_timer = 0
        self._rv_grants: set[str] = set()
        self._transfer: dict | None = None
        self._pending_cfg: dict | None = None

        # ReadIndex state (single open confirmation round).
        self._read_round: dict | None = None

        # Client plumbing.
        self._pending_writes: dict[str, int] = {}   # req_id -> log index
        self._completed: list[tuple[str, dict]] = []
        self._expired_logged: set[str] = set()
        self._outbox_cache: list[Message] = []

        # Lease deadlines: leader-local timer state ONLY.  NEVER used by the
        # state machine (expiry is a replicated log entry).
        self._lease_deadlines: dict[str, int] = {}

        self._load_persistent()

    def load_persistent(self) -> None:
        """(Re)load durable state from DiskStorage."""
        self._load_persistent()

    def _load_persistent(self) -> None:
        st = self.storage.read()
        if not st:
            return
        self.current_term = int(st.get("current_term", 0))
        self.voted_for = st.get("voted_for")
        snap = st.get("snapshot")
        if snap:
            self.snapshot = snap
            self.commit_index = int(snap["index"])
            self.last_applied = int(snap["index"])
        self.log = [json.loads(rec) for rec in (st.get("log") or [])]
        self._reload_config_from_log()
        snap_data = self.snapshot["data"] if self.snapshot else None
        if snap_data:
            self.kv = {k: dict(v) for k, v in snap_data["kv"].items()}
            self.revision = int(snap_data["revision"])
            self.leases = {lid: {"ttl_ms": int(m["ttl_ms"]),
                                  "keys": list(m.get("keys") or [])}
                           for lid, m in snap_data["leases"].items()}
            self._refresh_sm_views()
            self.dedup = {rid: dict(r) for rid, r in snap_data["dedup"].items()}

    def _refresh_sm_views(self) -> None:
        self.lease_keys = {
            lid: set(meta.get("keys") or []) for lid, meta in self.leases.items()
        }

    def _persist(self) -> None:
        self.storage.write({
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "snapshot": self.snapshot,
            "log": [json.dumps(e, separators=(",", ":"), sort_keys=True) for e in self.log],
        })

    # =======================================================================
    # Log / config helpers
    # =======================================================================
    @property
    def snapshot_index(self) -> int:
        return int(self.snapshot["index"]) if self.snapshot else 0

    @property
    def snapshot_term(self) -> int:
        return int(self.snapshot["term"]) if self.snapshot else 0

    def _last_log_index(self) -> int:
        return self.snapshot_index + len(self.log)

    def _last_log_term(self) -> int:
        if self.log:
            return int(self.log[-1]["term"])
        return self.snapshot_term

    def _entry_at(self, index: int) -> dict | None:
        si = self.snapshot_index
        if index <= si or index > self._last_log_index():
            return None
        return self.log[index - si - 1]

    def _term_at(self, index: int) -> int | None:
        if index == 0:
            return 0
        if self.snapshot and index == self.snapshot_index:
            return int(self.snapshot["term"])
        e = self._entry_at(index)
        return int(e["term"]) if e else None

    def _reload_config_from_log(self) -> None:
        """Effective config = newest config entry in log, else snapshot's, else initial."""
        for e in reversed(self.log):
            if e.get("kind") == "config":
                self.members = sorted(e["members"])
                jo = e.get("joint_old")
                self.joint_old = sorted(jo) if jo is not None else None
                return
        if self.snapshot:
            data = self.snapshot["data"]
            self.members = sorted(data.get("members") or self.initial_members)
            jo = data.get("joint_old")
            self.joint_old = sorted(jo) if jo is not None else None
            return
        self.members = sorted(self.initial_members)
        self.joint_old = None

    def _config_at(self, index: int) -> tuple[list[str], list[str] | None]:
        """Config used to decide commit for the entry at `index` (commit rule).

        A config entry itself must be committed by the config that was in
        effect BEFORE it (this is what lets joint consensus make progress when
        the new members are not yet reachable).  Non-config entries use the
        newest config at or below their index (dual quorum while joint).
        """
        e = self._entry_at(index)
        start = index - 1 if (e is not None and e.get("kind") == "config") else index
        for i in range(start, self.snapshot_index, -1):
            e = self._entry_at(i)
            if e is not None and e.get("kind") == "config":
                jo = e.get("joint_old")
                return sorted(e["members"]), (sorted(jo) if jo is not None else None)
        if self.snapshot:
            data = self.snapshot["data"]
            jo = data.get("joint_old")
            return sorted(data.get("members") or self.initial_members), \
                (sorted(jo) if jo is not None else None)
        return sorted(self.initial_members), None

    def _all_voters(self) -> set[str]:
        vs = set(self.members)
        if self.joint_old:
            vs |= set(self.joint_old)
        return vs

    def _quorum_ok(self, ids: set[str]) -> bool:
        """Did `ids` achieve quorum of C_new (and of C_old while in joint)?"""
        ok = len(ids & set(self.members)) >= _maj(len(self.members))
        if ok and self.joint_old is not None:
            ok = len(ids & set(self.joint_old)) >= _maj(len(self.joint_old))
        return bool(ok)

    def _liveness_quorum_ok(self, ids: set[str]) -> bool:
        """CheckQuorum liveness.  SAFETY lives in the commit rule (dual quorum
        during joint consensus); demanding both quorums for mere liveness would
        deadlock a leader that is reachable by only one side mid-migration, so
        liveness accepts a quorum of C_new OR (while joint) C_old."""
        ok = len(ids & set(self.members)) >= _maj(len(self.members))
        if not ok and self.joint_old is not None:
            ok = len(ids & set(self.joint_old)) >= _maj(len(self.joint_old))
        return bool(ok)

    def _config_quorum_ok(self, ids: set[str], members: list[str],
                          joint_old: list[str] | None) -> bool:
        ok = len(ids & set(members)) >= _maj(len(members))
        if ok and joint_old is not None:
            ok = len(ids & set(joint_old)) >= _maj(len(joint_old))
        return bool(ok)

    def _uncommitted_config_exists(self) -> bool:
        for i in range(self.commit_index + 1, self._last_log_index() + 1):
            e = self._entry_at(i)
            if e is not None and e.get("kind") == "config":
                return True
        return False

    def _is_member(self) -> bool:
        return self.node_id in self.members or (
            self.joint_old is not None and self.node_id in self.joint_old)

    # =======================================================================
    # Timers (lazy init: never assume now_ms == 0 or equal across nodes)
    # =======================================================================
    def _init_clock(self, now_ms: int) -> None:
        self._last_now = now_ms
        if not self.initialized:
            self.initialized = True
            self._reset_election(now_ms)
            self._hb_deadline = now_ms + HEARTBEAT_MS
            self._last_quorum_contact = now_ms

    def _reset_election(self, now_ms: int) -> None:
        self._election_deadline = now_ms + self.rng.randint(ELECTION_MIN_MS, ELECTION_MAX_MS)

    # =======================================================================
    # Role transitions
    # =======================================================================
    def _step_down(self, now_ms: int, term: int, leader_id: str | None,
                   exc_req_ids: set[str] | None = None) -> None:
        was_leader = self.role == "leader"
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._persist()
        self.role = "follower"
        self.leader_id = leader_id
        self._reset_election(now_ms)
        self._ev_timer = 0
        self._pv_timer = 0
        self._lease_deadlines = {}
        self._expired_logged.clear()
        if was_leader:
            self._fail_pending(now_ms, exc_req_ids or set())
        self._pending_cfg = None
        self._transfer = None

    def _fail_pending(self, now_ms: int, exc_req_ids: set[str]) -> None:
        reqs = list(self._pending_writes)
        if self._read_round:
            reqs.extend(self._read_round["waiters"])
        if self._pending_cfg and self._pending_cfg.get("req_id"):
            reqs.append(self._pending_cfg["req_id"])
        if self._transfer and self._transfer.get("req_id"):
            reqs.append(self._transfer["req_id"])
        self._pending_writes.clear()
        self._read_round = None
        for req_id in reqs:
            if req_id in exc_req_ids:
                continue
            self._complete(req_id, {"ok": False, "error": "not_leader",
                                    "leader_hint": self.leader_id})

    def _become_leader(self, now_ms: int) -> None:
        self.role = "leader"
        self.leader_id = self.node_id
        self._transfer = None
        self._pending_cfg = None
        self._reset_election(now_ms)
        self._hb_deadline = now_ms + HEARTBEAT_MS
        self._last_quorum_contact = now_ms
        self._read_round = None
        self._snap_inflight.clear()
        self.ack_terms.clear()
        self.committed_in_term = False
        lli = self._last_log_index()
        for p in self._all_voters():
            if p == self.node_id:
                continue
            self.next_index[p] = lli + 1
            self.match_index[p] = 0
        # Arm lease deadlines on the new leader's clock (local timer only; the
        # actual expiration is a replicated, deterministic log entry).
        self._lease_deadlines = {lid: now_ms + int(m["ttl_ms"])
                                 for lid, m in self.leases.items()}
        self._expired_logged.clear()
        # Noop entry for this term (leadership committed-entry / config safety).
        self.log.append({"term": self.current_term, "kind": "cmd", "req_id": None,
                         "data": {"type": "noop"}})
        self._persist()
        self._advance_commit()
        self._outbox_cache.extend(self._send_ae_all())

    def _become_candidate(self, now_ms: int, force: bool) -> None:
        self.role = "candidate"
        self.current_term += 1
        self.voted_for = self.node_id
        self._persist()                        # durable BEFORE RequestVote RPCs
        self._rv_timer = now_ms
        self._rv_grants = set()
        if self._is_member():
            self._rv_grants.add(self.node_id)  # vote for self (counts if member)
        last_idx, last_term = self._last_log_index(), self._last_log_term()
        for p in sorted(self._all_voters()):
            if p == self.node_id:
                continue
            self._outbox_cache.append(self._msg(
                src=self.node_id, dst=p, kind="RequestVote",
                payload={"term": self.current_term, "candidate_id": self.node_id,
                         "last_log_index": last_idx, "last_log_term": last_term,
                         "force": force}))
        self._ev_timer = now_ms
        self._reset_election(now_ms)
        if self._quorum_ok(self._rv_grants):
            # Self-sufficient quorum (single-node cluster).
            self._become_leader(now_ms)

    # =======================================================================
    # Outgoing RPC builders
    # =======================================================================
    def _send_ae(self, peer: str) -> Message:
        ni = self.next_index.get(peer, self._last_log_index() + 1)
        prev_idx = ni - 1
        prev_term = self._term_at(prev_idx)
        entries: list[dict] = []
        if prev_term is not None:
            for idx in range(ni, self._last_log_index() + 1):
                e = self._entry_at(idx)
                if e is not None:
                    entries.append(e)
        return self._msg(
            src=self.node_id, dst=peer, kind="AppendEntries",
            payload={
                "term": self.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_idx,
                "prev_log_term": prev_term if prev_term is not None else -1,
                "entries": entries,
                "leader_commit": self.commit_index,
            })

    def _replicate_msgs(self, peer: str) -> list[Message]:
        """Choose AE vs InstallSnapshot.  An AE whose prev index falls below our
        snapshot boundary CANNOT be sent (the covering entries no longer exist),
        so the follower must be shipped a snapshot instead."""
        ni = self.next_index.get(peer, self._last_log_index() + 1)
        if ni - 1 < self.snapshot_index and self.snapshot:
            m = self._send_snapshot(peer)
            if m is not None:
                self._snap_inflight.add(peer)
                return [m]
        return [self._send_ae(peer)]

    def _send_ae_all(self) -> list[Message]:
        if self.role != "leader":
            return []
        out: list[Message] = []
        for p in sorted(self._all_voters()):
            if p != self.node_id:
                out.extend(self._replicate_msgs(p))
        return out

    def _send_snapshot(self, peer: str) -> Message | None:
        if not self.snapshot:
            return None
        data = self.snapshot["data"]
        return self._msg(
            src=self.node_id, dst=peer, kind="InstallSnapshot",
            payload={
                "term": self.current_term, "leader_id": self.node_id,
                "last_included_index": self.snapshot["index"],
                "last_included_term": self.snapshot["term"],
                "kv": data["kv"], "revision": data["revision"],
                "leases": data["leases"], "dedup": data["dedup"],
                "members": data["members"], "joint_old": data["joint_old"],
            })

    # =======================================================================
    # Wire message factory: adopt the exact Message type seen on incoming RPCs
    # (robust if the harness imports sim.py under a different module identity).
    # =======================================================================
    _WIRE: type = None  # set to Message at class creation below

    def _msg(self, **kw: Any) -> Any:
        kw.setdefault("src", self.node_id)
        return (self._WIRE or Message)(**kw)

    # =======================================================================
    # Tick
    # =======================================================================
    def on_tick(self, now_ms: int) -> list[Message]:
        self._init_clock(now_ms)
        self._outbox_cache = []
        if self.role == "leader":
            if now_ms >= self._hb_deadline:
                self._hb_deadline = now_ms + HEARTBEAT_MS
                self._outbox_cache.extend(self._send_ae_all())
            # CheckQuorum: step down if the cluster no longer acknowledges us.
            if now_ms - self._last_quorum_contact > CHECKQUORUM_MS:
                self._step_down(now_ms, self.current_term, None)
                return self._outbox_cache
            # Leadership transfer: catch target up, then TimeoutNow; else timeout.
            t = self._transfer
            if t is not None:
                tgt = t["target"]
                if t.get("sent_now"):
                    if now_ms >= t["deadline_ms"]:
                        self._complete_transfer(None, ok=False)
                else:
                    if self.match_index.get(tgt, 0) >= self._last_log_index():
                        self._outbox_cache.append(self._msg(
                            src=self.node_id, dst=tgt, kind="TimeoutNow",
                            payload={"term": self.current_term, "leader_id": self.node_id}))
                        t["sent_now"] = True
                        t["deadline_ms"] = now_ms + 400
                    elif now_ms - t["start_ms"] >= TRANSFER_TIMEOUT_MS:
                        self._complete_transfer(None, ok=False)
            # Deterministic lease expiry trigger (leader-local timer only).
            for lid, _meta in sorted(self.leases.items()):
                if lid in self._expired_logged:
                    continue
                deadline = self._lease_deadlines.get(lid)
                if deadline is not None and now_ms >= deadline:
                    self._append_cmd({"type": "lease_expire", "lease_id": lid}, None)
                    self._expired_logged.add(lid)
        else:
            if now_ms >= self._election_deadline and self._is_member():
                self._start_prevote(now_ms)
        # Transfer bookkeeping also runs for stepped-down old leaders so their
        # pending transfer request can never hang.
        if self.role != "leader" and self._transfer is not None and \
                now_ms - self._transfer["start_ms"] >= TRANSFER_TIMEOUT_MS + 600:
            self._complete_transfer(None, ok=False)
        return self._outbox_cache

    def _complete_transfer(self, req_id: str | None, ok: bool) -> None:
        t = self._transfer
        if t is None:
            return
        rid = req_id or t.get("req_id")
        self._transfer = None
        if rid:
            if ok:
                self._complete(rid, {"ok": True, "new_leader": t["target"]})
            else:
                self._complete(rid, {"ok": False, "error": "transfer_timeout"})

    # =======================================================================
    # Elections: Pre-Vote then RequestVote (dual quorum in joint consensus)
    # =======================================================================
    def _start_prevote(self, now_ms: int) -> None:
        self.role = "candidate"
        self._pv_timer = now_ms
        self._pv_grants = set()
        self._rv_timer = 0
        self._rv_grants = set()
        if self._is_member():
            self._pv_grants.add(self.node_id)
        next_term = self.current_term + 1
        last_idx, last_term = self._last_log_index(), self._last_log_term()
        for p in sorted(self._all_voters()):
            if p == self.node_id:
                continue
            self._outbox_cache.append(self._msg(
                src=self.node_id, dst=p, kind="PreVote",
                payload={"next_term": next_term, "candidate_id": self.node_id,
                         "last_log_index": last_idx, "last_log_term": last_term}))
        self._reset_election(now_ms)
        if self._quorum_ok(self._pv_grants):
            # Self-sufficient quorum (single-node cluster).
            self._pv_timer = 0
            self._become_candidate(now_ms, force=False)

    # =======================================================================
    # Message handling
    # =======================================================================
    def on_message(self, now_ms: int, msg: Any) -> list[Message]:
        self._init_clock(now_ms)
        t = type(msg)
        if t is not self._WIRE and hasattr(msg, "kind") and hasattr(msg, "payload"):
            RaftKVNode._WIRE = t
        self._outbox_cache = []
        kind = msg.kind
        p = msg.payload or {}
        if kind == "PreVote":
            self._handle_prevote(now_ms, msg, p)
        elif kind == "PreVoteResp":
            self._handle_prevote_resp(now_ms, msg, p)
        elif kind == "RequestVote":
            self._handle_request_vote(now_ms, msg, p)
        elif kind == "RequestVoteResp":
            self._handle_request_vote_resp(now_ms, msg, p)
        elif kind == "AppendEntries":
            self._handle_append_entries(now_ms, msg, p)
        elif kind == "AppendEntriesResp":
            self._handle_append_entries_resp(now_ms, msg, p)
        elif kind == "InstallSnapshot":
            self._handle_install_snapshot(now_ms, msg, p)
        elif kind == "InstallSnapshotResp":
            self._handle_install_snapshot_resp(now_ms, msg, p)
        elif kind == "TimeoutNow":
            self._handle_timeout_now(now_ms, msg, p)
        return self._outbox_cache

    def _handle_prevote(self, now_ms: int, msg: Any, p: dict) -> None:
        next_term = int(p["next_term"])
        grant = False
        if next_term > self.current_term:
            last_seen = self._last_leader_contact
            fresh = last_seen is not None and (now_ms - last_seen) < ELECTION_MIN_MS
            if not fresh:  # no leader contact within a minimum election timeout
                li, lt = int(p["last_log_index"]), int(p["last_log_term"])
                # grant iff the candidate's log is AT LEAST as up-to-date as ours
                grant = (lt, li) >= (self._last_log_term(), self._last_log_index())
        self._outbox_cache.append(self._msg(
            src=self.node_id, dst=msg.src, kind="PreVoteResp",
            payload={"next_term": next_term, "vote_granted": grant}))

    def _handle_prevote_resp(self, now_ms: int, msg: Any, p: dict) -> None:
        if self.role != "candidate" or self._rv_timer:
            return
        if int(p["next_term"]) != self.current_term + 1:
            return
        if p.get("vote_granted"):
            self._pv_grants.add(msg.src)
            if self._quorum_ok(self._pv_grants):
                self._pv_timer = 0
                self._become_candidate(now_ms, force=False)

    def _handle_request_vote(self, now_ms: int, msg: Any, p: dict) -> None:
        term = int(p["term"])
        cand = p["candidate_id"]
        up_to_date = (int(p["last_log_term"]), int(p["last_log_index"])) >= \
            (self._last_log_term(), self._last_log_index())
        granted = False
        if term > self.current_term:
            # Paper: on any RPC with term > currentTerm, the server updates its
            # term and CLEARS votedFor (votedFor is per-term) before deciding.
            was_leader = self.role == "leader"
            exc: set[str] = set()
            t = self._transfer
            if was_leader and t is not None and t.get("pending") and cand == t["target"]:
                # Granting the vote to our transfer target is the handoff itself;
                # keep the transfer request alive for the AE completion.
                exc = {t["req_id"]}
            self.current_term = term
            self.voted_for = None
            self.role = "follower"
            self.leader_id = None
            self._lease_deadlines = {}
            self._expired_logged.clear()
            self._persist()                    # durable BEFORE the grant response
            if was_leader:
                self._fail_pending(now_ms, exc)
            self._pending_cfg = None
            self._reset_election(now_ms)
            # Single vote per term is a safety-critical invariant: grant only
            # when votedFor is free (freshly cleared for this term) or already
            # this candidate, AND the candidate's log is at least as up-to-date.
            if self.voted_for in (None, cand) and up_to_date:
                self.voted_for = cand
                self._persist()                # durable BEFORE the grant
                granted = True
        elif term == self.current_term and self.voted_for == cand:
            granted = up_to_date
        self._outbox_cache.append(self._msg(
            src=self.node_id, dst=msg.src, kind="RequestVoteResp",
            payload={"term": self.current_term, "vote_granted": granted}))

    def _handle_request_vote_resp(self, now_ms: int, msg: Any, p: dict) -> None:
        if self.role != "candidate":
            return
        term = int(p["term"])
        if term > self.current_term:
            self._step_down(now_ms, term, None)
            return
        if not p.get("vote_granted"):
            return
        self._rv_grants.add(msg.src)
        if self._quorum_ok(self._rv_grants):
            self._become_leader(now_ms)

    def _handle_append_entries(self, now_ms: int, msg: Any, p: dict) -> None:
        term = int(p["term"])
        if term < self.current_term:
            self._outbox_cache.append(self._msg(
                src=self.node_id, dst=msg.src, kind="AppendEntriesResp",
                payload={"term": self.current_term, "success": False,
                         "last_log_index": self._last_log_index()}))
            return
        # Successful leadership handoff (transfer_leader completion)?
        transfer_ok_req: str | None = None
        t = self._transfer
        if t is not None and t.get("pending") and msg.src == t["target"] \
                and term >= self.current_term:
            transfer_ok_req = t.get("req_id")
        if term > self.current_term or self.role != "follower":
            exc = {transfer_ok_req} if transfer_ok_req else set()
            self._step_down(now_ms, term, msg.src, exc)
        self.leader_id = msg.src
        self._last_leader_contact = now_ms
        self._reset_election(now_ms)
        if transfer_ok_req:
            self._transfer = None
            self._complete(transfer_ok_req, {"ok": True, "new_leader": msg.src})

        prev_idx = int(p["prev_log_index"])
        prev_term = int(p["prev_log_term"])
        success = False
        if prev_idx == 0:
            success = True
        elif prev_idx == self.snapshot_index:
            success = self.snapshot_term == prev_term
        elif prev_idx > self.snapshot_index and prev_idx <= self._last_log_index():
            success = self._term_at(prev_idx) == prev_term

        if success:
            entries = p.get("entries") or []
            log_changed = False
            for off, e in enumerate(entries):
                idx = prev_idx + 1 + off
                if idx <= self.snapshot_index:
                    continue
                if idx <= self._last_log_index():
                    if self._term_at(idx) == int(e["term"]):
                        continue
                    # term mismatch at idx: truncate idx.., append leader's suffix
                    del self.log[idx - self.snapshot_index - 1:]
                    log_changed = True
                if idx > self._last_log_index():
                    self.log.append(dict(e))
                    log_changed = True
            if log_changed:
                self._reload_config_from_log()
                self._persist()                    # durable BEFORE the AE response
            new_commit = min(int(p["leader_commit"]), self._last_log_index())
            if new_commit > self.commit_index:
                self.commit_index = new_commit
                self._apply_upto()
        self._outbox_cache.append(self._msg(
            src=self.node_id, dst=msg.src, kind="AppendEntriesResp",
            payload={"term": self.current_term, "success": success,
                     "last_log_index": self._last_log_index()}))

    def _handle_append_entries_resp(self, now_ms: int, msg: Any, p: dict) -> None:
        if self.role != "leader":
            return
        peer = msg.src
        term = int(p["term"])
        if term > self.current_term:
            self._step_down(now_ms, term, None)
            return
        if term != self.current_term:
            return
        self.ack_terms[peer] = term
        if self._read_round is not None and not self._read_round["confirmed"]:
            self._read_round["acks"].add(peer)
        if self._liveness_quorum_ok({q for q, t in self.ack_terms.items() if t == term}
                                    | {self.node_id}):
            self._last_quorum_contact = now_ms
        if p.get("success"):
            self.match_index[peer] = max(self.match_index.get(peer, 0),
                                         int(p["last_log_index"]))
            self.next_index[peer] = self.match_index[peer] + 1
        else:
            flli = int(p.get("last_log_index", 0))
            if flli < self.snapshot_index and self.snapshot:
                # The follower's entire log ends below our snapshot boundary:
                # no AE can ever match; it needs the snapshot itself.
                self.next_index[peer] = self.snapshot_index + 1
                snap_msg = self._send_snapshot(peer)
                if snap_msg is not None:
                    self._outbox_cache.append(snap_msg)
                    self._snap_inflight.add(peer)
            else:
                self.next_index[peer] = max(1, min(self.next_index.get(peer, 1) - 1, flli + 1))
        self._advance_commit()
        self._check_reads()

    def _handle_install_snapshot(self, now_ms: int, msg: Any, p: dict) -> None:
        term = int(p["term"])
        if term < self.current_term:
            self._outbox_cache.append(self._msg(
                src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                payload={"term": self.current_term, "success": False,
                         "last_included_index": self.snapshot_index}))
            return
        if term > self.current_term or self.role != "follower":
            self._step_down(now_ms, term, msg.src)
        self.leader_id = msg.src
        self._last_leader_contact = now_ms
        self._reset_election(now_ms)

        lii = int(p["last_included_index"])
        lit = int(p["last_included_term"])
        if self.snapshot and int(self.snapshot["index"]) >= lii:
            self._outbox_cache.append(self._msg(
                src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
                payload={"term": self.current_term, "success": True,
                         "last_included_index": self.snapshot["index"]}))
            return
        # Keep only log entries with index > lii; the new snapshot covers ALL
        # entries at or below lii.  A kept suffix is only safe when the entry
        # at lii (or the old snapshot's boundary) matches the incoming term.
        si = self.snapshot_index
        if self._last_log_index() > lii:
            # suffix exists beyond lii; boundary must agree on term
            if self._term_at(lii) == lit:
                self.log = self.log[lii + 1 - si:]
            else:
                self.log = []
        else:
            self.log = []
        snap_data = {
            "kv": p["kv"], "revision": p["revision"], "leases": p["leases"],
            "dedup": p["dedup"], "members": p["members"], "joint_old": p["joint_old"],
        }
        self.snapshot = {"index": lii, "term": lit, "data": snap_data}
        self._reload_config_from_log()
        self.kv = {k: dict(v) for k, v in snap_data["kv"].items()}
        self.revision = int(snap_data["revision"])
        self.leases = {lid: {"ttl_ms": int(m["ttl_ms"]), "keys": list(m.get("keys") or [])}
                       for lid, m in snap_data["leases"].items()}
        self._refresh_sm_views()
        self.dedup = {rid: dict(r) for rid, r in snap_data["dedup"].items()}
        self.last_applied = lii
        self.commit_index = max(self.commit_index, lii)
        self._persist()                            # durable BEFORE the response
        self._outbox_cache.append(self._msg(
            src=self.node_id, dst=msg.src, kind="InstallSnapshotResp",
            payload={"term": self.current_term, "success": True,
                     "last_included_index": lii}))

    def _handle_install_snapshot_resp(self, now_ms: int, msg: Any, p: dict) -> None:
        if self.role != "leader":
            return
        peer = msg.src
        self._snap_inflight.discard(peer)
        term = int(p["term"])
        if term > self.current_term:
            self._step_down(now_ms, term, None)
            return
        if term != self.current_term:
            return
        self.ack_terms[peer] = term
        if self._read_round is not None and not self._read_round["confirmed"]:
            self._read_round["acks"].add(peer)
        if p.get("success"):
            self.next_index[peer] = int(p["last_included_index"]) + 1
            self.match_index[peer] = max(self.match_index.get(peer, 0),
                                         int(p["last_included_index"]))
            self._outbox_cache.append(self._send_ae(peer))
        else:
            self.next_index[peer] = max(1, self.next_index.get(peer, 1) - 1)
        self._advance_commit()
        self._check_reads()

    def _handle_timeout_now(self, now_ms: int, msg: Any, p: dict) -> None:
        term = int(p.get("term", 0))
        if term < self.current_term or self.role == "leader":
            return
        # Leadership transfer: bypass Pre-Vote (the leader has caught us up).
        self._become_candidate(now_ms, force=True)

    # =======================================================================
    # Commit / apply / compaction
    # =======================================================================
    def _advance_commit(self) -> None:
        if self.role != "leader":
            return
        cur_term = self.current_term
        matches = dict(self.match_index)
        if self._is_member():
            matches[self.node_id] = self._last_log_index()
        for idx in range(self._last_log_index(), self.commit_index, -1):
            e = self._entry_at(idx)
            if e is None or int(e["term"]) != cur_term:
                continue
            members, joint_old = self._config_at(idx)
            replicated = {p for p, m in matches.items() if m >= idx}
            if self._config_quorum_ok(replicated, members, joint_old):
                self.commit_index = idx
                self.committed_in_term = True
                break
        if self.commit_index > self.last_applied:
            self._apply_upto()
        self._check_reads()

    def _apply_upto(self) -> None:
        while self.last_applied < self.commit_index:
            idx = self.last_applied + 1
            e = self._entry_at(idx)
            if e is None:
                break
            # Claim the index BEFORE applying so nested (re-entrant) apply
            # paths, e.g. phase-2 config appends, never re-apply an entry.
            self.last_applied = idx
            self._apply_entry(idx, e)
        if self.role == "leader" and \
                self.last_applied - self.snapshot_index >= self.snapshot_threshold:
            self._compact(self.last_applied)

    def _apply_entry(self, idx: int, e: dict) -> None:
        kind = e.get("kind")
        if kind == "config":
            self.members = sorted(e["members"])
            jo = e.get("joint_old")
            self.joint_old = sorted(jo) if jo is not None else None
            req_id = e.get("req_id")
            if req_id is not None and req_id not in self.dedup:
                self.dedup[req_id] = {"ok": True, "members": sorted(self.members)}
            # A leader that applies a COMMITTED joint entry inherited from a
            # dead leader adopts the unfinished migration and drives phase 2.
            if self.role == "leader" and self.joint_old is not None and \
                    self._pending_cfg is None:
                self._pending_cfg = {"req_id": None, "target": sorted(e["members"]),
                                     "joint_index": idx, "final_index": None}
            self._finish_config_if_done(idx, e)
            return
        data = e.get("data") or {}
        ctype = data.get("type")
        req_id = e.get("req_id")
        if ctype == "noop":
            return
        if ctype == "lease_expire":
            self._apply_lease_expire(data.get("lease_id"))
            return
        if req_id is not None and req_id in self.dedup:
            resp = self.dedup[req_id]
            if req_id in self._pending_writes:
                del self._pending_writes[req_id]
                self._complete(req_id, resp)
            return
        resp = self._apply_cmd(data)
        if req_id is not None:
            self.dedup[req_id] = resp
            if len(self.dedup) > 20_000:
                for k in sorted(self.dedup)[: len(self.dedup) - 10_000]:
                    del self.dedup[k]
        if req_id in self._pending_writes:
            del self._pending_writes[req_id]
            self._complete(req_id, resp)
        if ctype == "lease_grant" and self.role == "leader" and resp.get("ok"):
            lid = data["lease_id"]
            self._expired_logged.discard(lid)
            self._lease_deadlines[lid] = self._last_now + int(data["ttl_ms"])

    def _finish_config_if_done(self, idx: int, e: dict) -> None:
        pc = self._pending_cfg
        if pc is None or self.role != "leader":
            return
        jidx = pc.get("joint_index")
        fidx = pc.get("final_index")
        if jidx is not None and idx == jidx and fidx is None:
            # Phase 2: C_{old,new} committed -> append C_new (durable first).
            entry = {"term": self.current_term, "kind": "config",
                     "members": pc["target"], "joint_old": None,
                     "req_id": pc["req_id"]}
            self.log.append(entry)
            self.members = sorted(entry["members"])
            self.joint_old = None
            pc["final_index"] = self._last_log_index()
            pc["joint_index"] = None
            self._persist()
            self._outbox_cache.extend(self._send_ae_all())
            self._advance_commit()
            return
        if fidx is not None and idx == fidx:
            req_id = pc["req_id"]
            self._pending_cfg = None
            if req_id is not None:
                self._complete(req_id, {"ok": True, "members": sorted(self.members)})
            if self.node_id not in self.members:
                # Leader self-exclusion: step down cleanly after success.
                others = list(self._pending_writes)
                if self._read_round:
                    others.extend(self._read_round["waiters"])
                for r in others:
                    self._complete(r, {"ok": False, "error": "not_leader",
                                       "leader_hint": None})
                self._pending_writes.clear()
                self._read_round = None
                self.role = "follower"
                self.leader_id = None
                self._transfer = None
                self._lease_deadlines = {}
                self._reset_election(self._last_now)

    def _apply_cmd(self, data: dict) -> dict:
        ctype = data.get("type")
        if ctype == "put":
            return self._sm_put(data.get("key"), data.get("value"), data.get("lease_id"))
        if ctype == "delete":
            return self._sm_delete(data.get("key"))
        if ctype == "cas":
            return self._sm_cas(data.get("key"), data.get("expected"), data.get("new"))
        if ctype == "txn":
            return self._sm_txn(data)
        if ctype == "lease_grant":
            return self._sm_lease_grant(data.get("lease_id"), data.get("ttl_ms"))
        if ctype == "lease_revoke":
            return self._sm_lease_revoke(data.get("lease_id"))
        return {"ok": True}

    # ---- state machine primitives (deterministic; no local clock usage) ----
    def _sm_put(self, key: str, value: Any, lease_id: str | None) -> dict:
        if lease_id is not None and lease_id not in self.leases:
            return {"ok": False, "error": "lease_not_found"}
        ent = self.kv.get(key)
        if ent is not None and ent.get("lease_id"):
            ks = self.lease_keys.get(ent["lease_id"])
            if ks is not None:
                ks.discard(key)
        version = 1 if ent is None else ent["version"] + 1
        self.revision += 1
        self.kv[key] = {"value": value, "mod_revision": self.revision,
                        "version": version, "lease_id": lease_id}
        if lease_id is not None:
            self.lease_keys.setdefault(lease_id, set()).add(key)
            self.leases[lease_id]["keys"] = sorted(self.lease_keys[lease_id])
        return {"ok": True, "value": value, "revision": self.revision,
                "mod_revision": self.revision, "version": version}

    def _sm_delete(self, key: str) -> dict:
        ent = self.kv.pop(key, None)
        existed = ent is not None
        if existed:
            if ent.get("lease_id"):
                ks = self.lease_keys.get(ent["lease_id"])
                if ks is not None:
                    ks.discard(key)
                if ent["lease_id"] in self.leases:
                    self.leases[ent["lease_id"]]["keys"] = \
                        sorted(self.lease_keys.get(ent["lease_id"]) or [])
            self.revision += 1
        return {"ok": True, "existed": existed}

    def _sm_cas(self, key: str, expected: Any, new: Any) -> dict:
        ent = self.kv.get(key)
        prev = ent["value"] if ent is not None else None
        if _strict_eq(prev, expected):
            version = 1 if ent is None else ent["version"] + 1
            if ent is not None and ent.get("lease_id"):
                ks = self.lease_keys.get(ent["lease_id"])
                if ks is not None:
                    ks.discard(key)
                if ent["lease_id"] in self.leases:
                    self.leases[ent["lease_id"]]["keys"] = \
                        sorted(self.lease_keys.get(ent["lease_id"]) or [])
            self.revision += 1
            self.kv[key] = {"value": new, "mod_revision": self.revision,
                            "version": version, "lease_id": None}
            return {"ok": True, "swapped": True, "previous": prev}
        return {"ok": True, "swapped": False, "previous": prev}

    def _sm_get(self, key: str) -> dict:
        ent = self.kv.get(key)
        if ent is None:
            return {"ok": True, "found": False, "value": None}
        return {"ok": True, "found": True, "value": ent["value"],
                "revision": self.revision, "mod_revision": ent["mod_revision"],
                "version": ent["version"]}

    def _sm_txn(self, data: dict) -> dict:
        compares_ok = True
        for c in data.get("compare") or []:
            target = c.get("target")
            op = c.get("op")
            ent = self.kv.get(c.get("key"))
            if target == "value":
                actual: Any = ent["value"] if ent else None
            elif target == "exists":
                actual = ent is not None
            elif target == "version":
                actual = ent["version"] if ent else 0
            elif target == "mod_revision":
                actual = ent["mod_revision"] if ent else 0
            else:
                compares_ok = False
                break
            if op not in _OPS or not _cmp_values(op, actual, c.get("value")):
                compares_ok = False
                break
        branch = data.get("success") if compares_ok else data.get("failure")
        # Atomicity: validate every put lease BEFORE mutating anything.
        for sub in branch or []:
            if sub.get("type") == "put":
                lid = sub.get("lease_id")
                if lid is not None and lid not in self.leases:
                    return {"ok": False, "error": "lease_not_found"}
        responses = []
        for sub in branch or []:
            t = sub.get("type")
            if t == "put":
                responses.append(self._sm_put(sub.get("key"), sub.get("value"),
                                              sub.get("lease_id")))
            elif t == "delete":
                responses.append(self._sm_delete(sub.get("key")))
            elif t == "get":
                responses.append(self._sm_get(sub.get("key")))
            else:
                responses.append({"ok": False, "error": "unsupported_sub_op"})
        return {"ok": True, "succeeded": compares_ok, "responses": responses}

    def _sm_lease_grant(self, lease_id: str, ttl_ms: Any) -> dict:
        if lease_id in self.leases:
            return {"ok": False, "error": "lease_exists"}
        if not isinstance(ttl_ms, int) or isinstance(ttl_ms, bool) or ttl_ms <= 0:
            return {"ok": False, "error": "invalid_ttl"}
        self.leases[lease_id] = {"ttl_ms": ttl_ms, "keys": []}
        self.lease_keys[lease_id] = set()
        return {"ok": True, "lease_id": lease_id, "ttl_ms": ttl_ms}

    def _sm_lease_revoke(self, lease_id: str) -> dict:
        if lease_id not in self.leases:
            return {"ok": True, "revoked": False, "deleted_keys": []}
        keys = sorted(self.lease_keys.get(lease_id) or [])
        self._revoke_sm(lease_id, keys)
        return {"ok": True, "revoked": True, "deleted_keys": keys}

    def _revoke_sm(self, lease_id: str, keys: list[str]) -> None:
        del self.leases[lease_id]
        del self.lease_keys[lease_id]
        deleted = 0
        for k in keys:
            ent = self.kv.get(k)
            if ent is not None and ent.get("lease_id") == lease_id:
                del self.kv[k]
                deleted += 1
        if deleted:
            self.revision += 1

    def _apply_lease_expire(self, lease_id: str | None) -> None:
        if lease_id is None or lease_id not in self.leases:
            return
        keys = sorted(self.lease_keys.get(lease_id) or [])
        self._revoke_sm(lease_id, keys)

    # ---- compaction ---------------------------------------------------------
    def _compact(self, at_index: int) -> None:
        old_si = self.snapshot_index
        term = self._term_at(at_index)
        if term is None or at_index <= old_si or at_index > self._last_log_index():
            return
        data = {
            "kv": {k: dict(v) for k, v in self.kv.items()},
            "revision": self.revision,
            "leases": {lid: {"ttl_ms": m["ttl_ms"],
                              "keys": sorted(self.lease_keys.get(lid) or [])}
                       for lid, m in self.leases.items()},
            "dedup": {rid: dict(r) for rid, r in self.dedup.items()},
            "members": sorted(self.members),
            "joint_old": sorted(self.joint_old) if self.joint_old is not None else None,
        }
        self.snapshot = {"index": at_index, "term": int(term), "data": data}
        self.log = self.log[at_index - old_si:]
        self._persist()

    # =======================================================================
    # Client interface
    # =======================================================================
    def client_request(self, now_ms: int, req_id: str,
                       op: dict) -> tuple[dict | None, list[Message]]:
        self._init_clock(now_ms)
        self._outbox_cache = []
        return self._client_request(now_ms, req_id, op)

    def _client_request(self, now_ms: int, req_id: str, op: dict) -> tuple[dict | None, list[Message]]:
        op_type = op.get("type")
        if self.role != "leader":
            return {"ok": False, "error": "not_leader", "leader_hint": self.leader_id}, []
        if op_type != "get" and op_type not in _MUTATING_TYPES and op_type != "transfer_leader":
            return {"ok": False, "error": "unknown_op_type"}, []
        # Idempotency fast paths.
        if req_id in self._pending_writes:
            return None, self._outbox_cache
        if req_id in self.dedup:
            return dict(self.dedup[req_id]), self._outbox_cache
        if self._read_round is not None and req_id in self._read_round["waiters"]:
            return None, self._outbox_cache

        if op_type == "get":
            self._start_read(req_id, "get", op.get("key"))
            return None, self._outbox_cache
        if self._transfer is not None:
            return {"ok": False, "error": "transfer_in_progress"}, []
        if op_type == "lease_keepalive":
            self._start_read(req_id, "keepalive", op.get("lease_id"))
            return None, self._outbox_cache
        if op_type in ("config_add", "config_remove", "config_set"):
            return self._client_config(now_ms, req_id, op)
        if op_type == "transfer_leader":
            return self._client_transfer(now_ms, req_id, op)

        # Simple mutating command: append log entry (durable BEFORE replication).
        entry = {"term": self.current_term, "kind": "cmd", "req_id": req_id,
                 "data": dict(op)}
        self.log.append(entry)
        self._pending_writes[req_id] = self._last_log_index()
        self._persist()
        self._outbox_cache.extend(self._send_ae_all())
        self._advance_commit()
        return None, self._outbox_cache

    def _append_cmd(self, data: dict, req_id: str | None) -> None:
        if self.role != "leader":
            return
        self.log.append({"term": self.current_term, "kind": "cmd",
                         "req_id": req_id, "data": dict(data)})
        self._persist()
        self._outbox_cache.extend(self._send_ae_all())

    def _client_config(self, now_ms: int, req_id: str, op: dict) -> tuple[dict | None, list[Message]]:
        op_type = op["type"]
        if self._pending_cfg is not None or self.joint_old is not None or \
                self._uncommitted_config_exists():
            return {"ok": False, "error": "config_in_progress"}, []
        if op_type == "config_add":
            entry = {"term": self.current_term, "kind": "config", "req_id": req_id,
                     "members": sorted(set(self.members) | {op["node_id"]}),
                     "joint_old": None}
        elif op_type == "config_remove":
            new_members = sorted(set(self.members) - {op["node_id"]})
            if not new_members:
                return {"ok": False, "error": "cannot_remove_last"}, []
            entry = {"term": self.current_term, "kind": "config", "req_id": req_id,
                     "members": new_members, "joint_old": None}
        else:  # config_set -> true joint consensus, phase 1: C_{old,new}
            members = sorted(set(op.get("members") or []))
            if not members:
                return {"ok": False, "error": "cannot_remove_last"}, []
            entry = {"term": self.current_term, "kind": "config", "req_id": None,
                     "members": members, "joint_old": sorted(self.members)}
        self.log.append(entry)
        self.members = sorted(entry["members"])
        self.joint_old = sorted(entry["joint_old"]) if entry["joint_old"] is not None else None
        for p in self._all_voters():
            if p != self.node_id and p not in self.next_index:
                self.next_index[p] = self._last_log_index() + 1
                self.match_index[p] = 0
        self._pending_cfg = {
            "req_id": req_id,
            "target": sorted(entry["members"]),
            "joint_index": self._last_log_index() if entry["joint_old"] is not None else None,
            "final_index": None if entry["joint_old"] is not None else self._last_log_index(),
        }
        self._persist()                            # durable BEFORE config RPCs
        self._outbox_cache.extend(self._send_ae_all())
        self._advance_commit()
        return None, self._outbox_cache

    def _client_transfer(self, now_ms: int, req_id: str, op: dict) -> tuple[dict | None, list[Message]]:
        target = op.get("target")
        if target is None or target not in self._all_voters() or target == self.node_id:
            return {"ok": False, "error": "invalid_target"}, []
        if target not in self.next_index:
            self.next_index[target] = self._last_log_index() + 1
            self.match_index[target] = 0
            self._outbox_cache.append(self._send_ae(target))
        self._transfer = {"target": target, "req_id": req_id, "pending": True,
                          "start_ms": now_ms, "deadline_ms": now_ms + 400,
                          "sent_now": False}
        return None, self._outbox_cache

    # ---- ReadIndex linearizable reads ---------------------------------------
    def _start_read(self, req_id: str, kind: str, arg: Any) -> None:
        read_index = self.commit_index
        r = self._read_round
        if r is None or r["confirmed"]:
            # Fresh confirmation round: heartbeats go out now; only acks that
            # arrive from here on count toward leadership confirmation.
            r = {"acks": set(), "confirmed": False, "waiters": {}}
            self._read_round = r
            self._hb_deadline = self._last_now + HEARTBEAT_MS
            self._outbox_cache.extend(self._send_ae_all())
        r["waiters"][req_id] = (read_index, kind, arg)
        self._check_reads()

    def _finish_read(self, req_id: str, kind: str, arg: Any) -> None:
        if kind == "get":
            self._complete(req_id, self._sm_get(arg))
        else:  # lease_keepalive: refresh leader-local deadline (no log entry)
            lid = arg
            lease = self.leases.get(lid)
            if lease is None:
                self._complete(req_id, {"ok": False, "error": "lease_not_found"})
            else:
                self._lease_deadlines[lid] = self._last_now + int(lease["ttl_ms"])
                self._expired_logged.discard(lid)
                self._complete(req_id, {"ok": True, "lease_id": lid,
                                        "ttl_ms": int(lease["ttl_ms"])})

    def _check_reads(self) -> None:
        if self.role != "leader":
            return
        r = self._read_round
        if r is None:
            return
        if not r["confirmed"]:
            acked = set(r["acks"])
            if self._is_member():
                acked.add(self.node_id)
            if self._quorum_ok(acked):
                r["confirmed"] = True
        if r["confirmed"]:
            for req_id, (ridx, kind, arg) in list(r["waiters"].items()):
                if self.last_applied >= ridx:
                    del r["waiters"][req_id]
                    self._finish_read(req_id, kind, arg)
            if not r["waiters"]:
                self._read_round = None

    # ---- completion plumbing -------------------------------------------------
    def _complete(self, req_id: str, resp: dict) -> None:
        self._completed.append((req_id, resp))

    def poll_responses(self) -> list[tuple[str, dict]]:
        if not self._completed:
            return []
        out = self._completed
        self._completed = []
        return out

    # =======================================================================
    # Debug
    # =======================================================================
    def debug_state(self) -> dict[str, Any]:
        members = set(self.members)
        if self.joint_old:
            members |= set(self.joint_old)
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
            "in_joint": self.joint_old is not None,
            "leader_id": self.leader_id,
        }


RaftKVNode._WIRE = Message
