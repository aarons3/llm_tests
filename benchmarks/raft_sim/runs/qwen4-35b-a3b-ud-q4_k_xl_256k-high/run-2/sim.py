"""Deterministic discrete-event Raft network & disk simulator.

DO NOT MODIFY THIS FILE. The benchmark grader imports its own unmodified copy
of `sim.py` when evaluating your `raft_kv.py` implementation.
"""

from __future__ import annotations

import heapq
import json
import random
from dataclasses import dataclass, field
from typing import Any, Callable


class DiskStorage:
    """Crash-safe simulated persistent storage for a single Raft node.

    All persisted state is JSON-serialized on write and JSON-deserialized on read
    so nodes cannot smuggle live Python object references across restarts.
    """

    def __init__(self) -> None:
        self._blob: str | None = None
        self.write_count: int = 0

    def write(self, state: dict[str, Any]) -> None:
        if not isinstance(state, dict):
            raise TypeError("DiskStorage.write expects a JSON-serializable dict")
        self._blob = json.dumps(state, sort_keys=True)
        self.write_count += 1

    def read(self) -> dict[str, Any] | None:
        if self._blob is None:
            return None
        return json.loads(self._blob)

    def has_data(self) -> bool:
        return self._blob is not None


@dataclass(frozen=True)
class Message:
    """Immutable RPC message exchanged between nodes over the simulated network."""

    src: str
    dst: str
    kind: str
    payload: dict[str, Any]


@dataclass
class ClientRecord:
    """Invocation/completion record for linearizability verification."""

    req_id: str
    node_id: str
    op: dict[str, Any]
    start_ms: int
    end_ms: int | None = None
    response: dict[str, Any] | None = None


class SimCluster:
    """Deterministic discrete-event cluster simulator.

    - Virtual clock advances in fixed `tick_ms` increments (default 10 ms).
    - Messages experience deterministic random delay in [min_delay_ms, max_delay_ms],
      optional packet drops, optional packet duplication, symmetric partitions,
      and directed/asymmetric link blocks.
    - Nodes can be crashed (wiping in-memory state while keeping DiskStorage) and
      restarted at any time, or dynamically added as new processes for membership changes.
    """

    def __init__(
        self,
        node_cls: type[Any],
        node_ids: list[str],
        seed: int = 42,
        tick_ms: int = 10,
        min_delay_ms: int = 5,
        max_delay_ms: int = 25,
        drop_rate: float = 0.0,
        dup_rate: float = 0.0,
        snapshot_threshold: int = 50,
        clock_offsets_ms: dict[str, int] | None = None,
    ) -> None:
        self.node_cls = node_cls
        self.initial_members = list(node_ids)
        self.rng = random.Random(seed)
        self.tick_ms = tick_ms
        self.min_delay_ms = min_delay_ms
        self.max_delay_ms = max_delay_ms
        self.drop_rate = drop_rate
        self.dup_rate = dup_rate
        self.snapshot_threshold = snapshot_threshold
        self.clock_offsets: dict[str, int] = {
            nid: int((clock_offsets_ms or {}).get(nid, 0)) for nid in node_ids
        }

        self.now_ms: int = 0
        self._seq: int = 0
        self._in_flight: list[tuple[int, int, Message]] = []

        self.storages: dict[str, DiskStorage] = {}
        self.nodes: dict[str, Any] = {}
        self.crashed: set[str] = set()
        self._blocked_links: set[tuple[str, str]] = set()
        self._partition_groups: list[set[str]] | None = None

        self.records: dict[str, ClientRecord] = {}
        self.history: list[ClientRecord] = []
        self._req_counter: int = 0

        # Safety telemetry tracked automatically on every tick
        self.leaders_by_term: dict[int, set[str]] = {}
        self.max_term_seen: dict[str, int] = {}
        self.safety_violations: list[str] = []

        for nid in node_ids:
            self.storages[nid] = DiskStorage()
            self.nodes[nid] = self._make_node(nid, self.initial_members)

    def _make_node(self, node_id: str, members: list[str]) -> Any:
        node_rng = random.Random(self.rng.randint(0, 2**31 - 1))
        return self.node_cls(
            node_id=node_id,
            cluster_members=list(members),
            storage=self.storages[node_id],
            rng=node_rng,
            snapshot_threshold=self.snapshot_threshold,
        )

    def local_now_ms(self, node_id: str) -> int:
        return self.now_ms + self.clock_offsets.get(node_id, 0)

    def set_clock_offset(self, node_id: str, offset_ms: int) -> None:
        """Set a deterministic non-negative local clock skew offset for `node_id`."""
        self.clock_offsets[node_id] = int(offset_ms)

    def add_node_process(self, node_id: str, initial_members: list[str] | None = None, clock_offset_ms: int = 0) -> None:
        """Spawn a new node process (e.g., before calling config_add or config_set on the leader)."""
        if node_id in self.nodes:
            raise ValueError(f"Node process {node_id} already exists")
        self.clock_offsets[node_id] = int(clock_offset_ms)
        self.storages[node_id] = DiskStorage()
        members = list(initial_members) if initial_members is not None else list(self.initial_members)
        if node_id not in members:
            members = sorted(set(members) | {node_id})
        self.nodes[node_id] = self._make_node(node_id, members)
        if self._partition_groups is not None:
            # Place newly spawned node in the first group by default unless caller re-partitions
            self._partition_groups[0].add(node_id)

    def crash_node(self, node_id: str) -> None:
        """Kill node process (wipes RAM; DiskStorage remains intact)."""
        if node_id not in self.nodes:
            raise KeyError(node_id)
        self.crashed.add(node_id)
        self.nodes[node_id] = None

    def restart_node(self, node_id: str) -> None:
        """Restart a crashed node from DiskStorage only."""
        if node_id not in self.storages:
            raise KeyError(node_id)
        self.crashed.discard(node_id)
        self.nodes[node_id] = self._make_node(node_id, self.initial_members)

    def set_partition(self, groups: list[list[str]] | None) -> None:
        """Set symmetric partition groups, or None to heal all symmetric partitions."""
        if groups is None:
            self._partition_groups = None
        else:
            self._partition_groups = [set(g) for g in groups]

    def block_link(self, src: str, dst: str) -> None:
        """Block directed messages src -> dst (asymmetric partition)."""
        self._blocked_links.add((src, dst))

    def unblock_link(self, src: str, dst: str) -> None:
        self._blocked_links.discard((src, dst))

    def clear_network_faults(self) -> None:
        self._partition_groups = None
        self._blocked_links.clear()
        self.drop_rate = 0.0
        self.dup_rate = 0.0

    def _can_deliver(self, src: str, dst: str) -> bool:
        if src == dst:
            return True
        if (src, dst) in self._blocked_links:
            return False
        if self._partition_groups is not None:
            for g in self._partition_groups:
                if src in g and dst in g:
                    return True
            return False
        return True

    def _enqueue_messages(self, msgs: list[Message] | None) -> None:
        if not msgs:
            return
        for msg in msgs:
            if len(self._in_flight) >= 50_000:
                raise RuntimeError(
                    f"Network message storm detected: {len(self._in_flight)} messages in flight at t={self.now_ms}ms"
                )
            if not isinstance(msg, Message):
                raise TypeError(f"Expected Message, got {type(msg)}")
            if msg.dst not in self.nodes:
                continue
            if not self._can_deliver(msg.src, msg.dst):
                continue
            if self.drop_rate > 0.0 and self.rng.random() < self.drop_rate:
                continue
            # Deep JSON copy payload to guarantee zero shared memory between nodes
            payload_copy = json.loads(json.dumps(msg.payload))
            wire_msg = Message(src=msg.src, dst=msg.dst, kind=msg.kind, payload=payload_copy)
            delay = self.rng.randint(self.min_delay_ms, self.max_delay_ms)
            self._seq += 1
            heapq.heappush(self._in_flight, (self.now_ms + delay, self._seq, wire_msg))
            if self.dup_rate > 0.0 and self.rng.random() < self.dup_rate:
                delay2 = self.rng.randint(self.min_delay_ms, self.max_delay_ms + 30)
                self._seq += 1
                dup_msg = Message(
                    src=msg.src,
                    dst=msg.dst,
                    kind=msg.kind,
                    payload=json.loads(json.dumps(msg.payload)),
                )
                heapq.heappush(self._in_flight, (self.now_ms + delay2, self._seq, dup_msg))

    def _drain_responses(self, node_id: str) -> None:
        node = self.nodes.get(node_id)
        if node is None:
            return
        for req_id, resp in node.poll_responses():
            rec = self.records.get(req_id)
            if rec is not None and rec.response is None:
                rec.response = json.loads(json.dumps(resp))
                rec.end_ms = self.now_ms

    def _audit_invariants(self) -> None:
        for nid, node in self.nodes.items():
            if node is None:
                continue
            st = node.debug_state()
            term = int(st["current_term"])
            prev_t = self.max_term_seen.get(nid, 0)
            if term < prev_t:
                self.safety_violations.append(
                    f"Term regression on {nid}: {term} < {prev_t} at t={self.now_ms}ms"
                )
            else:
                self.max_term_seen[nid] = term
            if st["role"] == "leader":
                s = self.leaders_by_term.setdefault(term, set())
                s.add(nid)
                if len(s) > 1:
                    self.safety_violations.append(
                        f"Election safety violation in term {term}: multiple leaders {sorted(s)} at t={self.now_ms}ms"
                    )

    def step_tick(self) -> None:
        """Advance clock by one tick_ms, deliver due messages, tick live nodes, audit safety."""
        self.now_ms += self.tick_ms

        # Deliver all messages scheduled up to now_ms
        delivered = 0
        while self._in_flight and self._in_flight[0][0] <= self.now_ms:
            delivered += 1
            if delivered > 20_000:
                raise RuntimeError(
                    f"Network message storm detected: >20,000 messages delivered in one tick at t={self.now_ms}ms"
                )
            _, _, msg = heapq.heappop(self._in_flight)
            if msg.dst in self.crashed or self.nodes.get(msg.dst) is None:
                continue
            if not self._can_deliver(msg.src, msg.dst):
                continue
            out = self.nodes[msg.dst].on_message(self.local_now_ms(msg.dst), msg)
            self._enqueue_messages(out)
            self._drain_responses(msg.dst)

        # Tick every live node in deterministic order
        for nid in sorted(self.nodes):
            node = self.nodes[nid]
            if node is None:
                continue
            out = node.on_tick(self.local_now_ms(nid))
            self._enqueue_messages(out)
            self._drain_responses(nid)

        self._audit_invariants()

    def step(self, duration_ms: int) -> None:
        ticks = max(1, (duration_ms + self.tick_ms - 1) // self.tick_ms)
        for _ in range(ticks):
            self.step_tick()

    def run_until(self, predicate: Callable[[], bool], max_ms: int = 10_000) -> bool:
        end_ms = self.now_ms + max_ms
        while self.now_ms < end_ms:
            if predicate():
                return True
            self.step_tick()
        return bool(predicate())

    def find_leader(self, allowed: set[str] | None = None) -> str | None:
        """Return the highest-term live leader (optionally restricted to `allowed` nodes)."""
        best: tuple[int, str] | None = None
        for nid, node in self.nodes.items():
            if node is None:
                continue
            if allowed is not None and nid not in allowed:
                continue
            st = node.debug_state()
            if st["role"] == "leader":
                cand = (int(st["current_term"]), nid)
                if best is None or cand[0] > best[0]:
                    best = cand
        return best[1] if best is not None else None

    def submit(self, node_id: str, op: dict[str, Any], req_id: str | None = None) -> str:
        """Submit a client operation to `node_id` and record its invocation."""
        if req_id is None:
            self._req_counter += 1
            req_id = f"req-{self._req_counter}"
        op_copy = json.loads(json.dumps(op))
        rec = ClientRecord(req_id=req_id, node_id=node_id, op=op_copy, start_ms=self.now_ms)
        self.records[req_id] = rec
        self.history.append(rec)

        node = self.nodes.get(node_id)
        if node is None:
            rec.response = {"ok": False, "error": "node_crashed", "leader_hint": None}
            rec.end_ms = self.now_ms
            return req_id

        imm, out = node.client_request(self.local_now_ms(node_id), req_id, json.loads(json.dumps(op_copy)))
        self._enqueue_messages(out)
        if imm is not None:
            rec.response = json.loads(json.dumps(imm))
            rec.end_ms = self.now_ms
        self._drain_responses(node_id)
        return req_id

    def submit_and_wait(
        self,
        op: dict[str, Any],
        target: str | None = None,
        req_id: str | None = None,
        timeout_ms: int = 5000,
        follow_redirects: bool = True,
        allowed_nodes: set[str] | None = None,
    ) -> dict[str, Any] | None:
        """Helper to submit an op, optionally following leader hints until response or timeout."""
        if req_id is None:
            self._req_counter += 1
            req_id = f"req-{self._req_counter}"
        deadline = self.now_ms + timeout_ms
        cur_target = target
        while self.now_ms < deadline:
            if cur_target is None or self.nodes.get(cur_target) is None:
                cur_target = self.find_leader(allowed=allowed_nodes)
            if cur_target is None:
                candidates = [
                    n for n in sorted(self.nodes)
                    if self.nodes[n] is not None and (allowed_nodes is None or n in allowed_nodes)
                ]
                if not candidates:
                    self.step(50)
                    continue
                cur_target = self.rng.choice(candidates)

            self.submit(cur_target, op, req_id=req_id)
            rec = self.records[req_id]
            wait_limit = min(deadline, self.now_ms + 1200)
            while rec.response is None and self.now_ms < wait_limit:
                self.step_tick()
            if rec.response is None:
                if not follow_redirects:
                    return None
                cur_target = None
                continue
            if rec.response.get("ok") is False and rec.response.get("error") == "not_leader" and follow_redirects:
                hint = rec.response.get("leader_hint")
                if hint and self.nodes.get(hint) is not None and (allowed_nodes is None or hint in allowed_nodes):
                    cur_target = hint
                else:
                    cur_target = None
                # Reset record response before retry with the same req_id
                rec.response = None
                rec.end_ms = None
                self.step(50)
                continue
            return rec.response
        return self.records[req_id].response
