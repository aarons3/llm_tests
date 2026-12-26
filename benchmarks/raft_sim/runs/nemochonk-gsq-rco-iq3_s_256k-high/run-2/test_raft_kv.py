"""Deterministic regression tests for raft_kv.py (stdlib + sim.py only)."""

from __future__ import annotations

import json
import random
import unittest

from sim import DiskStorage, Message, SimCluster
import raft_kv
from raft_kv import RaftKVNode


NODES = ["n1", "n2", "n3"]


def wait_stable_leader(cluster: SimCluster, allowed: set[str] | None = None, timeout: int = 6000) -> str:
    """Wait for a leader whose current-term no-op has committed."""
    def ready() -> bool:
        lid = cluster.find_leader(allowed=allowed)
        if lid is None:
            return False
        node = cluster.nodes[lid]
        state = node.debug_state()
        if state["commit_index"] < 1:
            return False
        return any(
            entry["term"] == state["current_term"]
            and entry["index"] <= state["commit_index"]
            for entry in node.log
        ) or (state["snapshot_index"] <= state["commit_index"] and state["snapshot_term"] == state["current_term"])

    if not cluster.run_until(ready, timeout):
        raise AssertionError(f"no stable leader (allowed={allowed}) at {cluster.now_ms}ms")
    lid = cluster.find_leader(allowed=allowed)
    if lid is None:
        raise AssertionError("leader disappeared after becoming stable")
    return lid


def wait_response(cluster: SimCluster, req_id: str, timeout: int = 6000) -> dict:
    if not cluster.run_until(lambda: cluster.records[req_id].response is not None, timeout):
        raise AssertionError(f"request {req_id} did not complete")
    response = cluster.records[req_id].response
    if response is None:
        raise AssertionError(f"request {req_id} has no response")
    return response


def converge(cluster: SimCluster, timeout: int = 5000) -> None:
    def done() -> bool:
        states = [n.debug_state() for n in cluster.nodes.values() if n is not None]
        if not states:
            return False
        last = max(s["last_log_index"] for s in states)
        return all(s["last_applied"] == s["last_log_index"] for s in states) and len({
            (
                s["revision"],
                json.dumps(s["kv"], sort_keys=True),
                json.dumps(s["leases"], sort_keys=True),
            ) for s in states
        }) == 1

    if not cluster.run_until(done, timeout):
        raise AssertionError("replicas did not converge")


class RaftKVTests(unittest.TestCase):
    def test_core_raft_mvcc_and_idempotency(self) -> None:
        c = SimCluster(RaftKVNode, NODES, seed=1)
        leader = wait_stable_leader(c)
        self.assertEqual(c.submit_and_wait({"type": "put", "key": "a", "value": 100}, target=leader)["ok"], True)
        self.assertEqual(c.submit_and_wait({"type": "put", "key": "b", "value": 50}, target=leader)["ok"], True)
        self.assertEqual(
            c.submit_and_wait({"type": "cas", "key": "a", "expected": 100, "new": 90}, target=leader),
            {"ok": True, "swapped": True, "previous": 100},
        )
        self.assertEqual(
            c.submit_and_wait({"type": "cas", "key": "a", "expected": True, "new": 0}, target=leader),
            {"ok": True, "swapped": False, "previous": 90},
        )
        txn = {
            "type": "txn",
            "compare": [{"key": "a", "target": "value", "op": "=", "value": 90}],
            "success": [{"type": "put", "key": "a", "value": 80}, {"type": "put", "key": "b", "value": 60}],
            "failure": [{"type": "put", "key": "a", "value": 0}],
        }
        response = c.submit_and_wait(txn, target=leader)
        self.assertTrue(response["ok"] and response["succeeded"])
        self.assertEqual(len(response["responses"]), 2)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"}, target=leader)["value"], 80)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "b"}, target=leader)["value"], 60)
        before = c.nodes[leader].debug_state()["revision"]
        req = c.submit(leader, {"type": "put", "key": "a", "value": 80}, req_id="same-request")
        first = wait_response(c, req)
        second = c.submit_and_wait({"type": "put", "key": "a", "value": 80}, target=leader, req_id="same-request")
        self.assertEqual(first, second)
        self.assertEqual(c.nodes[leader].debug_state()["revision"], before + 1)
        self.assertFalse(c.safety_violations)

    def test_persistence_precedes_rpc(self) -> None:
        class RecordingStorage(DiskStorage):
            def __init__(self) -> None:
                super().__init__()
                self.events: list[str] = []

            def write(self, state: dict) -> None:
                self.events.append("write")
                super().write(state)

        storage = RecordingStorage()
        node = RaftKVNode("n1", NODES, storage, random.Random(1))
        storage.events.clear()
        original_message = raft_kv.Message

        def recording_message(src: str, dst: str, kind: str, payload: dict) -> Message:
            storage.events.append("rpc:" + kind)
            return original_message(src, dst, kind, payload)

        raft_kv.Message = recording_message
        try:
            out = node.on_message(100000, Message("n2", "n1", "RequestVote", {
                "term": 1, "candidate_id": "n2", "last_log_index": 0, "last_log_term": 0,
            }))
        finally:
            raft_kv.Message = original_message
        self.assertTrue(out and out[0].payload["vote_granted"])
        self.assertEqual(storage.events[-2:], ["write", "rpc:RequestVoteResp"])
        self.assertEqual(storage.read()["voted_for"], "n2")

    def test_single_server_config_add_remove(self) -> None:
        c = SimCluster(RaftKVNode, ["n1", "n2"], seed=10)
        leader = wait_stable_leader(c)
        c.add_node_process("n3", initial_members=["n1", "n2"])
        req = c.submit(leader, {"type": "config_add", "node_id": "n3"}, req_id="add")
        self.assertEqual(wait_response(c, req)["members"], ["n1", "n2", "n3"])
        leader = wait_stable_leader(c, allowed={"n1", "n2", "n3"})
        req = c.submit(leader, {"type": "config_remove", "node_id": "n3"}, req_id="remove")
        self.assertEqual(wait_response(c, req)["members"], ["n1", "n2"])
        self.assertFalse(c.safety_violations)

    def test_prevote_isolation_does_not_change_term(self) -> None:
        c = SimCluster(RaftKVNode, NODES, seed=2)
        leader = wait_stable_leader(c)
        victim = next(n for n in NODES if n != leader)
        old_term = c.nodes[victim].debug_state()["current_term"]
        # Stop heartbeats to the victim, but leave its outbound PreVote path open.
        for src in NODES:
            if src != victim:
                c.block_link(src, victim)
        node = c.nodes[victim]
        forced_votes: list[Message] = []
        original_tick = node.on_tick
        original_message = node.on_message

        def tick(now: int) -> list[Message]:
            out = original_tick(now)
            forced_votes.extend(m for m in out if m.kind == "RequestVote")
            return out

        def message(now: int, msg: Message) -> list[Message]:
            out = original_message(now, msg)
            forced_votes.extend(m for m in out if m.kind == "RequestVote")
            return out

        node.on_tick = tick
        node.on_message = message
        c.step(500)
        self.assertEqual(node.debug_state()["current_term"], old_term)
        self.assertEqual(forced_votes, [])
        self.assertFalse(c.safety_violations)
        c.clear_network_faults()

    def test_transfer_and_timeout(self) -> None:
        c = SimCluster(RaftKVNode, NODES, seed=3)
        leader = wait_stable_leader(c)
        c.submit_and_wait({"type": "put", "key": "x", "value": 42}, target=leader)
        target = next(n for n in NODES if n != leader)
        req = c.submit(leader, {"type": "transfer_leader", "target": target}, req_id="transfer-ok")
        response = wait_response(c, req, 3000)
        self.assertEqual(response, {"ok": True, "new_leader": target})
        c.run_until(lambda: c.find_leader() == target, 3000)
        self.assertEqual(c.find_leader(), target)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "x"}, target=target)["value"], 42)

        leader = wait_stable_leader(c)
        target = next(n for n in NODES if n != leader)
        c.block_link(leader, target)
        c.block_link(target, leader)
        req = c.submit(leader, {"type": "transfer_leader", "target": target}, req_id="transfer-timeout")
        response = wait_response(c, req, 2000)
        self.assertEqual(response, {"ok": False, "error": "transfer_timeout"})
        c.clear_network_faults()

    def test_compaction_snapshot_restart(self) -> None:
        c = SimCluster(RaftKVNode, NODES, seed=4, snapshot_threshold=4)
        leader = wait_stable_leader(c)
        victim = next(n for n in NODES if n != leader)
        c.crash_node(victim)
        for i in range(9):
            response = c.submit_and_wait({"type": "put", "key": str(i), "value": i}, target=leader)
            self.assertTrue(response["ok"])
        c.restart_node(victim)
        c.step(1200)
        converge(c)
        self.assertTrue(any(n.debug_state()["snapshot_index"] > 0 for n in c.nodes.values() if n))
        for nid in NODES:
            c.crash_node(nid)
            c.restart_node(nid)
        c.step(1200)
        converge(c)
        leader = wait_stable_leader(c)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "8"}, target=leader)["value"], 8)
        self.assertFalse(c.safety_violations)

    def test_txn_atomicity_and_lease_abort(self) -> None:
        c = SimCluster(RaftKVNode, ["n1"], seed=5)
        leader = wait_stable_leader(c)
        c.submit_and_wait({"type": "put", "key": "a", "value": True}, target=leader)
        # Strict equality: True does not equal 1, so the failure branch runs.
        response = c.submit_and_wait({
            "type": "txn",
            "compare": [{"key": "a", "target": "value", "op": "=", "value": 1}],
            "success": [{"type": "put", "key": "bad", "value": 1}],
            "failure": [{"type": "put", "key": "good", "value": 2}],
        }, target=leader)
        self.assertFalse(response["succeeded"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "good"}, target=leader)["value"], 2)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "bad"}, target=leader)["found"], False)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 1000}, target=leader)
        response = c.submit_and_wait({
            "type": "txn", "compare": [],
            "success": [{"type": "put", "key": "untouched", "value": 1},
                        {"type": "put", "key": "other", "value": 2, "lease_id": "missing"}],
            "failure": [],
        }, target=leader)
        self.assertEqual(response, {"ok": False, "error": "lease_not_found"})
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "untouched"}, target=leader)["found"])

    def test_replicated_leases_revoke_expiry_and_skew(self) -> None:
        offsets = {"n1": 1400, "n2": -1400, "n3": 0}
        c = SimCluster(RaftKVNode, NODES, seed=6, snapshot_threshold=5, clock_offsets_ms=offsets)
        leader = wait_stable_leader(c)
        self.assertTrue(c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 300}, target=leader)["ok"])
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "leased", "value": 1, "lease_id": "L"}, target=leader)["ok"])
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "permanent", "value": 2}, target=leader)["ok"])
        self.assertTrue(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L"}, target=leader)["ok"])
        # Crash the leader; the new leader must recover the lease from the log.
        c.crash_node(leader)
        c.step(500)
        leader = wait_stable_leader(c, allowed={n for n in NODES if n != leader})
        c.step(500)
        converge(c)
        states = [n.debug_state() for n in c.nodes.values() if n]
        self.assertTrue(all("leased" not in s["kv"] for s in states))
        self.assertTrue(all("permanent" in s["kv"] for s in states))
        self.assertTrue(all(not s["leases"] for s in states))
        self.assertFalse(c.safety_violations)

        # Revocation is atomic and deletes every attached key.
        leader = wait_stable_leader(c)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "R", "ttl_ms": 5000}, target=leader)
        c.submit_and_wait({"type": "put", "key": "r1", "value": 1, "lease_id": "R"}, target=leader)
        c.submit_and_wait({"type": "put", "key": "r2", "value": 2, "lease_id": "R"}, target=leader)
        response = c.submit_and_wait({"type": "lease_revoke", "lease_id": "R"}, target=leader)
        self.assertEqual(response["deleted_keys"], ["r1", "r2"])
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "r1"}, target=leader)["found"])

    def test_lease_survives_snapshot_and_restart(self) -> None:
        c = SimCluster(
            RaftKVNode, NODES, seed=11, snapshot_threshold=2,
            clock_offsets_ms={"n1": 1400, "n2": -1400, "n3": 0},
        )
        leader = wait_stable_leader(c)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 5000}, target=leader)
        c.submit_and_wait({"type": "put", "key": "leased", "value": 1, "lease_id": "L"}, target=leader)
        victim = next(n for n in NODES if n != leader)
        c.crash_node(victim)
        for i in range(5):
            c.submit_and_wait({"type": "put", "key": f"k{i}", "value": i}, target=leader)
        c.restart_node(victim)
        c.step(1000)
        converge(c)
        for node in c.nodes.values():
            if node is not None:
                state = node.debug_state()
                self.assertIn("L", state["leases"])
                self.assertEqual(state["leases"]["L"]["keys"], ["leased"])
                self.assertEqual(state["kv"]["leased"]["value"], 1)
        self.assertFalse(c.safety_violations)

    def test_joint_full_replacement_and_old_server_crash(self) -> None:
        c = SimCluster(RaftKVNode, NODES, seed=7)
        leader = wait_stable_leader(c)
        for nid in ["n4", "n5", "n6"]:
            c.add_node_process(nid, initial_members=NODES)
        req = c.submit(leader, {"type": "config_set", "members": ["n4", "n5", "n6"]}, req_id="replace")
        response = wait_response(c, req, 12000)
        self.assertEqual(response, {"ok": True, "members": ["n4", "n5", "n6"]})
        for nid in NODES:
            c.crash_node(nid)
        c.step(1500)
        leader = wait_stable_leader(c, allowed={"n4", "n5", "n6"})
        self.assertIn(leader, {"n4", "n5", "n6"})
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "new", "value": 1}, target=leader)["ok"])
        self.assertFalse(c.safety_violations)

    def test_joint_split_partition_and_rollback(self) -> None:
        c = SimCluster(RaftKVNode, NODES, seed=8)
        leader = wait_stable_leader(c)
        for nid in ["n4", "n5", "n6"]:
            c.add_node_process(nid, initial_members=NODES)
        req = c.submit(leader, {"type": "config_set", "members": ["n4", "n5", "n6"]}, req_id="split")
        c.set_partition([NODES, ["n4", "n5", "n6"]])
        c.step(900)
        self.assertIsNone(c.records[req].response)
        state = c.nodes[leader].debug_state()
        joint_indices = [e["index"] for e in c.nodes[leader].log if e["command"].get("type") == "config"]
        if joint_indices:
            self.assertLess(state["commit_index"], min(joint_indices))
        self.assertFalse(c.safety_violations)
        c.clear_network_faults()
        self.assertEqual(wait_response(c, req, 12000)["ok"], True)

        # A conflicting higher-term AppendEntries truncates only the uncommitted
        # joint entry and restores the preceding configuration.
        c2 = SimCluster(RaftKVNode, NODES, seed=9)
        leader = wait_stable_leader(c2)
        for src in NODES:
            if src != leader:
                c2.block_link(leader, src)
        req = c2.submit(leader, {"type": "config_set", "members": ["n4", "n5", "n6"]}, req_id="rollback")
        c2.step(100)
        node = c2.nodes[leader]
        joint = next(e for e in node.log if e["command"].get("type") == "config")
        prev = node._entry_at(joint["index"] - 1)
        msg = Message("other", leader, "AppendEntries", {
            "term": node.current_term + 1, "leader_id": "other",
            "prev_log_index": prev["index"], "prev_log_term": prev["term"],
            "entries": [{"index": joint["index"], "term": node.current_term + 1, "command": {"type": "noop"}}],
            "leader_commit": joint["index"],
        })
        node.on_message(c2.local_now_ms(leader), msg)
        state = node.debug_state()
        self.assertEqual(state["members"], NODES)
        self.assertFalse(state["in_joint"])
        self.assertEqual(node.poll_responses()[0][1]["error"], "not_leader")

    def test_fifty_seed_extreme_chaos_and_linearizability_sweep(self) -> None:
        for seed in range(50):
            rng = random.Random(10000 + seed)
            offsets = {nid: rng.choice([-1400, 0, 1400]) for nid in NODES}
            c = SimCluster(
                RaftKVNode, NODES, seed=seed, drop_rate=0.05, dup_rate=0.03,
                snapshot_threshold=8, clock_offsets_ms=offsets,
            )
            wait_stable_leader(c, timeout=3500)
            for i in range(7):
                if i == 2:
                    victim = rng.choice(NODES)
                    c.crash_node(victim)
                    c.step(20)
                    c.restart_node(victim)
                if i == 3:
                    c.set_partition([["n1"], ["n2", "n3"]])
                if i == 4:
                    c.clear_network_faults()
                leader = c.find_leader()
                if leader is not None:
                    # A timeout is allowed during a partition; the post-heal
                    # sweep below checks the completed linearizable prefix.
                    c.submit_and_wait(
                        {"type": "put", "key": f"k{i % 3}", "value": i},
                        target=leader, timeout_ms=700, follow_redirects=False,
                    )
                c.step(rng.randint(10, 50))
            c.clear_network_faults()
            for nid in NODES:
                if nid in c.crashed:
                    c.restart_node(nid)
            leader = wait_stable_leader(c, timeout=5000)
            # Sequential real-time-order sweep: every completed write is
            # immediately visible to the next linearizable barrier read.
            for i in range(4):
                value = seed * 10 + i
                response = c.submit_and_wait({"type": "put", "key": "linear", "value": value}, target=leader)
                self.assertTrue(response["ok"], (seed, response))
                response = c.submit_and_wait({"type": "get", "key": "linear"}, target=leader)
                self.assertTrue(response["ok"] and response["found"], (seed, response))
                self.assertEqual(response["value"], value, seed)
            converge(c, timeout=5000)
            self.assertFalse(c.safety_violations, (seed, c.safety_violations[:3]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
