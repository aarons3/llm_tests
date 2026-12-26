"""Deterministic integration tests for raft_kv.py (standard library only)."""

from __future__ import annotations

import random
import unittest

from sim import DiskStorage, Message, SimCluster
from raft_kv import RaftKVNode


OLD = ["n1", "n2", "n3"]
NEW = ["n4", "n5", "n6"]


def elect(sim: SimCluster, allowed: set[str] | None = None) -> str:
    assert sim.run_until(lambda: sim.find_leader(allowed=allowed) is not None, 4000)
    leader = sim.find_leader(allowed=allowed)
    assert leader is not None
    # Wait for the leader's current-term no-op commit barrier.
    assert sim.run_until(
        lambda: sim.nodes[leader]._current_term_committed(), 3000
    )
    return leader


def wait_response(sim: SimCluster, req_id: str, timeout_ms: int = 5000) -> dict:
    assert sim.run_until(lambda: sim.records[req_id].response is not None, timeout_ms)
    response = sim.records[req_id].response
    assert response is not None
    return response


def normalized_leases(node: RaftKVNode) -> dict:
    return {
        lease_id: {"ttl_ms": spec["ttl_ms"], "keys": sorted(spec["keys"])}
        for lease_id, spec in node.leases.items()
    }


class RaftKVTests(unittest.TestCase):
    def test_election_mvcc_read_and_debug_contract(self) -> None:
        sim = SimCluster(RaftKVNode, OLD, seed=1, snapshot_threshold=20)
        leader = elect(sim)
        self.assertEqual(
            sim.submit_and_wait(
                {"type": "put", "key": "a", "value": 1}, target=leader,
                timeout_ms=3000, follow_redirects=False,
            )["ok"],
            True,
        )
        response = sim.submit_and_wait(
            {"type": "get", "key": "a"}, target=leader,
            timeout_ms=3000, follow_redirects=False,
        )
        self.assertTrue(response["ok"])
        self.assertTrue(response["found"])
        self.assertEqual(response["value"], 1)
        missing = sim.submit_and_wait(
            {"type": "get", "key": "missing"}, target=leader,
            timeout_ms=3000, follow_redirects=False,
        )
        self.assertEqual(missing["found"], False)
        self.assertIsNone(missing["value"])
        state = sim.nodes[leader].debug_state()
        required = {
            "node_id", "role", "current_term", "voted_for", "commit_index",
            "last_applied", "last_log_index", "last_log_term", "snapshot_index",
            "snapshot_term", "log_length", "members", "in_joint", "leader_id",
        }
        self.assertTrue(required.issubset(state))
        self.assertEqual(state["role"], "leader")
        self.assertEqual(state["members"], OLD)
        self.assertFalse(state["in_joint"])

    def test_prevote_isolation_does_not_change_durable_term_or_vote(self) -> None:
        sim = SimCluster(
            RaftKVNode, OLD, seed=2,
            clock_offsets_ms={"n1": 1400, "n2": -1400, "n3": 700},
        )
        leader = elect(sim)
        follower = next(n for n in OLD if n != leader)
        for other in OLD:
            if other != follower:
                sim.block_link(follower, other)
                sim.block_link(other, follower)
        before = sim.nodes[follower].debug_state()
        sim.step(1000)
        after = sim.nodes[follower].debug_state()
        self.assertEqual(after["current_term"], before["current_term"])
        self.assertEqual(after["voted_for"], before["voted_for"])
        self.assertNotEqual(sim.find_leader(allowed={follower}), follower)
        self.assertEqual(sim.safety_violations, [])

    def test_persistence_precedes_positive_rpc_responses(self) -> None:
        storage = DiskStorage()
        node = RaftKVNode("n1", ["n1", "n2"], storage, random.Random(3))
        vote = Message("n2", "n1", "RequestVote", {
            "term": 1, "candidate_id": "n2", "last_log_index": 0,
            "last_log_term": 0, "force": False,
        })
        outgoing = node.on_message(1000, vote)
        self.assertEqual(outgoing[0].kind, "RequestVoteResp")
        self.assertTrue(outgoing[0].payload["vote_granted"])
        saved = storage.read()
        self.assertEqual(saved["current_term"], 1)
        self.assertEqual(saved["voted_for"], "n2")

        # A log-changing AppendEntries must also be durable before its positive
        # response is returned.
        storage2 = DiskStorage()
        follower = RaftKVNode("n2", ["n1", "n2"], storage2, random.Random(4))
        entry = {"index": 1, "term": 1, "command": {"kind": "noop"}}
        outgoing = follower.on_message(1100, Message("n1", "n2", "AppendEntries", {
            "term": 1, "leader_id": "n1", "prev_log_index": 0,
            "prev_log_term": 0, "entries": [entry], "leader_commit": 1,
        }))
        self.assertTrue(outgoing[0].payload["success"])
        saved = storage2.read()
        self.assertEqual(saved["log"][0]["index"], 1)
        self.assertEqual(saved["commit_index"], 1)
        self.assertEqual(saved["last_applied"], 1)

    def test_compaction_snapshot_catchup_and_restart(self) -> None:
        sim = SimCluster(RaftKVNode, OLD, seed=5, snapshot_threshold=2)
        leader = elect(sim)
        lagging = next(n for n in OLD if n != leader)
        sim.block_link(leader, lagging)
        sim.block_link(lagging, leader)
        for i in range(6):
            response = sim.submit_and_wait(
                {"type": "put", "key": str(i), "value": i}, target=leader,
                timeout_ms=3000, follow_redirects=False,
            )
            self.assertTrue(response["ok"])
        self.assertGreater(sim.nodes[leader].snapshot_index, 0)
        sim.unblock_link(leader, lagging)
        sim.unblock_link(lagging, leader)
        sim.step(500)
        self.assertEqual(sim.nodes[lagging].kv, sim.nodes[leader].kv)
        sim.crash_node(lagging)
        sim.restart_node(lagging)
        self.assertEqual(sim.nodes[lagging].kv, sim.nodes[leader].kv)
        self.assertGreater(sim.nodes[lagging].snapshot_index, 0)
        sim.step(300)
        self.assertEqual(sim.safety_violations, [])

    def test_txn_strict_compare_atomic_lease_abort_and_dedup(self) -> None:
        sim = SimCluster(RaftKVNode, OLD, seed=6, snapshot_threshold=20)
        leader = elect(sim)

        def submit(op: dict, req_id: str | None = None) -> dict:
            response = sim.submit_and_wait(
                op, target=leader, req_id=req_id, timeout_ms=3000,
                follow_redirects=False,
            )
            self.assertIsNotNone(response)
            return response

        submit({"type": "put", "key": "a", "value": 100})
        submit({"type": "put", "key": "b", "value": 50})
        response = submit({
            "type": "txn",
            "compare": [
                {"key": "a", "target": "value", "op": ">=", "value": 100},
                {"key": "b", "target": "exists", "op": "=", "value": True},
            ],
            "success": [
                {"type": "put", "key": "a", "value": 60},
                {"type": "put", "key": "b", "value": 90},
            ],
            "failure": [{"type": "delete", "key": "a"}],
        })
        self.assertTrue(response["succeeded"])
        self.assertEqual(sim.nodes[leader].kv["a"]["value"], 60)
        self.assertEqual(sim.nodes[leader].kv["b"]["value"], 90)
        self.assertEqual(sim.nodes[leader].kv["a"]["mod_revision"],
                         sim.nodes[leader].kv["b"]["mod_revision"])

        # Strict type equality: True is not 1.
        cas = submit({"type": "cas", "key": "a", "expected": True, "new": 0})
        self.assertFalse(cas["swapped"])
        submit({"type": "lease_grant", "lease_id": "L", "ttl_ms": 1000})
        before = sim.nodes[leader].revision
        aborted = submit({
            "type": "txn", "compare": [],
            "success": [
                {"type": "put", "key": "c", "value": 1},
                {"type": "put", "key": "d", "value": 2, "lease_id": "unknown"},
            ], "failure": [],
        })
        self.assertEqual(aborted, {"ok": False, "error": "lease_not_found"})
        self.assertNotIn("c", sim.nodes[leader].kv)
        self.assertEqual(sim.nodes[leader].revision, before)

        first = submit({"type": "put", "key": "dedup", "value": 7}, req_id="same-request")
        second = submit({"type": "put", "key": "dedup", "value": 8}, req_id="same-request")
        self.assertEqual(first, second)
        self.assertEqual(sim.nodes[leader].kv["dedup"]["value"], 7)

    def test_replicated_lease_expiry_keepalive_failover_and_skew(self) -> None:
        sim = SimCluster(
            RaftKVNode, OLD, seed=7, snapshot_threshold=2,
            clock_offsets_ms={"n1": 1400, "n2": -1400, "n3": 0},
        )
        leader = elect(sim)

        def submit(op: dict, target: str | None = None) -> dict:
            response = sim.submit_and_wait(
                op, target=target or leader, timeout_ms=3500,
                follow_redirects=False,
            )
            self.assertIsNotNone(response)
            return response

        submit({"type": "lease_grant", "lease_id": "L", "ttl_ms": 500})
        submit({"type": "put", "key": "leased", "value": 1, "lease_id": "L"})
        submit({"type": "put", "key": "ordinary", "value": 2})
        sim.step(200)
        self.assertTrue(submit({"type": "lease_keepalive", "lease_id": "L"})["ok"])
        target = next(n for n in OLD if n != leader)
        transferred = submit({"type": "transfer_leader", "target": target}, target=leader)
        self.assertEqual(transferred, {"ok": True, "new_leader": target})
        leader = target
        sim.step(700)
        self.assertTrue(submit({"type": "get", "key": "leased"})["found"] is False)
        sim.step(300)
        # With no faults, all replicas eventually apply the same deterministic
        # expiry entry despite their different local clocks.
        assert sim.run_until(
            lambda: len({n.debug_state()["last_applied"] for n in sim.nodes.values()}) == 1,
            3000,
        )
        reference = sim.nodes[OLD[0]]
        for nid in OLD[1:]:
            node = sim.nodes[nid]
            self.assertEqual(node.kv, reference.kv)
            self.assertEqual(node.revision, reference.revision)
            self.assertEqual(normalized_leases(node), normalized_leases(reference))
        self.assertEqual(sim.safety_violations, [])

    def test_full_cluster_replacement_and_post_replacement_writes(self) -> None:
        sim = SimCluster(RaftKVNode, OLD, seed=8, snapshot_threshold=20)
        leader = elect(sim)
        for nid in NEW:
            sim.add_node_process(nid, initial_members=NEW)
        req_id = sim.submit(
            leader, {"type": "config_set", "members": NEW}, req_id="replace-all"
        )
        response = wait_response(sim, req_id)
        self.assertEqual(response, {"ok": True, "members": NEW})
        sim.step(300)
        for nid in sim.nodes:
            self.assertEqual(sim.nodes[nid].debug_state()["members"], NEW)
            self.assertFalse(sim.nodes[nid].debug_state()["in_joint"])
        self.assertNotEqual(sim.nodes[leader].debug_state()["role"], "leader")
        new_leader = elect(sim, allowed=set(NEW))
        self.assertIn(new_leader, NEW)
        response = sim.submit_and_wait(
            {"type": "put", "key": "after", "value": 42},
            timeout_ms=4000, allowed_nodes=set(NEW),
        )
        self.assertTrue(response["ok"])
        response = sim.submit_and_wait(
            {"type": "get", "key": "after"}, timeout_ms=4000,
            allowed_nodes=set(NEW),
        )
        self.assertEqual(response["value"], 42)
        self.assertEqual(sim.safety_violations, [])

    def test_joint_consensus_requires_both_majorities(self) -> None:
        sim = SimCluster(RaftKVNode, OLD, seed=9, snapshot_threshold=20)
        leader = elect(sim)
        for nid in NEW:
            sim.add_node_process(nid, initial_members=NEW)
        # Let AppendEntries reach the new side, but block its responses so the
        # old side alone cannot commit C_old,new.
        for new in NEW:
            for old in OLD:
                sim.block_link(new, old)
        req_id = sim.submit(
            leader, {"type": "config_set", "members": NEW}, req_id="dual-quorum"
        )
        assert sim.run_until(
            lambda: all(
                any(e["command"].get("phase") == "joint" for e in sim.nodes[n].log)
                for n in NEW
            ), 1000,
        )
        self.assertEqual(sim.nodes[leader].commit_index, 1)
        sim.set_partition([OLD, NEW])
        sim.step(600)
        self.assertIsNone(sim.records[req_id].response)
        self.assertEqual(sim.nodes[leader].commit_index, 1)
        self.assertEqual(sim.safety_violations, [])
        sim.clear_network_faults()
        response = wait_response(sim, req_id)
        self.assertEqual(response["ok"], True)
        self.assertEqual(sim.safety_violations, [])

    def test_uncommitted_joint_entry_rolls_back(self) -> None:
        sim = SimCluster(RaftKVNode, OLD, seed=10, snapshot_threshold=20)
        old_leader = elect(sim)
        others = [n for n in OLD if n != old_leader]
        for other in others:
            sim.block_link(old_leader, other)
            sim.block_link(other, old_leader)
        req_id = sim.submit(
            old_leader, {"type": "config_set", "members": ["n1", "n2", "n4"]},
            req_id="rollback",
        )
        sim.step(100)
        self.assertTrue(sim.nodes[old_leader].config["in_joint"])
        new_leader = elect(sim, allowed=set(others))
        sim.clear_network_faults()
        sim.step(800)
        self.assertIsNotNone(sim.records[req_id].response)
        for nid in OLD:
            state = sim.nodes[nid].debug_state()
            self.assertEqual(state["members"], OLD)
            self.assertFalse(state["in_joint"])
            self.assertFalse(any(
                e["command"].get("kind") == "config" for e in sim.nodes[nid].log
            ))
        self.assertEqual(sim.safety_violations, [])

    def test_transfer_success_and_unreachable_timeout(self) -> None:
        sim = SimCluster(RaftKVNode, OLD, seed=11)
        leader = elect(sim)
        target = next(n for n in OLD if n != leader)
        response = sim.submit_and_wait(
            {"type": "transfer_leader", "target": target}, target=leader,
            req_id="transfer-ok", timeout_ms=3000, follow_redirects=False,
        )
        self.assertEqual(response, {"ok": True, "new_leader": target})
        self.assertEqual(sim.find_leader(), target)

        sim2 = SimCluster(RaftKVNode, OLD, seed=12)
        leader2 = elect(sim2)
        target2 = next(n for n in OLD if n != leader2)
        for other in OLD:
            if other != target2:
                sim2.block_link(target2, other)
                sim2.block_link(other, target2)
        start = sim2.now_ms
        response = sim2.submit_and_wait(
            {"type": "transfer_leader", "target": target2}, target=leader2,
            timeout_ms=2000, follow_redirects=False,
        )
        self.assertEqual(response, {"ok": False, "error": "transfer_timeout"})
        self.assertGreaterEqual(sim2.now_ms - start, 600)
        self.assertLessEqual(sim2.now_ms - start, 900)

    def test_50_seed_chaos_and_linearizable_sweep(self) -> None:
        for seed in range(50):
            rr = random.Random(1000 + seed)
            offsets = {n: rr.choice([-1400, 0, 1400]) for n in OLD}
            sim = SimCluster(
                RaftKVNode, OLD, seed=seed, drop_rate=0.06, dup_rate=0.03,
                snapshot_threshold=6, clock_offsets_ms=offsets,
            )
            elect(sim)
            for j in range(7):
                if rr.random() < 0.12:
                    crashed = rr.choice(OLD)
                    sim.crash_node(crashed)
                    sim.step(rr.randint(20, 80))
                    sim.restart_node(crashed)
                if rr.random() < 0.12:
                    sim.set_partition([["n1"], ["n2", "n3"]])
                    sim.step(rr.randint(20, 80))
                    sim.set_partition(None)
                op = rr.choice([
                    {"type": "put", "key": f"k{j % 3}", "value": j},
                    {"type": "delete", "key": f"k{(j + 1) % 3}"},
                    {"type": "get", "key": f"k{j % 3}"},
                    {"type": "txn", "compare": [], "success": [
                        {"type": "put", "key": f"t{j % 2}", "value": j},
                        {"type": "get", "key": f"k{j % 3}"},
                    ], "failure": []},
                ])
                sim.submit_and_wait(op, timeout_ms=900, follow_redirects=True)
                sim.step(rr.randint(0, 20))
            sim.clear_network_faults()
            sim.step(400)
            self.assertEqual(sim.safety_violations, [], f"seed {seed}")
            # A sequential post-chaos write/read is a linearizability sweep:
            # once the write response completes, every later read must see it.
            leader = elect(sim)
            value = {"seed": seed, "payload": [seed, True]}
            response = sim.submit_and_wait(
                {"type": "put", "key": "linear", "value": value},
                target=leader, timeout_ms=3000, follow_redirects=False,
            )
            self.assertIsNotNone(response, f"seed {seed} write")
            self.assertTrue(response["ok"], f"seed {seed} write: {response}")
            response = sim.submit_and_wait(
                {"type": "get", "key": "linear"}, target=leader,
                timeout_ms=3000, follow_redirects=False,
            )
            self.assertIsNotNone(response, f"seed {seed} read")
            self.assertTrue(response["found"], f"seed {seed} read: {response}")
            self.assertEqual(response["value"], value, f"seed {seed}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
