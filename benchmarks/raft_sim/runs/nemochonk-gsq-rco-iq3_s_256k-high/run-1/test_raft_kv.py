"""Deterministic integration tests for raft_kv.py (standard library only)."""

from __future__ import annotations

import random
import unittest

from sim import SimCluster
from raft_kv import RaftKVNode


NODES = ["n1", "n2", "n3"]


def make_cluster(seed=1, nodes=None, **kwargs):
    return SimCluster(RaftKVNode, nodes or NODES, seed=seed, **kwargs)


def elect(c, allowed=None, timeout=5000):
    ok = c.run_until(lambda: c.find_leader(allowed=allowed) is not None, timeout)
    if not ok:
        raise AssertionError(f"no leader (allowed={allowed}) at {c.now_ms}")
    # Let the leader's current-term no-op commit before membership requests.
    leader = c.find_leader(allowed=allowed)
    c.run_until(
        lambda: c.nodes[leader].debug_state()["commit_index"]
        >= c.nodes[leader].debug_state()["last_log_index"],
        2000,
    )
    return leader


def request(c, op, target=None, req_id=None, timeout=4000, redirects=False):
    return c.submit_and_wait(
        op,
        target=target or c.find_leader(),
        req_id=req_id,
        timeout_ms=timeout,
        follow_redirects=redirects,
    )


def live_states(c):
    return [c.nodes[n].debug_state() for n in sorted(c.nodes) if c.nodes[n] is not None]


class RaftKVTests(unittest.TestCase):
    def assert_no_safety_violations(self, c):
        self.assertEqual([], c.safety_violations, c.safety_violations[:5])

    def test_election_write_read_and_stepdown_failure(self):
        c = make_cluster(seed=1)
        leader = elect(c)
        follower = next(n for n in NODES if n != leader)
        immediate, _ = c.nodes[follower].client_request(
            c.local_now_ms(follower), "follower-read", {"type": "get", "key": "x"}
        )
        self.assertFalse(immediate["ok"])
        self.assertEqual("not_leader", immediate["error"])

        self.assertTrue(request(c, {"type": "put", "key": "x", "value": 7}, leader)["ok"])
        self.assertEqual(
            {"ok": True, "found": True, "value": 7, "revision": 1, "mod_revision": 1, "version": 1},
            request(c, {"type": "get", "key": "x"}, leader),
        )

        # A request which cannot obtain a quorum is failed when a higher-term
        # leader contacts the old leader.
        others = [n for n in NODES if n != leader]
        for peer in others:
            c.block_link(leader, peer)
            c.block_link(peer, leader)
        req = c.submit(leader, {"type": "put", "key": "pending", "value": 1}, req_id="pending")
        elect(c, allowed=set(others))
        c.clear_network_faults()
        c.step(100)
        self.assertEqual("not_leader", c.records[req].response["error"])
        self.assert_no_safety_violations(c)

    def test_prevote_isolation_does_not_advance_term(self):
        c = make_cluster(seed=122, nodes=["n1", "n2", "n3", "n4", "n5"])
        old = elect(c)
        c.crash_node(old)
        isolated = next(n for n in c.nodes if n != old and c.nodes[n] is not None)
        majority = [n for n in c.nodes if n not in (old, isolated)]
        for peer in majority:
            c.block_link(isolated, peer)
            c.block_link(peer, isolated)
        before = c.nodes[isolated].debug_state()["current_term"]
        c.step(1000)
        self.assertEqual(before, c.nodes[isolated].debug_state()["current_term"])
        self.assertIsNotNone(c.find_leader(allowed=set(majority)))
        self.assert_no_safety_violations(c)

    def test_transfer_leader_and_timeout(self):
        c = make_cluster(seed=12)
        old = elect(c)
        target = next(n for n in NODES if n != old)
        response = request(c, {"type": "transfer_leader", "target": target}, old)
        self.assertEqual({"ok": True, "new_leader": target}, response)
        self.assertEqual(target, c.find_leader())
        self.assertTrue(request(c, {"type": "put", "key": "after", "value": 1})["ok"])

        old = c.find_leader()
        target = next(n for n in NODES if n != old)
        c.block_link(old, target)
        c.block_link(target, old)
        response = request(c, {"type": "transfer_leader", "target": target}, old, timeout=2000)
        self.assertEqual("transfer_timeout", response["error"])
        self.assert_no_safety_violations(c)

    def test_persistence_precedes_outgoing_replication(self):
        c = make_cluster(seed=2)
        leader = elect(c)
        node = c.nodes[leader]
        before = node.storage.write_count
        immediate, messages = node.client_request(
            c.local_now_ms(leader), "durable-put", {"type": "put", "key": "k", "value": 1}
        )
        self.assertIsNone(immediate)
        self.assertTrue(messages)
        self.assertGreater(node.storage.write_count, before)
        # The persisted blob already contains the new log entry.
        self.assertEqual(node.last_log_index, node.storage.read()["log"][-1]["index"])

    def test_compaction_snapshot_restart_and_install(self):
        c = make_cluster(seed=91, snapshot_threshold=2)
        leader = elect(c)
        behind = next(n for n in NODES if n != leader)
        other = next(n for n in NODES if n not in (leader, behind))
        for peer in (leader, other):
            c.block_link(behind, peer)
            c.block_link(peer, behind)
        for i in range(7):
            self.assertTrue(request(c, {"type": "put", "key": f"k{i}", "value": i}, leader)["ok"])
            c.step(20)
        self.assertGreater(c.nodes[leader].debug_state()["snapshot_index"], 0)
        c.clear_network_faults()
        c.run_until(
            lambda: all(
                c.nodes[n].debug_state()["revision"] == c.nodes[leader].debug_state()["revision"]
                for n in NODES
            ),
            3000,
        )
        self.assertGreater(c.nodes[behind].debug_state()["snapshot_index"], 0)

        for n in NODES:
            c.crash_node(n)
        for n in NODES:
            c.restart_node(n)
        elect(c)
        self.assertEqual(6, request(c, {"type": "get", "key": "k6"})["value"])
        self.assert_no_safety_violations(c)

    def test_true_joint_full_replacement(self):
        c = make_cluster(seed=21, snapshot_threshold=100)
        old = elect(c)
        for n in ["n4", "n5", "n6"]:
            c.add_node_process(n)
        response = request(
            c,
            {"type": "config_set", "members": ["n4", "n5", "n6"]},
            old,
            timeout=5000,
        )
        self.assertEqual({"ok": True, "members": ["n4", "n5", "n6"]}, response)
        new_leader = elect(c, allowed={"n4", "n5", "n6"})
        self.assertIn(new_leader, {"n4", "n5", "n6"})
        c.step(100)
        for n in ["n4", "n5", "n6"]:
            self.assertEqual(["n4", "n5", "n6"], c.nodes[n].debug_state()["members"])
            self.assertFalse(c.nodes[n].debug_state()["in_joint"])
        self.assert_no_safety_violations(c)

    def test_joint_partition_and_uncommitted_rollback(self):
        # Split old and new sides: the joint entry cannot commit without both
        # majorities, and the request remains pending while partitioned.
        c = make_cluster(seed=31, snapshot_threshold=100)
        old = elect(c)
        for n in ["n4", "n5", "n6"]:
            c.add_node_process(n)
        c.set_partition([NODES, ["n4", "n5", "n6"]])
        req = c.submit(old, {"type": "config_set", "members": ["n4", "n5", "n6"]}, req_id="joint")
        c.step(500)
        self.assertIsNone(c.records[req].response)
        self.assert_no_safety_violations(c)
        c.clear_network_faults()
        c.run_until(lambda: c.records[req].response is not None, 5000)
        self.assertTrue(c.records[req].response["ok"])
        self.assert_no_safety_violations(c)

        # A conflicting majority elects while the old leader is isolated.  Its
        # later AppendEntries truncates the uncommitted joint entry.
        c = make_cluster(seed=41, snapshot_threshold=100)
        old = elect(c)
        others = [n for n in NODES if n != old]
        for peer in others:
            c.block_link(old, peer)
            c.block_link(peer, old)
        elect(c, allowed=set(others))
        req = c.submit(old, {"type": "config_set", "members": ["n4", "n5", "n6"]}, req_id="rollback")
        self.assertTrue(request(c, {"type": "put", "key": "winner", "value": 1})["ok"])
        c.clear_network_faults()
        c.step(500)
        self.assertEqual("not_leader", c.records[req].response["error"])
        self.assertFalse(any(e["type"] == "config_joint" for e in c.nodes[old].log))
        self.assert_no_safety_violations(c)

    def test_mvcc_txn_cas_and_revision(self):
        c = make_cluster(seed=4, snapshot_threshold=100)
        elect(c)
        self.assertTrue(request(c, {"type": "put", "key": "a", "value": 10})["ok"])
        self.assertTrue(request(c, {"type": "put", "key": "b", "value": 20})["ok"])
        txn = request(c, {
            "type": "txn",
            "compare": [{"key": "a", "target": "value", "op": "=", "value": 10}],
            "success": [{"type": "put", "key": "a", "value": 5}, {"type": "delete", "key": "b"}],
            "failure": [{"type": "put", "key": "a", "value": 99}],
        })
        self.assertTrue(txn["succeeded"])
        self.assertEqual(5, request(c, {"type": "get", "key": "a"})["value"])
        self.assertFalse(request(c, {"type": "get", "key": "b"})["found"])
        # Strict equality: True is not 1, and a failed CAS does not bump revision.
        self.assertFalse(request(c, {"type": "cas", "key": "a", "expected": True, "new": 1})["swapped"])
        self.assertEqual(3, c.nodes[c.find_leader()].debug_state()["revision"])
        c.step(200)
        states = live_states(c)
        self.assertEqual(1, len({(s["revision"], repr(s["kv"])) for s in states}))
        self.assert_no_safety_violations(c)

    def test_txn_bank_transfer_and_atomic_lease_abort(self):
        c = make_cluster(seed=5, snapshot_threshold=100)
        elect(c)
        request(c, {"type": "put", "key": "a", "value": 100})
        request(c, {"type": "put", "key": "b", "value": 50})
        request(c, {"type": "lease_grant", "lease_id": "L", "ttl_ms": 1000})
        request(c, {"type": "put", "key": "leased", "value": 1, "lease_id": "L"})
        transfer = request(c, {
            "type": "txn",
            "compare": [{"key": "a", "target": "value", "op": "=", "value": 100}],
            "success": [{"type": "put", "key": "a", "value": 60}, {"type": "put", "key": "b", "value": 90}],
            "failure": [],
        })
        self.assertTrue(transfer["succeeded"])
        self.assertEqual(60, request(c, {"type": "get", "key": "a"})["value"])
        self.assertEqual(90, request(c, {"type": "get", "key": "b"})["value"])
        leader = c.find_leader()
        self.assertEqual(4, c.nodes[leader].debug_state()["revision"])
        self.assertEqual(4, c.nodes[leader].debug_state()["kv"]["a"]["mod_revision"])
        self.assertEqual(4, c.nodes[leader].debug_state()["kv"]["b"]["mod_revision"])

        # The second put has an unknown lease.  Neither the first put nor the
        # global revision may escape the aborted transaction.
        aborted = request(c, {
            "type": "txn",
            "compare": [],
            "success": [
                {"type": "put", "key": "safe", "value": 1},
                {"type": "put", "key": "bad", "value": 2, "lease_id": "missing"},
            ],
            "failure": [],
        })
        self.assertEqual({"ok": False, "error": "lease_not_found"}, aborted)
        self.assertFalse(request(c, {"type": "get", "key": "safe"})["found"])
        self.assertEqual(4, c.nodes[c.find_leader()].debug_state()["revision"])

        request(c, {"type": "put", "key": "flag", "value": True})
        strict = request(c, {
            "type": "txn",
            "compare": [{"key": "flag", "target": "value", "op": "=", "value": 1}],
            "success": [], "failure": [],
        })
        self.assertFalse(strict["succeeded"])
        self.assertIs(True, request(c, {"type": "get", "key": "flag"})["value"])
        c.step(200)
        self.assertEqual(1, len({(s["revision"], repr(s["kv"])) for s in live_states(c)}))
        self.assert_no_safety_violations(c)

    def test_leases_keepalive_revoke_expiry_and_failover(self):
        c = make_cluster(
            seed=62,
            snapshot_threshold=2,
            clock_offsets_ms={"n1": 1400, "n2": -1400, "n3": 700},
        )
        elect(c)
        self.assertTrue(request(c, {"type": "lease_grant", "lease_id": "L", "ttl_ms": 500})["ok"])
        self.assertTrue(request(c, {"type": "put", "key": "a", "value": 1, "lease_id": "L"})["ok"])
        self.assertTrue(request(c, {"type": "lease_keepalive", "lease_id": "L"})["ok"])
        old = c.find_leader()
        target = next(n for n in NODES if n != old)
        self.assertTrue(request(c, {"type": "transfer_leader", "target": target}, old)["ok"])
        self.assertEqual(1, request(c, {"type": "get", "key": "a"})["value"])
        self.assertTrue(request(c, {"type": "lease_keepalive", "lease_id": "L"})["ok"])
        revoked = request(c, {"type": "lease_revoke", "lease_id": "L"})
        self.assertEqual(["a"], revoked["deleted_keys"])
        c.step(100)
        self.assertTrue(all(not s["leases"] and not s["kv"] for s in live_states(c)))

        # A separate short lease expires only after its replicated expiry entry
        # is committed, despite very different local clocks.
        c = make_cluster(
            seed=63,
            snapshot_threshold=1,
            clock_offsets_ms={"n1": 1400, "n2": -1400, "n3": 700},
        )
        elect(c)
        request(c, {"type": "lease_grant", "lease_id": "short", "ttl_ms": 200})
        request(c, {"type": "put", "key": "leased", "value": 1, "lease_id": "short"})
        for n in NODES:
            c.crash_node(n)
        for n in NODES:
            c.restart_node(n)
        elect(c)
        self.assertEqual(1, request(c, {"type": "get", "key": "leased"})["value"])
        c.step(500)
        self.assertTrue(all(not s["leases"] and not s["kv"] for s in live_states(c)))
        self.assert_no_safety_violations(c)

    def test_chaos_50_seeds(self):
        for seed in range(50):
            c = make_cluster(
                seed=1000 + seed,
                snapshot_threshold=5,
                drop_rate=0.08,
                dup_rate=0.04,
                clock_offsets_ms={"n1": 1400, "n2": -1400, "n3": 700},
            )
            elect(c, timeout=4000)
            for i in range(4):
                target = c.find_leader()
                if target is not None:
                    request(c, {"type": "put", "key": f"k{i}", "value": [seed, i]}, target, timeout=2500)
                c.step(20)
            if seed % 4 == 0:
                victim = next((n for n in NODES if n != c.find_leader()), None)
                if victim:
                    c.crash_node(victim)
            if seed % 5 == 0:
                # Directed link faults exercise asymmetric partitions too.
                c.block_link("n1", "n2")
            for n in NODES:
                if c.nodes[n] is None:
                    c.restart_node(n)
            c.clear_network_faults()
            elect(c, timeout=4000)
            request(c, {"type": "get", "key": "k0"}, timeout=2500, redirects=True)
            c.step(500)
            states = live_states(c)
            self.assertEqual(
                1,
                len({(s["revision"], repr(s["kv"]), repr(s["leases"])) for s in states}),
                (seed, [(s["node_id"], s["commit_index"], s["revision"]) for s in states]),
            )
            self.assert_no_safety_violations(c)

    def test_linearizability_model_sweep(self):
        for seed in range(12):
            c = make_cluster(seed=2000 + seed, snapshot_threshold=4)
            elect(c)
            model = {}
            rng = random.Random(seed)
            for i in range(18):
                if i and i % 7 == 0:
                    old = c.find_leader()
                    c.crash_node(old)
                    elect(c, timeout=4000)
                    c.restart_node(old)
                key = rng.choice(["a", "b", "c"])
                choice = rng.randrange(5)
                if choice == 0:
                    value = rng.randrange(100)
                    op = {"type": "put", "key": key, "value": value}
                    model[key] = value
                elif choice == 1:
                    op = {"type": "delete", "key": key}
                    model.pop(key, None)
                elif choice == 2:
                    # Usually use the current value, but sometimes force a
                    # mismatch (including the missing-key/None distinction).
                    expected = model.get(key) if rng.random() < 0.65 else rng.randrange(100)
                    new = rng.randrange(100)
                    op = {"type": "cas", "key": key, "expected": expected, "new": new}
                    matches = (key in model and model[key] == expected) or (key not in model and expected is None)
                    if matches:
                        model[key] = new
                else:
                    op = {"type": "get", "key": key}
                response = request(c, op, timeout=4000, redirects=True)
                self.assertIsNotNone(response, (seed, i, op))
                self.assertTrue(response["ok"], (seed, i, op, response))
                if op["type"] == "get":
                    self.assertEqual(key in model, response["found"], (seed, i, op, response, model))
                    self.assertEqual(model.get(key), response["value"], (seed, i, op, response, model))
            c.step(100)
            self.assert_no_safety_violations(c)


if __name__ == "__main__":
    unittest.main()
