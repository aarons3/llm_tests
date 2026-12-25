import random
import unittest
from sim import SimCluster
from raft_kv import RaftKVNode


def wait_leader(c, timeout=8000):
    ok = c.run_until(lambda: c.find_leader() is not None, max_ms=timeout)
    assert ok, "no leader elected"
    return c.find_leader()


def fresh(seed=1, **kw):
    c = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=seed, **kw)
    wait_leader(c)
    c.step(400)  # let the leader's current-term noop commit
    return c


class TestCore(unittest.TestCase):
    def test_basic_put_get_cas_delete(self):
        c = fresh(1)
        self.assertEqual(c.submit_and_wait({"type": "put", "key": "x", "value": 42})["value"], 42)
        r = c.submit_and_wait({"type": "get", "key": "x"})
        self.assertTrue(r["found"]); self.assertEqual(r["value"], 42)
        self.assertEqual(r["version"], 1)
        r = c.submit_and_wait({"type": "cas", "key": "x", "expected": 42, "new": 43})
        self.assertTrue(r["swapped"]); self.assertEqual(r["previous"], 42)
        r = c.submit_and_wait({"type": "cas", "key": "x", "expected": 42, "new": 99})
        self.assertFalse(r["swapped"])
        # strict type equality: True != 1
        c.submit_and_wait({"type": "put", "key": "b", "value": True})
        self.assertFalse(c.submit_and_wait({"type": "cas", "key": "b", "expected": 1, "new": 2})["swapped"])
        self.assertTrue(c.submit_and_wait({"type": "delete", "key": "x"})["existed"])
        self.assertFalse(c.submit_and_wait({"type": "delete", "key": "x"})["existed"])
        r = c.submit_and_wait({"type": "get", "key": "missing"})
        self.assertFalse(r["found"]); self.assertIsNone(r["value"])
        self.assertEqual(c.safety_violations, [])

    def test_not_leader(self):
        c = fresh(2)
        leader = c.find_leader()
        follower = [n for n in ["n1", "n2", "n3"] if n != leader][0]
        imm, _ = c.nodes[follower].client_request(c.local_now_ms(follower), "r1", {"type": "put", "key": "a", "value": 1})
        self.assertFalse(imm["ok"]); self.assertEqual(imm["error"], "not_leader")

    def test_pre_vote_isolation(self):
        c = fresh(3)
        leader = c.find_leader()
        term_before = c.nodes[leader].debug_state()["current_term"]
        # isolate a follower (not leader) - it must not increment term via PreVote
        victim = [n for n in ["n1", "n2", "n3"] if n != leader][0]
        c.set_partition([[victim], [n for n in ["n1", "n2", "n3"] if n != victim]])
        c.step(2000)
        self.assertEqual(c.nodes[victim].debug_state()["current_term"], term_before)
        self.assertEqual(c.nodes[victim].debug_state()["role"], "follower")
        c.set_partition(None); c.step(800)
        self.assertIsNotNone(c.find_leader())
        self.assertEqual(c.safety_violations, [])

    def test_transfer_leader(self):
        c = fresh(4)
        leader = c.find_leader()
        target = [n for n in ["n1", "n2", "n3"] if n != leader][0]
        r = c.submit_and_wait({"type": "transfer_leader", "target": target}, timeout_ms=5000)
        self.assertEqual(r, {"ok": True, "new_leader": target})
        c.step(300)
        self.assertEqual(c.find_leader(), target)
        # invalid target
        r = c.submit_and_wait({"type": "transfer_leader", "target": "nope"}, timeout_ms=3000)
        self.assertEqual(r.get("error"), "invalid_target")

    def test_transfer_timeout_blocked(self):
        c = fresh(5)
        leader = c.find_leader()
        target = [n for n in ["n1", "n2", "n3"] if n != leader][0]
        c.block_link(leader, target)
        r = c.submit_and_wait({"type": "transfer_leader", "target": target}, timeout_ms=4000)
        self.assertEqual(r.get("error"), "transfer_timeout")
        self.assertEqual(c.find_leader(), leader)
        c.unblock_link(leader, target)

    def test_persistence_crash_restart(self):
        c = fresh(6)
        c.submit_and_wait({"type": "put", "key": "persist", "value": "hello"})
        victim = c.find_leader()
        self.assertGreater(c.storages[victim].write_count, 0)
        c.crash_node(victim); c.step(1000)
        self.assertIsNotNone(c.find_leader())
        c.restart_node(victim); c.step(600)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "persist"})["value"], "hello")
        self.assertEqual(c.safety_violations, [])

    def test_compaction_and_snapshot_restart(self):
        c = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=7, snapshot_threshold=10)
        wait_leader(c)
        for i in range(30):
            self.assertTrue(c.submit_and_wait({"type": "put", "key": f"k{i}", "value": i})["ok"])
        c.step(200)
        states = [c.nodes[n].debug_state() for n in ["n1", "n2", "n3"]]
        self.assertTrue(all(s["snapshot_index"] > 0 for s in states), states)
        self.assertTrue(all(s["log_length"] < 15 for s in states), states)
        victim = c.find_leader()
        c.crash_node(victim); c.step(800); c.restart_node(victim); c.step(600)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "k29"})["value"], 29)
        self.assertEqual(c.safety_violations, [])


class TestMembership(unittest.TestCase):
    def test_config_add_remove(self):
        c = fresh(8)
        c.add_node_process("n4")
        r = c.submit_and_wait({"type": "config_add", "node_id": "n4"}, timeout_ms=6000)
        self.assertEqual(r, {"ok": True, "members": ["n1", "n2", "n3", "n4"]})
        c.step(300)
        self.assertEqual(c.nodes["n4"].debug_state()["members"], ["n1", "n2", "n3", "n4"])
        r = c.submit_and_wait({"type": "config_remove", "node_id": "n4"}, timeout_ms=6000)
        self.assertEqual(r, {"ok": True, "members": ["n1", "n2", "n3"]})
        self.assertEqual(c.safety_violations, [])

    def test_config_remove_self(self):
        c = fresh(9)
        leader = c.find_leader()
        r = c.submit_and_wait({"type": "config_remove", "node_id": leader}, timeout_ms=6000)
        self.assertEqual(r["ok"], True)
        c.step(1000)
        self.assertIsNotNone(c.find_leader())
        self.assertNotEqual(c.find_leader(), leader)
        self.assertEqual(c.safety_violations, [])

    def test_config_set_full_replacement(self):
        c = fresh(10)
        c.submit_and_wait({"type": "put", "key": "persist", "value": "hello"})
        for n in ["n4", "n5", "n6"]:
            c.add_node_process(n)
        r = c.submit_and_wait({"type": "config_set", "members": ["n4", "n5", "n6"]}, timeout_ms=10000)
        self.assertEqual(r, {"ok": True, "members": ["n4", "n5", "n6"]})
        c.step(800)
        self.assertIn(c.find_leader(), {"n4", "n5", "n6"})
        r = c.submit_and_wait({"type": "get", "key": "persist"}, allowed_nodes={"n4", "n5", "n6"}, timeout_ms=5000)
        self.assertEqual(r["value"], "hello")
        self.assertEqual(c.safety_violations, [])

    def test_config_set_empty_rejected(self):
        c = fresh(11)
        r = c.submit_and_wait({"type": "config_set", "members": []}, timeout_ms=3000)
        self.assertEqual(r.get("error"), "cannot_remove_last")

    def test_config_set_rollback_uncommitted(self):
        c = fresh(12)
        for n in ["n4", "n5", "n6"]:
            c.add_node_process(n)
        leader = c.find_leader()
        # isolate leader alone: joint can only be appended locally, never dual-quorum committed
        rest = [n for n in ["n1", "n2", "n3", "n4", "n5", "n6"] if n != leader]
        c.set_partition([[leader], rest])
        # submit directly (do not wait for completion)
        req = c.submit(leader, {"type": "config_set", "members": ["n4", "n5", "n6"]})
        c.step(600)
        self.assertTrue(c.nodes[leader].debug_state()["in_joint"], c.nodes[leader].debug_state())
        # crash leader, heal: a new leader from old config should roll back
        c.crash_node(leader)
        c.set_partition(None)
        c.step(2000)
        new_leader = c.find_leader()
        self.assertIsNotNone(new_leader)
        # new leader should not be in joint (rolled back) - allow retry time
        c.step(500)
        self.assertFalse(c.nodes[new_leader].debug_state()["in_joint"], c.nodes[new_leader].debug_state())
        self.assertEqual(c.safety_violations, [])


class TestTxnAndLeases(unittest.TestCase):
    def test_txn_bank_transfer(self):
        c = fresh(20)
        c.submit_and_wait({"type": "put", "key": "alice", "value": 100})
        c.submit_and_wait({"type": "put", "key": "bob", "value": 0})
        r = c.submit_and_wait({"type": "txn",
            "compare": [{"key": "alice", "target": "value", "op": ">=", "value": 50}],
            "success": [{"type": "put", "key": "alice", "value": 50}, {"type": "put", "key": "bob", "value": 50}],
            "failure": [{"type": "put", "key": "alice", "value": 999}]})
        self.assertTrue(r["succeeded"]); self.assertEqual(len(r["responses"]), 2)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "alice"})["value"], 50)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "bob"})["value"], 50)
        # failing compare -> failure branch
        r = c.submit_and_wait({"type": "txn",
            "compare": [{"key": "alice", "target": "value", "op": ">=", "value": 1000}],
            "success": [{"type": "put", "key": "alice", "value": 0}],
            "failure": [{"type": "put", "key": "alice", "value": 51}]})
        self.assertFalse(r["succeeded"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "alice"})["value"], 51)
        # version / exists compares on missing key
        r = c.submit_and_wait({"type": "txn",
            "compare": [{"key": "nope", "target": "version", "op": "=", "value": 0}, {"key": "nope", "target": "exists", "op": "=", "value": False}],
            "success": [{"type": "put", "key": "nope", "value": 7}], "failure": []})
        self.assertTrue(r["succeeded"])

    def test_txn_lease_abort_atomic(self):
        c = fresh(21)
        c.submit_and_wait({"type": "put", "key": "a", "value": 1})
        r = c.submit_and_wait({"type": "txn", "compare": [],
            "success": [{"type": "put", "key": "a", "value": 2}, {"type": "put", "key": "b", "value": 3, "lease_id": "missing"}],
            "failure": []})
        self.assertEqual(r.get("error"), "lease_not_found")
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 1)

    def test_lease_grant_keepalive_revoke(self):
        c = fresh(22)
        self.assertTrue(c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 5000})["ok"])
        self.assertEqual(c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 5000}).get("error"), "lease_exists")
        c.submit_and_wait({"type": "put", "key": "k1", "value": "v", "lease_id": "L1"})
        self.assertTrue(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L1"})["ok"])
        self.assertEqual(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "nope"}).get("error"), "lease_not_found")
        r = c.submit_and_wait({"type": "lease_revoke", "lease_id": "L1"})
        self.assertTrue(r["revoked"]); self.assertEqual(r["deleted_keys"], ["k1"])
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "k1"})["found"])

    def test_lease_auto_expiry(self):
        c = fresh(23)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 300})
        c.submit_and_wait({"type": "put", "key": "temp", "value": 1, "lease_id": "L"})
        c.step(900)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "temp"})["found"])
        self.assertEqual(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L"}).get("error"), "lease_not_found")

    def test_lease_expiry_across_failover(self):
        c = fresh(24)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 2000})
        c.submit_and_wait({"type": "put", "key": "temp", "value": 1, "lease_id": "L"})
        leader = c.find_leader()
        c.crash_node(leader); c.step(1000)
        self.assertIsNotNone(c.find_leader())
        # new leader re-arms full TTL, so keepalive works and key survives briefly
        self.assertTrue(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L"})["ok"])
        c.step(2500)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "temp"})["found"])
        self.assertEqual(c.safety_violations, [])

    def test_clock_skew_lease_no_divergence(self):
        c = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=25,
                       clock_offsets_ms={"n1": 1400, "n2": 0, "n3": 700})
        wait_leader(c)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 400})
        c.submit_and_wait({"type": "put", "key": "k", "value": 1, "lease_id": "L"})
        c.step(1500)
        # all nodes that have applied the expiry must agree exactly
        applied = [(c.nodes[n].kv, c.nodes[n].revision) for n in ["n1", "n2", "n3"]]
        self.assertEqual(applied[0], applied[1])
        self.assertEqual(applied[1], applied[2])
        self.assertEqual(applied[0][0], {})
        self.assertEqual(c.safety_violations, [])


class TestChaos(unittest.TestCase):
    def test_50_seed_chaos_linearizability(self):
        for seed in range(50):
            with self.subTest(seed=seed):
                c = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=seed,
                               drop_rate=0.03, dup_rate=0.03,
                               clock_offsets_ms={"n1": (seed % 3) * 400, "n2": 0, "n3": 300})
                wait_leader(c, timeout=6000)
                rng = random.Random(seed * 7 + 1)
                last = None
                for i in range(8):
                    val = rng.randint(0, 1000)
                    r = c.submit_and_wait({"type": "put", "key": "shared", "value": val}, timeout_ms=4000)
                    self.assertTrue(r and r.get("ok"), f"seed {seed} put {i} -> {r}")
                    last = val
                    if i % 3 == 0:
                        r = c.submit_and_wait({"type": "get", "key": "shared"}, timeout_ms=4000)
                        self.assertTrue(r and r.get("ok"), f"seed {seed} get -> {r}")
                        self.assertEqual(r["value"], last)
                self.assertEqual(c.safety_violations, [])
                c.step(400)
                # nodes at max last_applied agree on state
                max_applied = max(c.nodes[n].debug_state()["last_applied"] for n in ["n1", "n2", "n3"])
                import json as _json
                states = {_json.dumps((c.nodes[n].kv, c.nodes[n].revision), sort_keys=True) for n in ["n1", "n2", "n3"]
                          if c.nodes[n].debug_state()["last_applied"] == max_applied}
                self.assertEqual(len(states), 1, f"seed {seed} divergence {states}")


if __name__ == "__main__":
    unittest.main()
