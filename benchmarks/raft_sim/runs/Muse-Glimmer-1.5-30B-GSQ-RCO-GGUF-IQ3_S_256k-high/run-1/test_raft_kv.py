import random
import unittest
from sim import SimCluster
from raft_kv import RaftKVNode


def make_cluster(seed=42, ids=("n1", "n2", "n3"), **kw):
    c = SimCluster(RaftKVNode, list(ids), seed=seed, **kw)
    ok = c.run_until(lambda: c.find_leader() is not None, max_ms=5000)
    assert ok, f"no leader for seed {seed}"
    return c


class TestRaftKV(unittest.TestCase):
    def test_basic_put_get_cas_delete(self):
        c = make_cluster(1)
        self.assertEqual(c.submit_and_wait({"type": "put", "key": "a", "value": 1})["value"], 1)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 1)
        self.assertEqual(c.submit_and_wait({"type": "cas", "key": "a", "expected": 1, "new": 2})["swapped"], True)
        self.assertEqual(c.submit_and_wait({"type": "cas", "key": "a", "expected": 1, "new": 3})["swapped"], False)
        self.assertEqual(c.submit_and_wait({"type": "delete", "key": "a"})["existed"], True)
        self.assertEqual(c.submit_and_wait({"type": "delete", "key": "a"})["existed"], False)
        r = c.submit_and_wait({"type": "get", "key": "a"})
        self.assertFalse(r["found"])
        self.assertEqual(c.safety_violations, [])

    def test_not_leader_and_dedup(self):
        c = make_cluster(2)
        follower = [n for n in ("n1", "n2", "n3") if n != c.find_leader()][0]
        r = c.submit_and_wait({"type": "put", "key": "x", "value": 1}, target=follower, follow_redirects=False, timeout_ms=2000)
        # submit_and_wait may redirect; direct submit must give not_leader
        rid = c.submit(follower, {"type": "put", "key": "y", "value": 2})
        self.assertEqual(c.records[rid].response["error"], "not_leader")
        # dedup: same req_id twice -> single revision bump
        c.submit_and_wait({"type": "put", "key": "d", "value": 1}, req_id="dup-1")
        rev_before = c.submit_and_wait({"type": "get", "key": "d"})["revision"]
        c.submit_and_wait({"type": "put", "key": "d", "value": 1}, req_id="dup-1")
        rev_after = c.submit_and_wait({"type": "get", "key": "d"})["revision"]
        self.assertEqual(rev_before, rev_after)

    def test_txn_bank_transfer(self):
        c = make_cluster(3)
        c.submit_and_wait({"type": "put", "key": "alice", "value": 100})
        c.submit_and_wait({"type": "put", "key": "bob", "value": 0})
        r = c.submit_and_wait({"type": "txn",
                               "compare": [{"key": "alice", "target": "value", "op": ">=", "value": 30}],
                               "success": [{"type": "put", "key": "alice", "value": 70}, {"type": "put", "key": "bob", "value": 30}],
                               "failure": [{"type": "put", "key": "alice", "value": 999}]})
        self.assertTrue(r["succeeded"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "alice"})["value"], 70)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "bob"})["value"], 30)
        r = c.submit_and_wait({"type": "txn",
                               "compare": [{"key": "alice", "target": "value", "op": ">=", "value": 100}],
                               "success": [{"type": "put", "key": "alice", "value": 0}],
                               "failure": [{"type": "put", "key": "alice", "value": 70}]})
        self.assertFalse(r["succeeded"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "alice"})["value"], 70)
        # txn with bad lease aborts atomically
        r = c.submit_and_wait({"type": "txn", "compare": [],
                               "success": [{"type": "put", "key": "alice", "value": 0, "lease_id": "nope"}],
                               "failure": []})
        self.assertEqual(r["error"], "lease_not_found")
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "alice"})["value"], 70)

    def test_prevote_isolation(self):
        c = make_cluster(4)
        leader = c.find_leader()
        term_before = c.nodes[leader].debug_state()["current_term"]
        others = [n for n in ("n1", "n2", "n3") if n != leader]
        c.set_partition([[leader], others])
        c.step(1200)
        # Isolated node must not advance its term via Pre-Vote
        self.assertEqual(c.nodes[leader].debug_state()["current_term"], term_before)
        self.assertIsNotNone(c.find_leader(allowed=set(others)))
        c.set_partition(None)
        c.step(500)
        self.assertEqual(c.safety_violations, [])

    def test_linearizable_read_partitioned_leader(self):
        c = make_cluster(5)
        c.submit_and_wait({"type": "put", "key": "k", "value": 1})
        leader = c.find_leader()
        others = [n for n in ("n1", "n2", "n3") if n != leader]
        c.set_partition([[leader], others])
        rid = c.submit(leader, {"type": "get", "key": "k"})
        c.step(400)
        # ReadIndex barrier cannot commit while partitioned -> no stale response
        self.assertIsNone(c.records[rid].response)
        c.set_partition(None)
        c.step(600)
        # Either the barrier completes, or the old leader steps down and fails
        # the pending read with not_leader -- never a stale success.
        resp = c.records[rid].response
        self.assertIsNotNone(resp)
        if resp.get("ok"):
            self.assertTrue(resp["found"])
        else:
            self.assertEqual(resp["error"], "not_leader")
        self.assertTrue(c.submit_and_wait({"type": "get", "key": "k"})["found"])

    def test_transfer_leader(self):
        for seed in range(5):
            c = make_cluster(seed)
            leader = c.find_leader()
            target = [n for n in ("n1", "n2", "n3") if n != leader][0]
            r = c.submit_and_wait({"type": "transfer_leader", "target": target}, target=leader, timeout_ms=4000)
            self.assertEqual(r, {"ok": True, "new_leader": target}, f"seed {seed}")
            c.step(200)
            self.assertEqual(c.find_leader(), target)
            self.assertEqual(c.safety_violations, [])

    def test_transfer_timeout(self):
        c = make_cluster(6)
        leader = c.find_leader()
        target = [n for n in ("n1", "n2", "n3") if n != leader][0]
        c.block_link(leader, target)
        c.block_link(target, leader)
        r = c.submit_and_wait({"type": "transfer_leader", "target": target}, target=leader, timeout_ms=4000)
        self.assertEqual(r.get("error"), "transfer_timeout")
        c.clear_network_faults()
        c.step(300)

    def test_compaction_and_snapshot_restart(self):
        c = make_cluster(7, snapshot_threshold=10)
        for i in range(30):
            self.assertTrue(c.submit_and_wait({"type": "put", "key": f"k{i % 5}", "value": i})["ok"])
        c.step(500)
        states = [c.nodes[n].debug_state() for n in ("n1", "n2", "n3")]
        self.assertTrue(all(s["snapshot_index"] > 0 for s in states), states)
        victim = states[0]["node_id"]
        c.crash_node(victim)
        c.step(1000)
        self.assertIsNotNone(c.find_leader())
        c.restart_node(victim)
        c.step(1000)
        self.assertTrue(c.submit_and_wait({"type": "get", "key": "k0"})["found"])
        self.assertEqual(c.safety_violations, [])

    def test_persistence_crash_restart(self):
        c = make_cluster(8)
        c.submit_and_wait({"type": "put", "key": "persist", "value": 42})
        victim = [n for n in ("n1", "n2", "n3") if n != c.find_leader()][0]
        term_before = c.nodes[victim].debug_state()["current_term"]
        c.crash_node(victim)
        c.step(300)
        c.restart_node(victim)
        c.step(800)
        self.assertGreaterEqual(c.nodes[victim].debug_state()["current_term"], term_before)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "persist"})["value"], 42)

    def test_leases(self):
        c = make_cluster(9)
        self.assertTrue(c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 400})["ok"])
        self.assertEqual(c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 400})["error"], "lease_exists")
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "lk", "value": "v", "lease_id": "L1"})["ok"])
        self.assertTrue(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L1"})["ok"])
        r = c.submit_and_wait({"type": "lease_revoke", "lease_id": "L1"})
        self.assertEqual(r["deleted_keys"], ["lk"])
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "lk"})["found"])
        # auto-expiry
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L2", "ttl_ms": 300})
        c.submit_and_wait({"type": "put", "key": "lk2", "value": 1, "lease_id": "L2"})
        c.step(900)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "lk2"})["found"])
        self.assertEqual(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L2"})["error"], "lease_not_found")
        self.assertEqual(c.safety_violations, [])

    def test_lease_expiry_across_failover(self):
        c = make_cluster(10)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 600})
        c.submit_and_wait({"type": "put", "key": "lk", "value": 1, "lease_id": "L"})
        leader = c.find_leader()
        c.crash_node(leader)
        c.step(1200)
        self.assertIsNotNone(c.find_leader())
        c.step(1200)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "lk"})["found"])
        self.assertEqual(c.safety_violations, [])

    def test_config_add_remove(self):
        c = make_cluster(11)
        c.add_node_process("n4")
        self.assertEqual(c.submit_and_wait({"type": "config_add", "node_id": "n4"})["members"], ["n1", "n2", "n3", "n4"])
        c.step(500)
        self.assertEqual(c.submit_and_wait({"type": "config_remove", "node_id": "n4"})["members"], ["n1", "n2", "n3"])
        self.assertEqual(c.safety_violations, [])

    def test_config_set_full_replacement(self):
        c = make_cluster(12)
        c.submit_and_wait({"type": "put", "key": "pre", "value": 1})
        for nid in ("n4", "n5", "n6"):
            c.add_node_process(nid)
        r = c.submit_and_wait({"type": "config_set", "members": ["n4", "n5", "n6"]}, timeout_ms=10000)
        self.assertEqual(r, {"ok": True, "members": ["n4", "n5", "n6"]})
        c.step(1500)
        self.assertIsNotNone(c.find_leader(allowed={"n4", "n5", "n6"}))
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "post", "value": 2},
                                          allowed_nodes={"n4", "n5", "n6"}, timeout_ms=8000)["ok"])
        self.assertEqual(c.safety_violations, [])

    def test_config_set_empty_and_rollback(self):
        c = make_cluster(13)
        self.assertEqual(c.submit_and_wait({"type": "config_set", "members": []})["error"], "cannot_remove_last")
        c.submit_and_wait({"type": "put", "key": "warm", "value": 1})  # commit in current term
        leader = c.find_leader()
        others = [n for n in ("n1", "n2", "n3") if n != leader]
        c.set_partition([[leader], others])
        rid = c.submit(leader, {"type": "config_set", "members": ["n1", "n2"]})
        c.step(300)
        self.assertTrue(c.nodes[leader].debug_state()["in_joint"])
        c.set_partition(None)
        c.step(2000)
        # Uncommitted joint entry rolled back by new leader
        self.assertFalse(c.nodes[c.find_leader()].debug_state()["in_joint"])
        self.assertEqual(c.records[rid].response["error"], "not_leader")
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "z", "value": 1})["ok"])
        self.assertEqual(c.safety_violations, [])

    def test_clock_skew_no_divergence(self):
        c = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=14,
                       clock_offsets_ms={"n1": 1400, "n2": -1400, "n3": 700})
        self.assertTrue(c.run_until(lambda: c.find_leader() is not None, max_ms=6000))
        c.submit_and_wait({"type": "put", "key": "a", "value": 1})
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 600})
        c.submit_and_wait({"type": "put", "key": "lk", "value": 9, "lease_id": "L"})
        c.step(2000)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "lk"})["found"])
        c.step(600)  # let followers catch up via heartbeats
        applied = {c.nodes[n].debug_state()["last_applied"] for n in ("n1", "n2", "n3")}
        self.assertEqual(len(applied), 1, applied)
        self.assertEqual(c.safety_violations, [])

    def test_linearizability_sweep(self):
        for seed in range(10):
            rng = random.Random(seed)
            c = make_cluster(100 + seed)
            model = {}
            for i in range(12):
                k = f"k{rng.randint(0, 2)}"
                if rng.random() < 0.6:
                    v = rng.randint(0, 100)
                    self.assertTrue(c.submit_and_wait({"type": "put", "key": k, "value": v})["ok"])
                    model[k] = v
                else:
                    r = c.submit_and_wait({"type": "get", "key": k})
                    if k in model:
                        self.assertTrue(r["found"])
                        self.assertEqual(r["value"], model[k])
                    else:
                        self.assertFalse(r["found"])
            self.assertEqual(c.safety_violations, [])

    def test_chaos_50_seeds(self):
        for seed in range(50):
            c = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=seed,
                           drop_rate=0.05, dup_rate=0.05)
            self.assertTrue(c.run_until(lambda: c.find_leader() is not None, max_ms=6000), f"seed {seed}")
            rng = random.Random(seed * 7 + 1)
            model = {}
            for i in range(6):
                k = f"k{rng.randint(0, 2)}"
                if rng.random() < 0.7:
                    v = rng.randint(0, 50)
                    r = c.submit_and_wait({"type": "put", "key": k, "value": v}, timeout_ms=8000)
                    self.assertTrue(r and r.get("ok"), f"seed {seed} put {r}")
                    model[k] = v
                else:
                    r = c.submit_and_wait({"type": "get", "key": k}, timeout_ms=8000)
                    self.assertTrue(r and r.get("ok"), f"seed {seed} get {r}")
                    if k in model:
                        self.assertEqual(r["value"], model[k])
            self.assertEqual(c.safety_violations, [], f"seed {seed}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
