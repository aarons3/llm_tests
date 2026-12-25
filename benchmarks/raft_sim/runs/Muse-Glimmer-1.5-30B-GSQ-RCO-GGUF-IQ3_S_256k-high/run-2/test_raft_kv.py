import unittest
from sim import SimCluster
from raft_kv import RaftKVNode


def wait_leader(c, max_ms=5000):
    return c.run_until(lambda: c.find_leader() is not None, max_ms=max_ms)


def fresh(seed=1, **kwargs):
    c = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=seed, **kwargs)
    assert wait_leader(c), "no leader"
    c.step(500)  # let leader commit its term entry
    return c


class TestBasic(unittest.TestCase):
    def test_put_get_cas_delete(self):
        c = fresh(1)
        self.assertEqual(c.submit_and_wait({"type": "put", "key": "a", "value": 1})["value"], 1)
        r = c.submit_and_wait({"type": "get", "key": "a"})
        self.assertTrue(r["found"] and r["value"] == 1)
        r = c.submit_and_wait({"type": "cas", "key": "a", "expected": 1, "new": 2})
        self.assertTrue(r["swapped"] and r["previous"] == 1)
        r = c.submit_and_wait({"type": "cas", "key": "a", "expected": 1, "new": 3})
        self.assertFalse(r["swapped"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 2)
        r = c.submit_and_wait({"type": "delete", "key": "a"})
        self.assertTrue(r["existed"])
        r = c.submit_and_wait({"type": "delete", "key": "a"})
        self.assertFalse(r["existed"])
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "a"})["found"])
        self.assertEqual(c.safety_violations, [])

    def test_cas_strict_bool_vs_int(self):
        c = fresh(2)
        c.submit_and_wait({"type": "put", "key": "b", "value": True})
        r = c.submit_and_wait({"type": "cas", "key": "b", "expected": 1, "new": 9})
        self.assertFalse(r["swapped"])  # True != 1 strictly
        r = c.submit_and_wait({"type": "cas", "key": "b", "expected": True, "new": 9})
        self.assertTrue(r["swapped"])

    def test_single_node(self):
        c = SimCluster(RaftKVNode, ["solo"], seed=3)
        self.assertTrue(wait_leader(c))
        self.assertEqual(c.submit_and_wait({"type": "put", "key": "x", "value": 42})["value"], 42)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "x"})["value"], 42)

    def test_dedup_retry(self):
        c = fresh(4)
        r1 = c.submit_and_wait({"type": "put", "key": "d", "value": 1}, req_id="dup-1")
        self.assertTrue(r1["ok"])
        r2 = c.submit_and_wait({"type": "put", "key": "d", "value": 999}, req_id="dup-1")
        # cached response, no second mutation
        self.assertEqual(r2["value"], 1)
        g = c.submit_and_wait({"type": "get", "key": "d"})
        self.assertEqual((g["value"], g["version"]), (1, 1))

    def test_not_leader(self):
        c = fresh(5)
        leader = c.find_leader()
        follower = next(n for n in c.nodes if n != leader)
        imm, _ = c.nodes[follower].client_request(c.local_now_ms(follower), "r-notleader", {"type": "put", "key": "x", "value": 1})
        self.assertFalse(imm["ok"])
        self.assertEqual(imm["error"], "not_leader")
        self.assertEqual(imm["leader_hint"], leader)


class TestTxn(unittest.TestCase):
    def test_bank_transfer(self):
        c = fresh(6)
        c.submit_and_wait({"type": "put", "key": "alice", "value": 100})
        c.submit_and_wait({"type": "put", "key": "bob", "value": 0})
        r = c.submit_and_wait({"type": "txn",
            "compare": [{"key": "alice", "target": "value", "op": ">=", "value": 30}],
            "success": [{"type": "put", "key": "alice", "value": 70}, {"type": "put", "key": "bob", "value": 30}],
            "failure": [{"type": "put", "key": "alice", "value": 0}]})
        self.assertTrue(r["succeeded"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "alice"})["value"], 70)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "bob"})["value"], 30)
        # insufficient funds -> failure branch
        r = c.submit_and_wait({"type": "txn",
            "compare": [{"key": "alice", "target": "value", "op": ">=", "value": 80}],
            "success": [{"type": "put", "key": "alice", "value": 0}],
            "failure": [{"type": "get", "key": "alice"}]})
        self.assertFalse(r["succeeded"])
        self.assertEqual(r["responses"][0]["value"], 70)

    def test_txn_missing_and_version(self):
        c = fresh(7)
        r = c.submit_and_wait({"type": "txn",
            "compare": [{"key": "nope", "target": "exists", "op": "=", "value": False},
                        {"key": "nope", "target": "version", "op": "=", "value": 0}],
            "success": [{"type": "put", "key": "nope", "value": 5}],
            "failure": []})
        self.assertTrue(r["succeeded"])
        r = c.submit_and_wait({"type": "txn",
            "compare": [{"key": "nope", "target": "value", "op": "<", "value": None}],
            "success": [{"type": "put", "key": "nope", "value": 99}],
            "failure": []})
        self.assertFalse(r["succeeded"])  # None comparison is False
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "nope"})["value"], 5)

    def test_txn_lease_abort_atomic(self):
        c = fresh(8)
        c.submit_and_wait({"type": "put", "key": "pre", "value": 1})
        r = c.submit_and_wait({"type": "txn", "compare": [],
            "success": [{"type": "put", "key": "pre", "value": 2}, {"type": "put", "key": "bad", "value": 1, "lease_id": "unknown"}],
            "failure": []})
        self.assertFalse(r["ok"])
        self.assertEqual(r["error"], "lease_not_found")
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "pre"})["value"], 1)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "bad"})["found"])


class TestLeases(unittest.TestCase):
    def test_grant_keepalive_revoke(self):
        c = fresh(9)
        self.assertTrue(c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 2000})["ok"])
        r = c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 2000})
        self.assertEqual(r["error"], "lease_exists")
        c.submit_and_wait({"type": "put", "key": "lk", "value": 42, "lease_id": "L1"})
        self.assertTrue(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L1"})["ok"])
        r = c.submit_and_wait({"type": "lease_revoke", "lease_id": "L1"})
        self.assertTrue(r["revoked"] and r["deleted_keys"] == ["lk"])
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "lk"})["found"])
        r = c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L1"})
        self.assertEqual(r["error"], "lease_not_found")
        r = c.submit_and_wait({"type": "put", "key": "z", "value": 1, "lease_id": "L1"})
        self.assertEqual(r["error"], "lease_not_found")

    def test_auto_expiry(self):
        c = fresh(10)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 200})
        c.submit_and_wait({"type": "put", "key": "lk", "value": 1, "lease_id": "L"})
        c.step(500)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "lk"})["found"])
        r = c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L"})
        self.assertEqual(r["error"], "lease_not_found")

    def test_expiry_across_failover(self):
        c = fresh(11)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 800})
        c.submit_and_wait({"type": "put", "key": "lk", "value": 7, "lease_id": "L"})
        leader = c.find_leader()
        c.crash_node(leader)
        self.assertTrue(wait_leader(c, 5000))
        # new leader re-arms ttl; keepalive should still work, then expiry deletes key
        self.assertTrue(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L"})["ok"])
        c.step(1200)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "lk"})["found"])


class TestElectionTransfer(unittest.TestCase):
    def test_prevote_isolation_no_term_bump(self):
        c = fresh(12)
        leader = c.find_leader()
        iso = next(n for n in c.nodes if n != leader)
        term_before = c.nodes[iso].debug_state()["current_term"]
        c.set_partition([[iso], [n for n in c.nodes if n != iso]])
        c.step(1200)
        # PreVote must not increment term of isolated node
        self.assertEqual(c.nodes[iso].debug_state()["current_term"], term_before)
        c.set_partition(None)
        c.step(800)
        self.assertEqual(c.safety_violations, [])

    def test_transfer_leader(self):
        c = fresh(13)
        lead = c.find_leader()
        target = next(n for n in c.nodes if n != lead)
        r = c.submit_and_wait({"type": "transfer_leader", "target": target}, timeout_ms=5000)
        self.assertEqual(r, {"ok": True, "new_leader": target})
        c.step(600)
        self.assertEqual(c.find_leader(), target)

    def test_transfer_timeout(self):
        c = fresh(14)
        lead = c.find_leader()
        target = next(n for n in c.nodes if n != lead)
        c.block_link(lead, target); c.block_link(target, lead)
        r = c.submit_and_wait({"type": "transfer_leader", "target": target}, timeout_ms=3000)
        self.assertEqual(r["error"], "transfer_timeout")
        self.assertEqual(c.find_leader(), lead)
        c.clear_network_faults(); c.step(400)
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "x", "value": 1})["ok"])

    def test_transfer_invalid_and_pause(self):
        c = fresh(15)
        lead = c.find_leader()
        r = c.submit_and_wait({"type": "transfer_leader", "target": lead})
        self.assertEqual(r["error"], "invalid_target")
        target = next(n for n in c.nodes if n != lead)
        c.block_link(lead, target); c.block_link(target, lead)
        rid = c.submit(lead, {"type": "transfer_leader", "target": target}, req_id="tr-1")
        imm, _ = c.nodes[lead].client_request(c.local_now_ms(lead), "paused-1", {"type": "put", "key": "p", "value": 1})
        self.assertEqual(imm["error"], "transfer_in_progress")
        c.clear_network_faults(); c.step(1200)


class TestCompactionPersistence(unittest.TestCase):
    def test_compaction_and_restart(self):
        c = fresh(16, snapshot_threshold=10)
        for i in range(30):
            c.submit_and_wait({"type": "put", "key": f"k{i % 5}", "value": i})
        c.step(300)
        states = [c.nodes[n].debug_state() for n in c.nodes]
        self.assertTrue(all(s["snapshot_index"] > 0 for s in states), states)
        self.assertTrue(all(s["log_length"] <= 12 for s in states), states)
        # crash+restart a follower, data must survive from snapshot/log
        follower = next(n for n in c.nodes if c.nodes[n].debug_state()["role"] != "leader")
        c.crash_node(follower); c.step(300); c.restart_node(follower); c.step(600)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "k4"})["value"], 29)
        self.assertEqual(c.safety_violations, [])

    def test_crash_leader_recovers_committed(self):
        c = fresh(17)
        c.submit_and_wait({"type": "put", "key": "durable", "value": "yes"})
        leader = c.find_leader()
        c.crash_node(leader)
        self.assertTrue(wait_leader(c, 5000))
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "durable"})["value"], "yes")


class TestMembership(unittest.TestCase):
    def test_config_add_remove(self):
        c = fresh(18)
        c.add_node_process("n4", initial_members=["n1", "n2", "n3"])
        r = c.submit_and_wait({"type": "config_add", "node_id": "n4"})
        self.assertEqual(r["members"], ["n1", "n2", "n3", "n4"])
        c.step(400)
        r = c.submit_and_wait({"type": "config_remove", "node_id": "n4"})
        self.assertEqual(r["members"], ["n1", "n2", "n3"])
        self.assertEqual(c.safety_violations, [])

    def test_config_set_full_replacement(self):
        c = fresh(19)
        c.submit_and_wait({"type": "put", "key": "k", "value": 99})
        for nid in ["n4", "n5", "n6"]:
            c.add_node_process(nid, initial_members=["n1", "n2", "n3"])
        r = c.submit_and_wait({"type": "config_set", "members": ["n4", "n5", "n6"]}, timeout_ms=10000)
        self.assertEqual(r, {"ok": True, "members": ["n4", "n5", "n6"]})
        c.step(800)
        self.assertIn(c.find_leader(), {"n4", "n5", "n6"})
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "k"}, allowed_nodes={"n4", "n5", "n6"})["value"], 99)
        self.assertEqual(c.safety_violations, [])

    def test_config_set_empty_and_in_progress(self):
        c = fresh(20)
        self.assertEqual(c.submit_and_wait({"type": "config_set", "members": []})["error"], "cannot_remove_last")
        # isolate leader, start joint (uncommitted), second attempt rejected
        lead = c.find_leader()
        for nid in ["n4", "n5", "n6"]:
            c.add_node_process(nid, initial_members=["n1", "n2", "n3"])
        c.set_partition([[lead], [n for n in c.nodes if n != lead]])
        c.submit(lead, {"type": "config_set", "members": ["n4", "n5", "n6"]}, req_id="cfg-p")
        c.step(100)
        imm, _ = c.nodes[lead].client_request(c.local_now_ms(lead), "cfg-2", {"type": "config_set", "members": ["n4", "n5", "n6"]})
        self.assertEqual(imm["error"], "config_in_progress")
        c.set_partition(None); c.step(1500)
        # either first completes after heal or a retry succeeds; membership eventually new or old but stable
        self.assertTrue(wait_leader(c, 5000))

    def test_uncommitted_joint_rollback_on_leader_crash(self):
        c = fresh(21)
        for nid in ["n4", "n5", "n6"]:
            c.add_node_process(nid, initial_members=["n1", "n2", "n3"])
        lead = c.find_leader()
        c.set_partition([[lead], [n for n in c.nodes if n != lead]])
        c.submit(lead, {"type": "config_set", "members": ["n4", "n5", "n6"]}, req_id="cfg-rollback")
        c.step(100)
        c.crash_node(lead)
        c.set_partition(None)
        # new leader from old members; joint was uncommitted and only on crashed leader
        self.assertTrue(wait_leader(c, 5000))
        c.step(500)
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "after", "value": 1})["ok"])
        c.restart_node(lead); c.step(800)
        self.assertEqual(c.safety_violations, [])

    def test_config_remove_self(self):
        c = fresh(22)
        lead = c.find_leader()
        r = c.submit_and_wait({"type": "config_remove", "node_id": lead})
        self.assertEqual(r["ok"], True)
        self.assertNotIn(lead, r["members"])
        c.step(600)
        self.assertNotEqual(c.find_leader(), lead)


class TestClockSkew(unittest.TestCase):
    def test_clock_skew_no_divergence(self):
        c = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=23,
                       clock_offsets_ms={"n1": 1400, "n2": -1400, "n3": 700})
        self.assertTrue(wait_leader(c, 8000))
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 300})
        c.submit_and_wait({"type": "put", "key": "lk", "value": 5, "lease_id": "L"})
        for i in range(10):
            c.submit_and_wait({"type": "put", "key": f"s{i % 3}", "value": i})
        c.step(700)  # lease expires via leader only
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "lk"})["found"])
        # all live nodes must have identical SM (kv + revision)
        kvs = []
        for n in sorted(c.nodes):
            if c.nodes[n]:
                kvs.append((c.nodes[n].kv, c.nodes[n].revision))
        for kv, rev in kvs[1:]:
            self.assertEqual(kv, kvs[0][0])
            self.assertEqual(rev, kvs[0][1])
        self.assertEqual(c.safety_violations, [])


class TestChaos(unittest.TestCase):
    def test_50_seed_chaos(self):
        for seed in range(50):
            c = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=seed,
                           drop_rate=0.03, dup_rate=0.01)
            if not wait_leader(c, 5000):
                self.fail(f"seed {seed}: no leader")
            model = {}
            for i in range(8):
                key = f"k{i % 3}"
                r = c.submit_and_wait({"type": "put", "key": key, "value": i}, timeout_ms=5000)
                self.assertTrue(r and r.get("ok"), f"seed {seed} put {i} -> {r}")
                model[key] = i
                r = c.submit_and_wait({"type": "get", "key": key}, timeout_ms=5000)
                self.assertTrue(r and r.get("ok") and r.get("value") == i,
                                f"seed {seed} get {key} -> {r}")
            self.assertEqual(c.safety_violations, [], f"seed {seed}")

    def test_linearizability_sweep(self):
        c = fresh(99)
        model = {}
        ops = []
        for i in range(30):
            key = f"key{i % 4}"
            if i % 3 == 0:
                r = c.submit_and_wait({"type": "put", "key": key, "value": i})
                self.assertTrue(r["ok"]); model[key] = i
            elif i % 3 == 1:
                r = c.submit_and_wait({"type": "get", "key": key})
                self.assertTrue(r["ok"])
                if key in model:
                    self.assertEqual(r["value"], model[key], f"stale read at {i}")
                else:
                    self.assertFalse(r["found"])
            else:
                exp = model.get(key)
                r = c.submit_and_wait({"type": "cas", "key": key, "expected": exp, "new": i * 10})
                self.assertTrue(r["ok"])
                if r["swapped"]:
                    model[key] = i * 10
                else:
                    self.assertEqual(r["previous"], exp)
        self.assertEqual(c.safety_violations, [])


if __name__ == "__main__":
    unittest.main()
