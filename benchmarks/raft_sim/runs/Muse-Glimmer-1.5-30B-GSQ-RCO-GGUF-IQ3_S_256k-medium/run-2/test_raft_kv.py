import unittest
from sim import SimCluster
from raft_kv import RaftKVNode

def make(seed=42, **kw):
    c = SimCluster(RaftKVNode, ["n1","n2","n3"], seed=seed, **kw)
    c.step(900)
    assert c.find_leader(), "no leader"
    return c

class TestCore(unittest.TestCase):
    def test_put_get_cas_delete(self):
        c = make()
        self.assertEqual(c.submit_and_wait({"type":"put","key":"a","value":1})["value"], 1)
        self.assertTrue(c.submit_and_wait({"type":"get","key":"a"})["found"])
        r = c.submit_and_wait({"type":"cas","key":"a","expected":1,"new":2})
        self.assertTrue(r["swapped"]); self.assertEqual(r["previous"], 1)
        r = c.submit_and_wait({"type":"cas","key":"a","expected":1,"new":3})
        self.assertFalse(r["swapped"])
        self.assertTrue(c.submit_and_wait({"type":"delete","key":"a"})["existed"])
        self.assertFalse(c.submit_and_wait({"type":"get","key":"a"})["found"])
        self.assertEqual(c.safety_violations, [])

    def test_not_leader_and_failover(self):
        c = make()
        leader = c.find_leader()
        follower = [n for n in c.nodes if n != leader][0]
        imm, out = c.nodes[follower].client_request(c.local_now_ms(follower), "x1", {"type":"put","key":"k","value":1})
        self.assertFalse(imm["ok"]); self.assertEqual(imm["error"], "not_leader")
        c.crash_node(leader); c.step(1500)
        self.assertIsNotNone(c.find_leader())
        self.assertTrue(c.submit_and_wait({"type":"put","key":"k","value":1})["ok"])

    def test_prevote_isolation(self):
        c = make()
        leader = c.find_leader()
        isolated = [n for n in c.nodes if n != leader][0]
        rest = [n for n in c.nodes if n != isolated]
        c.set_partition([[isolated], rest])
        c.step(1500)
        # isolated single node must not elect itself via PreVote (no quorum)
        self.assertIsNone(c.find_leader(allowed={isolated}))
        c.set_partition(None); c.step(1500)
        self.assertIsNotNone(c.find_leader())

    def test_transfer_leader(self):
        c = make()
        target = [n for n in c.nodes if n != c.find_leader()][0]
        r = c.submit_and_wait({"type":"transfer_leader","target":target}, timeout_ms=4000)
        self.assertEqual(r, {"ok":True, "new_leader": target})
        self.assertEqual(c.find_leader(), target)

    def test_compaction_and_restart(self):
        c = make(snapshot_threshold=10)
        for i in range(30):
            self.assertTrue(c.submit_and_wait({"type":"put","key":f"k{i}","value":i})["ok"])
        c.step(500)
        leaders = [n for n in c.nodes if c.nodes[n].debug_state()["snapshot_index"] > 0]
        self.assertTrue(leaders, "expected snapshot")
        nid = leaders[0]
        c.crash_node(nid); c.restart_node(nid); c.step(1000)
        self.assertTrue(c.submit_and_wait({"type":"get","key":"k29"})["found"])
        self.assertEqual(c.safety_violations, [])

class TestMVCCLeases(unittest.TestCase):
    def test_txn_bank_transfer(self):
        c = make()
        c.submit_and_wait({"type":"put","key":"alice","value":100})
        c.submit_and_wait({"type":"put","key":"bob","value":0})
        r = c.submit_and_wait({"type":"txn",
            "compare":[{"key":"alice","target":"value","op":">=","value":50}],
            "success":[{"type":"put","key":"alice","value":50},{"type":"put","key":"bob","value":50}],
            "failure":[{"type":"put","key":"alice","value":999}]})
        self.assertTrue(r["succeeded"]); self.assertEqual(len(r["responses"]), 2)
        self.assertEqual(c.submit_and_wait({"type":"get","key":"alice"})["value"], 50)
        self.assertEqual(c.submit_and_wait({"type":"get","key":"bob"})["value"], 50)
        r = c.submit_and_wait({"type":"txn",
            "compare":[{"key":"alice","target":"value","op":">=","value":100}],
            "success":[{"type":"put","key":"alice","value":0}],"failure":[{"type":"put","key":"alice","value":51}]})
        self.assertFalse(r["succeeded"])
        self.assertEqual(c.submit_and_wait({"type":"get","key":"alice"})["value"], 51)

    def test_lease_revoke_and_expiry(self):
        c = make()
        self.assertTrue(c.submit_and_wait({"type":"lease_grant","lease_id":"L1","ttl_ms":400})["ok"])
        c.submit_and_wait({"type":"put","key":"lk","value":"v","lease_id":"L1"})
        self.assertTrue(c.submit_and_wait({"type":"lease_keepalive","lease_id":"L1"})["ok"])
        r = c.submit_and_wait({"type":"lease_revoke","lease_id":"L1"})
        self.assertTrue(r["revoked"]); self.assertEqual(r["deleted_keys"], ["lk"])
        self.assertFalse(c.submit_and_wait({"type":"get","key":"lk"})["found"])
        self.assertTrue(c.submit_and_wait({"type":"lease_grant","lease_id":"L2","ttl_ms":300})["ok"])
        c.submit_and_wait({"type":"put","key":"lk2","value":1,"lease_id":"L2"})
        c.step(700)
        self.assertFalse(c.submit_and_wait({"type":"get","key":"lk2"})["found"])

    def test_clock_skew_no_divergence(self):
        offsets = {"n1": -1400, "n2": 1400, "n3": 0}
        # SimCluster offsets are added; use large spread
        c = SimCluster(RaftKVNode, ["n1","n2","n3"], seed=7, clock_offsets_ms={"n1":0,"n2":1400,"n3":700})
        c.step(900)
        self.assertIsNotNone(c.find_leader())
        c.submit_and_wait({"type":"lease_grant","lease_id":"LS","ttl_ms":600})
        c.submit_and_wait({"type":"put","key":"sk","value":1,"lease_id":"LS"})
        c.submit_and_wait({"type":"put","key":"plain","value":9})
        c.step(1200)
        # all nodes should agree plain exists; lease key may expire on leader only via log
        vals = {}
        for nid, node in c.nodes.items():
            if node: vals[nid] = (node.kv.get("plain"), node.kv.get("sk"))
        self.assertEqual(vals["n1"][0]["value"], 9)
        # kv states for plain must be identical across nodes (state machine determinism)
        self.assertEqual({v[0]["value"] for v in vals.values()}, {9})

class TestJointConsensus(unittest.TestCase):
    def test_full_replacement(self):
        c = make(seed=3)
        c.submit_and_wait({"type":"put","key":"x","value":42})
        for nid in ["n4","n5","n6"]: c.add_node_process(nid)
        r = c.submit_and_wait({"type":"config_set","members":["n4","n5","n6"]}, timeout_ms=8000)
        self.assertEqual(r, {"ok":True, "members":["n4","n5","n6"]})
        c.run_until(lambda: c.find_leader(allowed={"n4","n5","n6"}) is not None, max_ms=8000)
        self.assertIsNotNone(c.find_leader(allowed={"n4","n5","n6"}))
        self.assertTrue(c.submit_and_wait({"type":"get","key":"x"}, target="n4", timeout_ms=5000)["found"])

    def test_config_add_remove_and_empty_reject(self):
        c = make()
        c.add_node_process("n4")
        self.assertEqual(c.submit_and_wait({"type":"config_add","node_id":"n4"}, timeout_ms=5000)["members"], ["n1","n2","n3","n4"])
        self.assertEqual(c.submit_and_wait({"type":"config_remove","node_id":"n4"}, timeout_ms=5000)["members"], ["n1","n2","n3"])
        r = c.submit_and_wait({"type":"config_set","members":[]})
        self.assertEqual(r["error"], "cannot_remove_last")

    def test_uncommitted_joint_rollback(self):
        c = make(seed=5)
        leader = c.find_leader()
        # partition leader alone after attempting config_set via submit with timeout handling
        c.set_partition([[leader], [n for n in c.nodes if n != leader]])
        r = c.submit_and_wait({"type":"config_set","members":["n1","n2","n3","n4"]}, timeout_ms=1500, follow_redirects=False)
        # may be config_in_progress / timeout; heal and ensure cluster still functional
        c.set_partition(None); c.step(2000)
        self.assertIsNotNone(c.find_leader())
        self.assertTrue(c.submit_and_wait({"type":"put","key":"after","value":1})["ok"])

class TestChaos(unittest.TestCase):
    def test_chaos_seeds(self):
        for seed in range(10):
            c = SimCluster(RaftKVNode, ["n1","n2","n3"], seed=seed, drop_rate=0.05, dup_rate=0.05)
            c.step(900)
            if not c.find_leader(): continue
            for i in range(5):
                r = c.submit_and_wait({"type":"put","key":f"c{i}","value":i}, timeout_ms=5000)
                self.assertTrue(r["ok"], f"seed {seed} put {i}: {r}")
            self.assertEqual(c.safety_violations, [], f"seed {seed}")

if __name__ == "__main__":
    unittest.main()
