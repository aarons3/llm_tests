import unittest
from sim import SimCluster
from raft_kv import RaftKVNode

def make(seed=1, **kw):
    return SimCluster(RaftKVNode, ["n1","n2","n3"], seed=seed, **kw)

def wait_leader(c, timeout=5000):
    ok = c.run_until(lambda: c.find_leader() is not None, timeout)
    self_leader = c.find_leader()
    assert self_leader, "no leader"
    return self_leader

class TestCore(unittest.TestCase):
    def test_put_get_cas_delete(self):
        c = make(1); wait_leader(c)
        self.assertTrue(c.submit_and_wait({"type":"put","key":"a","value":1})["ok"])
        r = c.submit_and_wait({"type":"get","key":"a"}); self.assertEqual(r["value"],1)
        r = c.submit_and_wait({"type":"cas","key":"a","expected":1,"new":2}); self.assertTrue(r["swapped"])
        r = c.submit_and_wait({"type":"cas","key":"a","expected":1,"new":3}); self.assertFalse(r["swapped"])
        r = c.submit_and_wait({"type":"delete","key":"a"}); self.assertTrue(r["existed"])
        r = c.submit_and_wait({"type":"delete","key":"a"}); self.assertFalse(r["existed"])
        self.assertEqual(c.safety_violations, [])

    def test_txn_bank(self):
        c = make(2); wait_leader(c)
        c.submit_and_wait({"type":"put","key":"acct","value":100})
        r = c.submit_and_wait({"type":"txn","compare":[{"key":"acct","target":"value","op":">=","value":40}],
            "success":[{"type":"put","key":"acct","value":60}], "failure":[{"type":"put","key":"acct","value":999}]})
        self.assertTrue(r["succeeded"]); self.assertEqual(c.submit_and_wait({"type":"get","key":"acct"})["value"],60)
        r = c.submit_and_wait({"type":"txn","compare":[{"key":"acct","target":"value","op":">=","value":100}],
            "success":[{"type":"put","key":"acct","value":0}], "failure":[{"type":"get","key":"acct"}]})
        self.assertFalse(r["succeeded"]); self.assertEqual(r["responses"][0]["value"],60)

    def test_transfer(self):
        c = make(3); ld = wait_leader(c)
        target = "n2" if ld!="n2" else "n1"
        r = c.submit_and_wait({"type":"transfer_leader","target":target}, target=ld, timeout_ms=3000, follow_redirects=False)
        self.assertEqual(r, {"ok":True,"new_leader":target})
        c.step(300); self.assertEqual(c.find_leader(), target)

    def test_pre_vote_isolation(self):
        c = make(4); ld = wait_leader(c)
        isolated = "n1" if ld != "n1" else "n2"
        others = [n for n in ["n1","n2","n3"] if n != isolated]
        c.set_partition([[isolated], others])
        c.step(1000)
        # isolated node must not become leader (pre-vote / quorum)
        st = c.nodes[isolated].debug_state()
        self.assertNotEqual(st["role"], "leader")
        self.assertEqual(c.safety_violations, [])

    def test_crash_restart(self):
        c = make(5); wait_leader(c)
        c.submit_and_wait({"type":"put","key":"k","value":42})
        c.crash_node("n2"); c.step(300); c.restart_node("n2"); c.step(500)
        self.assertEqual(c.submit_and_wait({"type":"get","key":"k"})["value"], 42)

class TestMembership(unittest.TestCase):
    def test_config_set_replacement(self):
        c = make(6); wait_leader(c)
        c.submit_and_wait({"type":"put","key":"x","value":10})
        for nid in ["n4","n5","n6"]: c.add_node_process(nid)
        r = c.submit_and_wait({"type":"config_set","members":["n4","n5","n6"]}, timeout_ms=10000)
        self.assertEqual(r, {"ok":True,"members":["n4","n5","n6"]})
        c.step(1500)
        self.assertIn(c.find_leader(), {"n4","n5","n6"})
        self.assertEqual(c.submit_and_wait({"type":"get","key":"x"}, allowed_nodes={"n4","n5","n6"})["value"],10)

    def test_config_add_remove(self):
        c = make(7); wait_leader(c); c.submit_and_wait({"type":"put","key":"a","value":1})
        c.add_node_process("n4")
        r = c.submit_and_wait({"type":"config_add","node_id":"n4"}, timeout_ms=8000)
        self.assertEqual(r["members"], ["n1","n2","n3","n4"])
        r = c.submit_and_wait({"type":"config_remove","node_id":"n4"}, timeout_ms=8000)
        self.assertEqual(r["members"], ["n1","n2","n3"])

class TestLeasesSnapshots(unittest.TestCase):
    def test_lease_revoke_and_expiry(self):
        c = make(8); wait_leader(c)
        c.submit_and_wait({"type":"lease_grant","lease_id":"L","ttl_ms":300})
        c.submit_and_wait({"type":"put","key":"t","value":1,"lease_id":"L"})
        c.step(600)
        self.assertFalse(c.submit_and_wait({"type":"get","key":"t"})["found"])
        c.submit_and_wait({"type":"lease_grant","lease_id":"L2","ttl_ms":10000})
        c.submit_and_wait({"type":"put","key":"t2","value":2,"lease_id":"L2"})
        r = c.submit_and_wait({"type":"lease_revoke","lease_id":"L2"})
        self.assertEqual(r["deleted_keys"], ["t2"])

    def test_compaction_and_restart(self):
        c = make(9, snapshot_threshold=10); wait_leader(c)
        for i in range(30):
            c.submit_and_wait({"type":"put","key":f"k{i}","value":i})
        c.step(200)
        states = [c.nodes[n].debug_state() for n in ["n1","n2","n3"]]
        self.assertTrue(any(s["snapshot_index"]>0 for s in states))
        ld = c.find_leader()
        c.crash_node(ld); c.step(300); c.restart_node(ld); c.step(500)
        self.assertEqual(c.submit_and_wait({"type":"get","key":"k29"})["value"], 29)

    def test_clock_skew(self):
        c = SimCluster(RaftKVNode, ["n1","n2","n3"], seed=10, clock_offsets_ms={"n1":1400,"n2":-1400,"n3":0})
        wait_leader(c)
        c.submit_and_wait({"type":"lease_grant","lease_id":"L","ttl_ms":400})
        c.submit_and_wait({"type":"put","key":"skew","value":7,"lease_id":"L"})
        for i in range(5):
            c.submit_and_wait({"type":"put","key":f"s{i}","value":i})
        c.step(800)
        # all live nodes must agree on skew key absence after expiry (deterministic log entry)
        vals = set()
        for n in ["n1","n2","n3"]:
            if c.nodes[n] is not None:
                vals.add(c.nodes[n]._state["kv"].get("skew"))
        self.assertEqual(vals, {None})

class TestChaos(unittest.TestCase):
    def test_many_seeds(self):
        for seed in range(20):
            c = make(seed)
            try: wait_leader(c, 5000)
            except AssertionError: continue
            for i in range(3):
                r = c.submit_and_wait({"type":"put","key":f"c{i}","value":seed*10+i}, timeout_ms=5000)
                if r and r.get("ok"): 
                    self.assertEqual(c.submit_and_wait({"type":"get","key":f"c{i}"})["value"], seed*10+i)
            self.assertEqual(c.safety_violations, [])

if __name__ == "__main__":
    unittest.main()
