import unittest
from sim import SimCluster
from raft_kv import RaftKVNode

def make(seed=1, ids=("n1","n2","n3"), **kw):
    c = SimCluster(RaftKVNode, list(ids), seed=seed, **kw)
    c.step(800)
    assert c.find_leader() is not None, "no leader"
    return c

def wait(c, op, timeout=6000):
    r = c.submit_and_wait(op, timeout_ms=timeout)
    assert r is not None, f"no response for {op}"
    return r

class TestBasic(unittest.TestCase):
    def test_put_get_cas_delete(self):
        c = make()
        self.assertEqual(wait(c, {"type":"put","key":"a","value":1})["ok"], True)
        self.assertEqual(wait(c, {"type":"get","key":"a"})["value"], 1)
        r = wait(c, {"type":"cas","key":"a","expected":1,"new":2})
        self.assertTrue(r["swapped"])
        r = wait(c, {"type":"cas","key":"a","expected":1,"new":3})
        self.assertFalse(r["swapped"])
        self.assertEqual(wait(c, {"type":"get","key":"a"})["value"], 2)
        r = wait(c, {"type":"delete","key":"a"})
        self.assertTrue(r["existed"])
        r = wait(c, {"type":"get","key":"a"})
        self.assertFalse(r["found"]); self.assertIsNone(r["value"])
        self.assertEqual(c.safety_violations, [])

    def test_txn_bank_transfer(self):
        c = make()
        wait(c, {"type":"put","key":"alice","value":100})
        wait(c, {"type":"put","key":"bob","value":0})
        r = wait(c, {"type":"txn",
            "compare":[{"key":"alice","target":"value","op":">=","value":30}],
            "success":[{"type":"put","key":"alice","value":70},{"type":"put","key":"bob","value":30}],
            "failure":[{"type":"put","key":"alice","value":999}]})
        self.assertTrue(r["succeeded"]); self.assertEqual(len(r["responses"]), 2)
        self.assertEqual(wait(c, {"type":"get","key":"alice"})["value"], 70)
        self.assertEqual(wait(c, {"type":"get","key":"bob"})["value"], 30)
        # failing branch
        r = wait(c, {"type":"txn",
            "compare":[{"key":"alice","target":"value","op":">=","value":1000}],
            "success":[{"type":"put","key":"alice","value":0}],
            "failure":[{"type":"put","key":"alice","value":71}]})
        self.assertFalse(r["succeeded"])
        self.assertEqual(wait(c, {"type":"get","key":"alice"})["value"], 71)

    def test_txn_lease_abort(self):
        c = make()
        r = wait(c, {"type":"txn","compare":[],
            "success":[{"type":"put","key":"x","value":1,"lease_id":"nope"}],
            "failure":[]})
        self.assertEqual(r.get("error"), "lease_not_found")
        self.assertFalse(wait(c, {"type":"get","key":"x"})["found"])

    def test_not_leader_and_crash_failover_read(self):
        c = make()
        wait(c, {"type":"put","key":"k","value":"v1"})
        ld = c.find_leader()
        c.crash_node(ld); c.step(1500)
        self.assertIsNotNone(c.find_leader())
        self.assertEqual(wait(c, {"type":"get","key":"k"})["value"], "v1")
        c.restart_node(ld); c.step(500)
        self.assertEqual(c.safety_violations, [])

class TestPreVoteTransfer(unittest.TestCase):
    def test_prevote_isolation_no_term_bump(self):
        c = make(seed=7)
        ld = c.find_leader()
        others = [n for n in ("n1","n2","n3") if n != ld]
        c.set_partition([[ld], others])
        term_before = c.nodes[ld].debug_state()["current_term"]
        c.step(1500)
        # isolated leader keeps serving heartbeats to nobody; followers cannot elect
        # (prevote requires quorum) - no new leader should appear in the partition
        self.assertEqual(c.nodes[ld].debug_state()["current_term"], term_before)
        c.set_partition(None); c.step(1000)
        self.assertIsNotNone(c.find_leader())
        self.assertEqual(c.safety_violations, [])

    def test_transfer_leader(self):
        c = make(seed=5)
        ld = c.find_leader()
        tgt = [n for n in ("n1","n2","n3") if n != ld][0]
        r = c.submit_and_wait({"type":"transfer_leader","target":tgt}, target=ld, timeout_ms=4000)
        self.assertEqual(r, {"ok": True, "new_leader": tgt})
        c.step(1000)
        self.assertEqual(c.find_leader(), tgt)
        # invalid target
        r = c.submit_and_wait({"type":"transfer_leader","target":tgt}, target=tgt, timeout_ms=2000)
        self.assertEqual(r.get("error"), "invalid_target")

class TestLeases(unittest.TestCase):
    def test_grant_keepalive_revoke_expire(self):
        c = make(seed=9)
        self.assertEqual(wait(c, {"type":"lease_grant","lease_id":"L","ttl_ms":400})["ok"], True)
        r = wait(c, {"type":"lease_grant","lease_id":"L","ttl_ms":400})
        self.assertEqual(r.get("error"), "lease_exists")
        wait(c, {"type":"put","key":"lk","value":1,"lease_id":"L"})
        # keepalive extends
        wait(c, {"type":"lease_keepalive","lease_id":"L"})
        c.step(300)
        self.assertTrue(wait(c, {"type":"get","key":"lk"})["found"])
        # revoke deletes attached keys
        r = wait(c, {"type":"lease_revoke","lease_id":"L"})
        self.assertEqual(r["deleted_keys"], ["lk"])
        self.assertFalse(wait(c, {"type":"get","key":"lk"})["found"])
        # auto expiry
        wait(c, {"type":"lease_grant","lease_id":"L2","ttl_ms":300})
        wait(c, {"type":"put","key":"lk2","value":2,"lease_id":"L2"})
        c.step(1200)
        self.assertFalse(wait(c, {"type":"get","key":"lk2"})["found"])
        r = wait(c, {"type":"lease_keepalive","lease_id":"L2"})
        self.assertEqual(r.get("error"), "lease_not_found")

    def test_put_unknown_lease(self):
        c = make(seed=11)
        r = wait(c, {"type":"put","key":"z","value":1,"lease_id":"ghost"})
        self.assertEqual(r.get("error"), "lease_not_found")

class TestMembership(unittest.TestCase):
    def test_config_add_remove(self):
        c = make(seed=13)
        c.add_node_process("n4")
        r = wait(c, {"type":"config_add","node_id":"n4"})
        self.assertEqual(r["members"], ["n1","n2","n3","n4"])
        c.step(500)
        r = wait(c, {"type":"config_remove","node_id":"n4"})
        self.assertEqual(r["members"], ["n1","n2","n3"])
        self.assertEqual(c.safety_violations, [])

    def test_config_set_full_replacement(self):
        c = make(seed=17)
        wait(c, {"type":"put","key":"seed","value":1})
        for n in ("n4","n5","n6"):
            c.add_node_process(n)
        r = wait(c, {"type":"config_set","members":["n4","n5","n6"]}, timeout=15000)
        self.assertEqual(r, {"ok": True, "members": ["n4","n5","n6"]})
        c.step(2000)
        ld = c.find_leader()
        self.assertIn(ld, ("n4","n5","n6"))
        self.assertEqual(wait(c, {"type":"put","key":"new","value":42})["ok"], True)
        self.assertEqual(wait(c, {"type":"get","key":"new"})["value"], 42)
        self.assertEqual(c.safety_violations, [])

    def test_config_set_empty_rejected(self):
        c = make(seed=19)
        r = wait(c, {"type":"config_set","members":[]})
        self.assertEqual(r.get("error"), "cannot_remove_last")

    def test_uncommitted_config_set_rollback(self):
        c = make(seed=23)
        ld = c.find_leader()
        others = [n for n in ("n1","n2","n3") if n != ld]
        c.set_partition([[ld], others])
        # submit directly to isolated leader; joint entry cannot commit
        rid = c.submit(ld, {"type":"config_set","members":["n1","n2","n3","n9"]})
        c.step(600)
        c.set_partition(None)
        c.step(2000)
        # a leader exists again and membership rolled back to original set
        self.assertIsNotNone(c.find_leader())
        st = c.nodes[c.find_leader()].debug_state()
        self.assertEqual(st["members"], ["n1","n2","n3"])
        self.assertFalse(st["in_joint"])

class TestCompactionPersistence(unittest.TestCase):
    def test_snapshot_and_restart(self):
        c = SimCluster(RaftKVNode, ["n1","n2","n3"], seed=29, snapshot_threshold=10)
        c.step(800)
        for i in range(30):
            wait(c, {"type":"put","key":f"k{i}","value":i})
        c.step(300)
        states = [c.nodes[n].debug_state() for n in c.nodes]
        self.assertTrue(any(s["snapshot_index"] > 0 for s in states), states)
        # crash a follower, restart, it must catch up (snapshot or log)
        victim = [n for n in ("n1","n2","n3") if n != c.find_leader()][0]
        c.crash_node(victim); c.step(200); c.restart_node(victim); c.step(1000)
        self.assertEqual(wait(c, {"type":"get","key":"k29"})["value"], 29)
        self.assertEqual(c.safety_violations, [])

class TestClockSkew(unittest.TestCase):
    def test_clock_skew_no_divergence(self):
        offsets = {"n1": 1400, "n2": -0, "n3": 700}
        c = SimCluster(RaftKVNode, ["n1","n2","n3"], seed=31, clock_offsets_ms=offsets)
        c.step(1000)
        self.assertIsNotNone(c.find_leader())
        wait(c, {"type":"lease_grant","lease_id":"S","ttl_ms":600})
        wait(c, {"type":"put","key":"sk","value":1,"lease_id":"S"})
        wait(c, {"type":"put","key":"plain","value":7})
        c.step(1500)
        # all live nodes must agree on the lease-attached key being gone
        for n, node in c.nodes.items():
            if node is not None:
                self.assertNotIn("sk", node.kv, f"{n} diverged")
                self.assertEqual(node.kv.get("plain", {}).get("value"), 7)
        self.assertEqual(wait(c, {"type":"get","key":"plain"})["value"], 7)
        self.assertEqual(c.safety_violations, [])

    def test_chaos_50_seeds(self):
        for seed in range(50):
            c = SimCluster(RaftKVNode, ["n1","n2","n3"], seed=seed,
                           drop_rate=0.05, dup_rate=0.05)
            c.step(600)
            if c.find_leader() is None:
                c.step(600)
            self.assertIsNotNone(c.find_leader(), f"seed {seed}")
            wait(c, {"type":"put","key":"chaos","value":seed})
            r = wait(c, {"type":"get","key":"chaos"})
            self.assertEqual(r.get("value"), seed, f"seed {seed}")
            self.assertEqual(c.safety_violations, [], f"seed {seed}")

if __name__ == "__main__":
    unittest.main()
