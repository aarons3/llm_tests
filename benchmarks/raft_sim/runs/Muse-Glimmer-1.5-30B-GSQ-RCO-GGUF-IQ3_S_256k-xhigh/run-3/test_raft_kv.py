import random
import unittest

from sim import SimCluster
from raft_kv import RaftKVNode


def wait_leader(cluster, timeout_ms=5000):
    ok = cluster.run_until(lambda: cluster.find_leader() is not None, max_ms=timeout_ms)
    if not ok:
        raise AssertionError("no leader elected")
    return cluster.find_leader()


def make_cluster(seed=42, members=("n1", "n2", "n3"), **kwargs):
    c = SimCluster(RaftKVNode, list(members), seed=seed, **kwargs)
    c.step(800)
    wait_leader(c)
    return c


class TestCore(unittest.TestCase):
    def test_basic_put_get_cas_delete(self):
        c = make_cluster(seed=42)
        self.assertEqual(c.submit_and_wait({"type": "put", "key": "a", "value": 1})["value"], 1)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 1)
        r = c.submit_and_wait({"type": "cas", "key": "a", "expected": 2, "new": 5})
        self.assertFalse(r["swapped"])
        r = c.submit_and_wait({"type": "cas", "key": "a", "expected": 1, "new": 5})
        self.assertTrue(r["swapped"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 5)
        self.assertTrue(c.submit_and_wait({"type": "delete", "key": "a"})["existed"])
        g = c.submit_and_wait({"type": "get", "key": "a"})
        self.assertFalse(g["found"])
        self.assertIsNone(g["value"])
        self.assertEqual(c.safety_violations, [])

    def test_strict_cas_bool_vs_int(self):
        c = make_cluster(seed=43)
        c.submit_and_wait({"type": "put", "key": "x", "value": True})
        self.assertFalse(c.submit_and_wait({"type": "cas", "key": "x", "expected": 1, "new": 2})["swapped"])
        self.assertTrue(c.submit_and_wait({"type": "cas", "key": "x", "expected": True, "new": 2})["swapped"])

    def test_not_leader(self):
        c = make_cluster(seed=44)
        leader = c.find_leader()
        follower = [n for n in c.nodes if n != leader][0]
        imm, _ = c.nodes[follower].client_request(c.local_now_ms(follower), "req-x", {"type": "put", "key": "a", "value": 1})
        self.assertFalse(imm["ok"])
        self.assertEqual(imm["error"], "not_leader")

    def test_idempotency_dedup(self):
        c = make_cluster(seed=45)
        r1 = c.submit_and_wait({"type": "put", "key": "a", "value": 1}, req_id="dup-1")
        self.assertTrue(r1["ok"])
        rev_before = c.submit_and_wait({"type": "get", "key": "a"})["revision"]
        r2 = c.submit_and_wait({"type": "put", "key": "a", "value": 999}, req_id="dup-1")
        # dedup returns original response, not the new value
        self.assertEqual(r2["value"], 1)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 1)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["revision"], rev_before)

    def test_linearizable_sequential_model(self):
        for seed in (1, 2, 3):
            c = make_cluster(seed=seed, drop_rate=0.02, dup_rate=0.02)
            model = {}
            rng = random.Random(seed)
            for i in range(12):
                k = f"k{rng.randint(0, 2)}"
                v = rng.randint(0, 100)
                self.assertTrue(c.submit_and_wait({"type": "put", "key": k, "value": v}, timeout_ms=4000)["ok"])
                model[k] = v
                g = c.submit_and_wait({"type": "get", "key": k}, timeout_ms=4000)
                self.assertTrue(g["ok"])
                self.assertEqual(g["value"], v)
            self.assertEqual(c.safety_violations, [])


    def test_single_and_two_node(self):
        for members in (("n1",), ("n1", "n2")):
            c = SimCluster(RaftKVNode, list(members), seed=99)
            c.step(600)
            self.assertIsNotNone(c.find_leader())
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "a", "value": 1})["ok"])
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 1)
            self.assertEqual(c.safety_violations, [])


class TestTxn(unittest.TestCase):
    def test_bank_transfer_success_and_failure(self):
        c = make_cluster(seed=52)
        c.submit_and_wait({"type": "put", "key": "acct1", "value": 100})
        c.submit_and_wait({"type": "put", "key": "acct2", "value": 0})
        txn = {
            "type": "txn",
            "compare": [{"key": "acct1", "target": "value", "op": ">=", "value": 50}],
            "success": [{"type": "put", "key": "acct1", "value": 50}, {"type": "put", "key": "acct2", "value": 50}],
            "failure": [{"type": "put", "key": "acct1", "value": 999}],
        }
        r = c.submit_and_wait(txn)
        self.assertTrue(r["succeeded"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "acct1"})["value"], 50)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "acct2"})["value"], 50)
        txn2 = {
            "type": "txn",
            "compare": [{"key": "acct1", "target": "value", "op": ">=", "value": 999}],
            "success": [{"type": "put", "key": "acct1", "value": 0}],
            "failure": [{"type": "get", "key": "acct1"}],
        }
        r = c.submit_and_wait(txn2)
        self.assertFalse(r["succeeded"])
        self.assertEqual(r["responses"][0]["value"], 50)

    def test_txn_missing_key_predicates(self):
        c = make_cluster(seed=53)
        txn = {
            "type": "txn",
            "compare": [
                {"key": "missing", "target": "exists", "op": "=", "value": False},
                {"key": "missing", "target": "version", "op": "=", "value": 0},
                {"key": "missing", "target": "value", "op": "=", "value": None},
            ],
            "success": [{"type": "put", "key": "missing", "value": 7}],
            "failure": [{"type": "put", "key": "missing", "value": 8}],
        }
        self.assertTrue(c.submit_and_wait(txn)["succeeded"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "missing"})["value"], 7)

    def test_txn_lease_abort_atomic(self):
        c = make_cluster(seed=54)
        c.submit_and_wait({"type": "put", "key": "a", "value": 1})
        txn = {
            "type": "txn", "compare": [],
            "success": [
                {"type": "put", "key": "a", "value": 2},
                {"type": "put", "key": "b", "value": 3, "lease_id": "no-such-lease"},
            ],
            "failure": [],
        }
        r = c.submit_and_wait(txn)
        self.assertFalse(r["ok"])
        self.assertEqual(r["error"], "lease_not_found")
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 1)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "b"})["found"])


class TestLeases(unittest.TestCase):
    def test_grant_put_keepalive_revoke(self):
        c = make_cluster(seed=61)
        self.assertTrue(c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 5000})["ok"])
        r = c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 5000})
        self.assertEqual(r.get("error"), "lease_exists")
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "k1", "value": "v", "lease_id": "L1"})["ok"])
        r = c.submit_and_wait({"type": "put", "key": "k2", "value": "v", "lease_id": "bad"})
        self.assertEqual(r.get("error"), "lease_not_found")
        self.assertTrue(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L1"})["ok"])
        r = c.submit_and_wait({"type": "lease_revoke", "lease_id": "L1"})
        self.assertTrue(r["revoked"])
        self.assertEqual(r["deleted_keys"], ["k1"])
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "k1"})["found"])

    def test_auto_expiry(self):
        c = make_cluster(seed=62)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 400})
        c.submit_and_wait({"type": "put", "key": "k1", "value": "v", "lease_id": "L1"})
        c.step(700)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "k1"})["found"])
        r = c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L1"})
        self.assertEqual(r.get("error"), "lease_not_found")

    def test_lease_across_failover(self):
        c = make_cluster(seed=63)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 3000})
        c.submit_and_wait({"type": "put", "key": "k", "value": "v", "lease_id": "L"})
        leader = c.find_leader()
        c.crash_node(leader)
        c.step(1000)
        self.assertIsNotNone(c.find_leader())
        self.assertTrue(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L"})["ok"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "k"})["value"], "v")

    def test_lease_survives_snapshot(self):
        c = make_cluster(seed=64, snapshot_threshold=5)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L2", "ttl_ms": 10000})
        c.submit_and_wait({"type": "put", "key": "lk", "value": "lv", "lease_id": "L2"})
        for i in range(15):
            c.submit_and_wait({"type": "put", "key": f"f{i}", "value": i})
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "lk"})["value"], "lv")
        r = c.submit_and_wait({"type": "lease_revoke", "lease_id": "L2"})
        self.assertEqual(r["deleted_keys"], ["lk"])


class TestMembership(unittest.TestCase):
    def test_config_add_remove(self):
        c = make_cluster(seed=71)
        c.add_node_process("n4", initial_members=["n1", "n2", "n3", "n4"])
        c.step(100)
        r = c.submit_and_wait({"type": "config_add", "node_id": "n4"}, timeout_ms=5000)
        self.assertEqual(r["members"], ["n1", "n2", "n3", "n4"])
        c.step(500)
        self.assertEqual(c.nodes["n4"].debug_state()["members"], ["n1", "n2", "n3", "n4"])
        r = c.submit_and_wait({"type": "config_remove", "node_id": "n4"}, timeout_ms=5000)
        self.assertEqual(r["members"], ["n1", "n2", "n3"])

    def test_config_set_full_replacement(self):
        c = make_cluster(seed=72)
        c.submit_and_wait({"type": "put", "key": "x", "value": 42})
        for nid in ("n4", "n5", "n6"):
            c.add_node_process(nid, initial_members=["n1", "n2", "n3", "n4", "n5", "n6"])
        c.step(200)
        r = c.submit_and_wait({"type": "config_set", "members": ["n4", "n5", "n6"]}, timeout_ms=10000)
        self.assertEqual(r["members"], ["n4", "n5", "n6"])
        c.step(1000)
        self.assertIn(c.find_leader(), ("n4", "n5", "n6"))
        g = c.submit_and_wait({"type": "get", "key": "x"}, allowed_nodes={"n4", "n5", "n6"})
        self.assertEqual(g["value"], 42)
        self.assertEqual(c.safety_violations, [])

    def test_config_set_empty_rejected(self):
        c = make_cluster(seed=73)
        r = c.submit_and_wait({"type": "config_set", "members": []}, timeout_ms=2000)
        self.assertEqual(r.get("error"), "cannot_remove_last")

    def test_config_remove_self(self):
        c = make_cluster(seed=74)
        leader = c.find_leader()
        r = c.submit_and_wait({"type": "config_remove", "node_id": leader}, timeout_ms=5000)
        self.assertEqual(r["members"], sorted([n for n in ("n1", "n2", "n3") if n != leader]))
        c.step(1000)
        self.assertIsNotNone(c.find_leader())

    def test_config_set_rollback_uncommitted(self):
        c = make_cluster(seed=75)
        for nid in ("n4", "n5", "n6"):
            c.add_node_process(nid, initial_members=["n1", "n2", "n3", "n4", "n5", "n6"])
        c.step(200)
        leader = c.find_leader()
        others = [n for n in c.nodes if n != leader]
        c.set_partition([[leader], others])
        rid = c.submit(leader, {"type": "config_set", "members": ["n4", "n5", "n6"]})
        c.step(300)
        # joint is in leader's log but uncommitted
        self.assertTrue(c.nodes[leader].debug_state()["in_joint"])
        self.assertIsNone(c.records[rid].response)
        c.set_partition(None)
        c.step(2000)
        # old cluster should roll back / a leader from old members emerges
        self.assertIsNotNone(c.find_leader())
        old_leader = c.find_leader(allowed={"n1", "n2", "n3"})
        self.assertIsNotNone(old_leader)
        self.assertEqual(c.safety_violations, [])


class TestTransferPreVoteCompaction(unittest.TestCase):
    def test_transfer_leader(self):
        c = make_cluster(seed=81)
        c.submit_and_wait({"type": "put", "key": "a", "value": 1})
        leader = c.find_leader()
        target = [n for n in ("n1", "n2", "n3") if n != leader][0]
        r = c.submit_and_wait({"type": "transfer_leader", "target": target}, timeout_ms=5000)
        self.assertEqual(r, {"ok": True, "new_leader": target})
        c.step(500)
        self.assertEqual(c.find_leader(), target)

    def test_transfer_timeout_partition(self):
        c = make_cluster(seed=82)
        leader = c.find_leader()
        target = [n for n in ("n1", "n2", "n3") if n != leader][0]
        others = [n for n in ("n1", "n2", "n3") if n != leader]
        c.set_partition([[leader], others])
        r = c.submit_and_wait(
            {"type": "transfer_leader", "target": target},
            target=leader, timeout_ms=4000, follow_redirects=False,
        )
        self.assertEqual(r.get("error"), "transfer_timeout")
        c.set_partition(None)
        c.step(1000)
        self.assertIsNotNone(c.find_leader())

    def test_prevote_isolation_no_term_inflation(self):
        c = make_cluster(seed=83)
        term_before = c.nodes["n3"].debug_state()["current_term"]
        c.set_partition([["n1", "n2"], ["n3"]])
        c.step(2000)
        self.assertEqual(c.nodes["n3"].debug_state()["current_term"], term_before)
        c.set_partition(None)
        c.step(1000)
        self.assertIsNotNone(c.find_leader())
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "z", "value": 9})["ok"])
        self.assertEqual(c.safety_violations, [])

    def test_compaction_and_restart(self):
        c = make_cluster(seed=84, snapshot_threshold=10)
        for i in range(25):
            c.submit_and_wait({"type": "put", "key": f"k{i}", "value": i})
        leader = c.find_leader()
        self.assertGreater(c.nodes[leader].debug_state()["snapshot_index"], 0)
        self.assertLess(c.nodes[leader].debug_state()["log_length"], 25)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "k24"})["value"], 24)
        c.crash_node(leader)
        c.step(1000)
        self.assertIsNotNone(c.find_leader())
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "k24"})["value"], 24)

    def test_crash_restart_persistence(self):
        c = make_cluster(seed=85)
        c.submit_and_wait({"type": "put", "key": "persist", "value": "yes"})
        follower = [n for n in c.nodes if n != c.find_leader()][0]
        c.crash_node(follower)
        c.restart_node(follower)
        c.step(500)
        # restarted node catches up and can serve via leader
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "persist"})["value"], "yes")

    def test_partition_no_stale_read(self):
        c = make_cluster(seed=86)
        c.submit_and_wait({"type": "put", "key": "a", "value": 1})
        leader = c.find_leader()
        others = [n for n in ("n1", "n2", "n3") if n != leader]
        c.set_partition([[leader], others])
        c.step(500)
        r = c.submit_and_wait(
            {"type": "get", "key": "a"}, target=leader, timeout_ms=1500, follow_redirects=False
        )
        self.assertIsNone(r)  # isolated leader must not serve a stale read
        self.assertIsNotNone(c.find_leader(allowed=set(others)))
        c.set_partition(None)
        c.step(1000)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 1)


class TestClockSkew(unittest.TestCase):
    def test_clock_skew_lease_deterministic(self):
        c = SimCluster(
            RaftKVNode, ["n1", "n2", "n3"], seed=91,
            clock_offsets_ms={"n1": 1400, "n2": 0, "n3": 700},
        )
        c.step(1000)
        wait_leader(c)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 600})
        c.submit_and_wait({"type": "put", "key": "k1", "value": "v", "lease_id": "L1"})
        c.step(900)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "k1"})["found"])
        # all nodes should have applied the same lease_expire entry (same commit)
        commits = {c.nodes[n].debug_state()["commit_index"] for n in ("n1", "n2", "n3")}
        self.assertEqual(len(commits), 1)
        self.assertEqual(c.safety_violations, [])


class TestChaos(unittest.TestCase):
    def test_50_seed_chaos(self):
        for seed in range(50):
            c = SimCluster(
                RaftKVNode, ["n1", "n2", "n3"], seed=seed,
                drop_rate=0.03, dup_rate=0.03,
            )
            c.step(800)
            self.assertIsNotNone(c.find_leader(), f"seed {seed}")
            for i in range(3):
                r = c.submit_and_wait(
                    {"type": "put", "key": f"s{seed}k{i}", "value": i},
                    timeout_ms=3000,
                )
                self.assertTrue(r and r.get("ok"), f"seed {seed} put {i}: {r}")
                g = c.submit_and_wait(
                    {"type": "get", "key": f"s{seed}k{i}"}, timeout_ms=3000
                )
                self.assertTrue(g and g.get("ok") and g.get("value") == i, f"seed {seed} get {i}: {g}")
            self.assertEqual(c.safety_violations, [], f"seed {seed}")


if __name__ == "__main__":
    unittest.main()
