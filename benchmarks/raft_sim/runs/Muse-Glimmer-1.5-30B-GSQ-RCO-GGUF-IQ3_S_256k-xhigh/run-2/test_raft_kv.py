import random
import unittest

from sim import SimCluster
from raft_kv import RaftKVNode


def make(seed=42, threshold=50, offsets=None, nodes=("n1", "n2", "n3")):
    c = SimCluster(RaftKVNode, list(nodes), seed=seed, snapshot_threshold=threshold,
                   clock_offsets_ms=offsets)
    c.step(1000)
    return c


def sync(c, ms=800):
    c.step(ms)


class TestCore(unittest.TestCase):
    def test_election_and_basic(self):
        c = make(42)
        self.assertIsNotNone(c.find_leader())
        self.assertEqual(c.safety_violations, [])
        self.assertEqual(c.submit_and_wait({"type": "put", "key": "x", "value": 42}), {"ok": True, "value": 42, "revision": 1, "mod_revision": 1, "version": 1})
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "x"})["value"], 42)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "missing"})["found"], False)
        self.assertEqual(c.submit_and_wait({"type": "delete", "key": "x"}), {"ok": True, "existed": True})
        self.assertEqual(c.submit_and_wait({"type": "delete", "key": "x"}), {"ok": True, "existed": False})

    def test_cas_strict(self):
        c = make(43)
        self.assertEqual(c.submit_and_wait({"type": "cas", "key": "m", "expected": None, "new": 1})["swapped"], True)
        c.submit_and_wait({"type": "put", "key": "b", "value": True})
        r = c.submit_and_wait({"type": "cas", "key": "b", "expected": 1, "new": 2})
        self.assertFalse(r["swapped"])  # bool != int strictly
        self.assertTrue(c.submit_and_wait({"type": "cas", "key": "b", "expected": True, "new": 2})["swapped"])

    def test_dedup_idempotent(self):
        c = make(44)
        r1 = c.submit_and_wait({"type": "put", "key": "dup", "value": 7}, req_id="dup-1")
        r2 = c.submit_and_wait({"type": "put", "key": "dup", "value": 8}, req_id="dup-1")
        self.assertEqual(r1, r2)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "dup"})["value"], 7)

    def test_not_leader(self):
        c = make(45)
        lead = c.find_leader()
        follower = [n for n in ("n1", "n2", "n3") if n != lead][0]
        resp, out = c.nodes[follower].client_request(c.local_now_ms(follower), "x1", {"type": "put", "key": "k", "value": 1})
        self.assertEqual(resp["error"], "not_leader")
        self.assertEqual(out, [])


class TestTxn(unittest.TestCase):
    def test_bank_transfer(self):
        c = make(46)
        c.submit_and_wait({"type": "put", "key": "a", "value": 100})
        c.submit_and_wait({"type": "put", "key": "b", "value": 50})
        r = c.submit_and_wait({"type": "txn",
                               "compare": [{"key": "a", "target": "value", "op": ">=", "value": 30}],
                               "success": [{"type": "put", "key": "a", "value": 70},
                                           {"type": "put", "key": "b", "value": 80}],
                               "failure": [{"type": "get", "key": "a"}]})
        self.assertTrue(r["succeeded"])
        self.assertEqual(len(r["responses"]), 2)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 70)
        # insufficient funds -> failure branch
        r2 = c.submit_and_wait({"type": "txn",
                                "compare": [{"key": "a", "target": "value", "op": ">=", "value": 999}],
                                "success": [{"type": "put", "key": "a", "value": 0}],
                                "failure": [{"type": "get", "key": "a"}]})
        self.assertFalse(r2["succeeded"])
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 70)

    def test_txn_compare_types_and_lease_abort(self):
        c = make(47)
        # missing key: exists False, version 0, mod_revision 0, value None
        r = c.submit_and_wait({"type": "txn",
                               "compare": [{"key": "nope", "target": "exists", "op": "=", "value": False},
                                           {"key": "nope", "target": "version", "op": "=", "value": 0}],
                               "success": [{"type": "put", "key": "created", "value": 1}],
                               "failure": []})
        self.assertTrue(r["succeeded"])
        # ordering against None/bool is False
        r = c.submit_and_wait({"type": "txn",
                               "compare": [{"key": "missing2", "target": "value", "op": "<", "value": 5}],
                               "success": [{"type": "put", "key": "should_not", "value": 1}],
                               "failure": []})
        self.assertFalse(r["succeeded"])
        # bad lease aborts atomically
        r = c.submit_and_wait({"type": "txn", "compare": [],
                               "success": [{"type": "put", "key": "q", "value": 1, "lease_id": "nope"}],
                               "failure": []})
        self.assertEqual(r, {"ok": False, "error": "lease_not_found"})
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "q"})["found"])


class TestReadIndexPartition(unittest.TestCase):
    def test_isolated_leader_read_fails_and_majority_wins(self):
        c = make(48)
        lead = c.find_leader()
        c.submit_and_wait({"type": "put", "key": "x", "value": 1})
        others = [n for n in ("n1", "n2", "n3") if n != lead]
        c.set_partition([[lead], others])
        r = c.submit_and_wait({"type": "get", "key": "x"}, target=lead, timeout_ms=1500, follow_redirects=False)
        self.assertFalse(r["ok"])  # must not serve stale read without quorum
        self.assertEqual(c.submit_and_wait({"type": "put", "key": "x", "value": 2},
                                           allowed_nodes=set(others), timeout_ms=5000)["value"], 2)
        c.set_partition(None)
        sync(c, 1000)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "x"})["value"], 2)
        self.assertEqual(c.safety_violations, [])

    def test_prevote_isolation_no_term_bump(self):
        c = make(49)
        lead = c.find_leader()
        term_before = c.nodes[lead].debug_state()["current_term"]
        others = [n for n in ("n1", "n2", "n3") if n != lead]
        c.set_partition([[lead], others])
        c.step(1200)
        # Isolated old leader must not have incremented its term via PreVote
        self.assertEqual(c.nodes[lead].debug_state()["current_term"], term_before)
        self.assertIsNotNone(c.find_leader(allowed=set(others)))
        c.set_partition(None)
        sync(c, 1000)
        self.assertEqual(c.safety_violations, [])


class TestTransfer(unittest.TestCase):
    def test_transfer_success(self):
        for seed in (50, 51, 52):
            c = make(seed)
            lead = c.find_leader()
            target = [n for n in ("n1", "n2", "n3") if n != lead][0]
            r = c.submit_and_wait({"type": "transfer_leader", "target": target}, timeout_ms=4000)
            self.assertEqual(r, {"ok": True, "new_leader": target})
            sync(c, 300)
            self.assertEqual(c.find_leader(), target)

    def test_transfer_timeout_unreachable(self):
        c = make(53)
        lead = c.find_leader()
        target = [n for n in ("n1", "n2", "n3") if n != lead][0]
        c.block_link(lead, target)
        c.block_link(target, lead)
        r = c.submit_and_wait({"type": "transfer_leader", "target": target}, timeout_ms=3000)
        self.assertEqual(r, {"ok": False, "error": "transfer_timeout"})
        c.clear_network_faults()
        sync(c, 300)

    def test_transfer_invalid(self):
        c = make(54)
        lead = c.find_leader()
        r = c.submit_and_wait({"type": "transfer_leader", "target": lead}, timeout_ms=2000)
        self.assertEqual(r, {"ok": False, "error": "invalid_target"})


class TestPersistenceSnapshot(unittest.TestCase):
    def test_snapshot_and_restart(self):
        c = make(55, threshold=5)
        for i in range(12):
            self.assertTrue(c.submit_and_wait({"type": "put", "key": f"k{i}", "value": i})["ok"])
        sync(c, 400)
        leader = c.find_leader()
        st = c.nodes[leader].debug_state()
        self.assertGreater(st["snapshot_index"], 0)
        self.assertLess(st["log_length"], 12)
        # crash a follower, restart from disk
        follower = [n for n in ("n1", "n2", "n3") if n != leader][0]
        c.crash_node(follower)
        sync(c, 300)
        c.restart_node(follower)
        sync(c, 1000)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "k11"})["value"], 11)
        self.assertEqual(c.safety_violations, [])

    def test_crash_leader_restart(self):
        c = make(56)
        c.submit_and_wait({"type": "put", "key": "persist", "value": 99})
        lead = c.find_leader()
        c.crash_node(lead)
        sync(c, 1500)
        self.assertIsNotNone(c.find_leader())
        c.restart_node(lead)
        sync(c, 1000)
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "persist"})["value"], 99)


class TestMembership(unittest.TestCase):
    def test_config_add_remove(self):
        c = make(57)
        c.add_node_process("n4")
        r = c.submit_and_wait({"type": "config_add", "node_id": "n4"}, timeout_ms=6000)
        self.assertEqual(r, {"ok": True, "members": ["n1", "n2", "n3", "n4"]})
        sync(c, 600)
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "z", "value": 1})["ok"])
        r = c.submit_and_wait({"type": "config_remove", "node_id": "n4"}, timeout_ms=6000)
        self.assertEqual(r, {"ok": True, "members": ["n1", "n2", "n3"]})

    def test_config_remove_leader_self(self):
        c = make(58)
        lead = c.find_leader()
        r = c.submit_and_wait({"type": "config_remove", "node_id": lead}, timeout_ms=8000)
        self.assertEqual(r, {"ok": True, "members": sorted([n for n in ("n1", "n2", "n3") if n != lead])})
        sync(c, 1500)
        self.assertNotEqual(c.find_leader(), lead)
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "after", "value": 5}, timeout_ms=5000)["ok"])

    def test_config_set_full_replacement(self):
        c = make(59)
        c.submit_and_wait({"type": "put", "key": "x", "value": 99})
        for nid in ("n4", "n5", "n6"):
            c.add_node_process(nid)  # default initial members
        r = c.submit_and_wait({"type": "config_set", "members": ["n4", "n5", "n6"]}, timeout_ms=10000)
        self.assertEqual(r, {"ok": True, "members": ["n4", "n5", "n6"]})
        sync(c, 1500)
        self.assertIn(c.find_leader(), ("n4", "n5", "n6"))
        self.assertEqual(c.submit_and_wait({"type": "get", "key": "x"}, timeout_ms=5000)["value"], 99)
        self.assertEqual(c.safety_violations, [])

    def test_config_set_errors_and_in_progress(self):
        c = make(60)
        self.assertEqual(c.submit_and_wait({"type": "config_set", "members": []}),
                         {"ok": False, "error": "cannot_remove_last"})
        lead = c.find_leader()
        # submit first directly, then immediately attempt a second on same leader
        rid = c.submit(lead, {"type": "config_set", "members": ["n1", "n2"]})
        resp, _ = c.nodes[lead].client_request(c.local_now_ms(lead), "second-cfg", {"type": "config_set", "members": ["n1"]})
        self.assertEqual(resp, {"ok": False, "error": "config_in_progress"})
        sync(c, 2000)

    def test_config_set_uncommitted_rollback(self):
        c = make(61)
        for nid in ("n4", "n5", "n6"):
            c.add_node_process(nid)
        lead = c.find_leader()
        rid = c.submit(lead, {"type": "config_set", "members": ["n4", "n5", "n6"]})
        others = [n for n in ("n1", "n2", "n3", "n4", "n5", "n6") if n != lead]
        c.set_partition([[lead], others])
        sync(c, 2000)
        # a leader from old config should exist in majority partition
        self.assertIsNotNone(c.find_leader(allowed={"n1", "n2", "n3"}))
        c.set_partition(None)
        sync(c, 2000)
        # uncommitted joint must roll back: members return to old set on old nodes
        for nid in ("n1", "n2", "n3"):
            if c.nodes[nid]:
                self.assertEqual(c.nodes[nid].debug_state()["members"], ["n1", "n2", "n3"])
                self.assertFalse(c.nodes[nid].debug_state()["in_joint"])
        self.assertTrue(c.submit_and_wait({"type": "put", "key": "healed", "value": 1}, timeout_ms=5000)["ok"])


class TestLeases(unittest.TestCase):
    def test_grant_keepalive_revoke_expiry(self):
        c = make(62)
        self.assertEqual(c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 5000}),
                         {"ok": True, "lease_id": "L1", "ttl_ms": 5000})
        self.assertEqual(c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 5000}),
                         {"ok": False, "error": "lease_exists"})
        c.submit_and_wait({"type": "put", "key": "k1", "value": "v", "lease_id": "L1"})
        self.assertTrue(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L1"})["ok"])
        r = c.submit_and_wait({"type": "lease_revoke", "lease_id": "L1"})
        self.assertEqual(r, {"ok": True, "revoked": True, "deleted_keys": ["k1"]})
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "k1"})["found"])
        # expiry
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L2", "ttl_ms": 300})
        c.submit_and_wait({"type": "put", "key": "lk", "value": "v", "lease_id": "L2"})
        sync(c, 700)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "lk"})["found"])
        self.assertEqual(c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L2"}),
                         {"ok": False, "error": "lease_not_found"})

    def test_lease_bad_put(self):
        c = make(63)
        self.assertEqual(c.submit_and_wait({"type": "put", "key": "k", "value": 1, "lease_id": "nope"}),
                         {"ok": False, "error": "lease_not_found"})

    def test_lease_expiry_across_failover(self):
        c = make(64)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "F", "ttl_ms": 900})
        c.submit_and_wait({"type": "put", "key": "fk", "value": "v", "lease_id": "F"})
        lead = c.find_leader()
        c.crash_node(lead)
        sync(c, 1500)
        self.assertIsNotNone(c.find_leader())
        sync(c, 1200)  # new leader re-arms, then expiry should happen
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "fk"})["found"])

    def test_clock_skew_no_divergence(self):
        offsets = {"n1": 1400, "n2": -1400, "n3": 700}
        c = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=65, clock_offsets_ms=offsets)
        c.step(1000)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "S", "ttl_ms": 400})
        c.submit_and_wait({"type": "put", "key": "sk", "value": "v", "lease_id": "S"})
        c.submit_and_wait({"type": "put", "key": "plain", "value": 1})
        sync(c, 1200)
        states = {nid: c.nodes[nid] for nid in ("n1", "n2", "n3")}
        # all replicas must have identical kv / revision / leases after sync
        revs = {nid: n.revision for nid, n in states.items()}
        self.assertEqual(len(set(revs.values())), 1, revs)
        kvs = {nid: n.kv for nid, n in states.items()}
        self.assertEqual(kvs["n1"], kvs["n2"])
        self.assertEqual(kvs["n2"], kvs["n3"])
        self.assertEqual(states["n1"].leases, states["n2"].leases)
        self.assertFalse(c.submit_and_wait({"type": "get", "key": "sk"})["found"])
        self.assertEqual(c.safety_violations, [])


class TestChaos(unittest.TestCase):
    def test_50_seed_chaos(self):
        for seed in range(50):
            rng = random.Random(1000 + seed)
            c = make(seed, threshold=8 if seed % 3 == 0 else 50)
            model = {}
            for i in range(8):
                key = f"k{rng.randint(0, 3)}"
                action = rng.choice(["put", "put", "get", "cas", "delete"])
                if action == "put":
                    val = rng.randint(0, 100)
                    r = c.submit_and_wait({"type": "put", "key": key, "value": val}, timeout_ms=4000)
                    if r and r.get("ok"):
                        model[key] = val
                    else:
                        self.fail(f"seed {seed} put {key} failed {r}")
                elif action == "get":
                    r = c.submit_and_wait({"type": "get", "key": key}, timeout_ms=4000)
                    if r and r.get("ok"):
                        if key in model:
                            self.assertEqual(r["value"], model[key], f"seed {seed} get {key}")
                        else:
                            self.assertFalse(r["found"])
                elif action == "cas":
                    expected = model.get(key)
                    r = c.submit_and_wait({"type": "cas", "key": key, "expected": expected, "new": 999},
                                          timeout_ms=4000)
                    if r and r.get("ok") and r.get("swapped"):
                        model[key] = 999
                else:
                    r = c.submit_and_wait({"type": "delete", "key": key}, timeout_ms=4000)
                    if r and r.get("ok") and r.get("existed"):
                        model.pop(key, None)
                if i == 3:
                    # brief partition / crash, then heal
                    lead = c.find_leader()
                    if lead and rng.random() < 0.5:
                        others = [n for n in ("n1", "n2", "n3") if n != lead]
                        c.set_partition([[lead], others])
                        sync(c, 600)
                        c.set_partition(None)
                        sync(c, 1200)
                    elif rng.random() < 0.4:
                        victim = rng.choice(["n1", "n2", "n3"])
                        c.crash_node(victim)
                        sync(c, 1200)
                        c.restart_node(victim)
                        sync(c, 1200)
            sync(c, 1000)
            self.assertEqual(c.safety_violations, [], f"seed {seed} violations {c.safety_violations[:3]}")
            # final state consistency across all live nodes
            nodes = [c.nodes[n] for n in ("n1", "n2", "n3")]
            self.assertEqual(nodes[0].kv, nodes[1].kv, f"seed {seed} kv divergence")
            self.assertEqual(nodes[1].kv, nodes[2].kv, f"seed {seed} kv divergence")
            self.assertEqual(nodes[0].revision, nodes[1].revision)
            self.assertEqual(nodes[1].revision, nodes[2].revision)


if __name__ == "__main__":
    unittest.main()
