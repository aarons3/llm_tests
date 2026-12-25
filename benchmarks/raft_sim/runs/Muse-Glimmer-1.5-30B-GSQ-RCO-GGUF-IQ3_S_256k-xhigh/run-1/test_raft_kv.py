import random
import unittest

from sim import DiskStorage, Message, SimCluster
from raft_kv import RaftKVNode


def wait_leader(sim, timeout=5000):
    return sim.run_until(lambda: sim.find_leader() is not None, max_ms=timeout)


def make_sim(seed=42, members=("n1", "n2", "n3"), **kw):
    sim = SimCluster(RaftKVNode, list(members), seed=seed, **kw)
    assert wait_leader(sim), "no leader elected"
    return sim


class TestCore(unittest.TestCase):
    def test_basic_put_get_cas_delete(self):
        sim = make_sim()
        self.assertEqual(sim.submit_and_wait({"type": "put", "key": "a", "value": 1}),
                         {"ok": True, "value": 1, "revision": 1, "mod_revision": 1, "version": 1})
        r = sim.submit_and_wait({"type": "get", "key": "a"})
        self.assertTrue(r["found"] and r["value"] == 1)
        r = sim.submit_and_wait({"type": "cas", "key": "a", "expected": 1, "new": 2})
        self.assertTrue(r["swapped"] and r["previous"] == 1)
        r = sim.submit_and_wait({"type": "cas", "key": "a", "expected": 1, "new": 99})
        self.assertFalse(r["swapped"] and r["previous"] == 2)
        r = sim.submit_and_wait({"type": "delete", "key": "a"})
        self.assertTrue(r["existed"])
        r = sim.submit_and_wait({"type": "delete", "key": "a"})
        self.assertFalse(r["existed"])
        r = sim.submit_and_wait({"type": "get", "key": "a"})
        self.assertFalse(r["found"] and r["value"] is None)
        self.assertEqual(sim.safety_violations, [])

    def test_not_leader_on_follower(self):
        sim = make_sim()
        sim.step(300)  # let followers learn leader_id via heartbeats
        leader = sim.find_leader()
        follower = next(n for n in sim.nodes if n != leader)
        imm, out = sim.nodes[follower].client_request(
            sim.local_now_ms(follower), "x1", {"type": "put", "key": "k", "value": 1})
        self.assertEqual(imm, {"ok": False, "error": "not_leader", "leader_hint": leader})
        self.assertEqual(out, [])

    def test_linearizable_read_after_crash(self):
        sim = make_sim(seed=3)
        sim.submit_and_wait({"type": "put", "key": "x", "value": 10})
        leader = sim.find_leader()
        sim.crash_node(leader)
        sim.step(1200)
        self.assertIsNotNone(sim.find_leader())
        r = sim.submit_and_wait({"type": "get", "key": "x"})
        self.assertTrue(r["found"] and r["value"] == 10)
        self.assertEqual(sim.safety_violations, [])

    def test_dedup_retry(self):
        sim = make_sim(seed=4)
        r1 = sim.submit_and_wait({"type": "put", "key": "d", "value": 42}, req_id="dup-1")
        r2 = sim.submit_and_wait({"type": "put", "key": "d", "value": 999}, req_id="dup-1")
        self.assertEqual(r1, r2)
        self.assertEqual(sim.submit_and_wait({"type": "get", "key": "d"})["value"], 42)

    def test_pre_vote_isolation(self):
        sim = make_sim(seed=5)
        leader = sim.find_leader()
        isolated = next(n for n in sim.nodes if n != leader)
        others = [n for n in sim.nodes if n != isolated]
        sim.set_partition([[isolated], others])
        term_before = sim.nodes[isolated].debug_state()["current_term"]
        sim.step(2000)
        # Pre-Vote must not inflate term of isolated node
        self.assertEqual(sim.nodes[isolated].debug_state()["current_term"], term_before)
        self.assertIsNotNone(sim.find_leader(allowed=set(others)))
        sim.set_partition(None)
        sim.step(1000)
        self.assertIsNotNone(sim.find_leader())
        self.assertEqual(sim.safety_violations, [])

    def test_persistence_before_rpc(self):
        storage = DiskStorage()
        node = RaftKVNode("n1", ["n1", "n2", "n3"], storage, random.Random(1))
        node.on_tick(1000)  # initialize timers
        resp = node.on_message(1010, Message("n2", "n1", "RequestVote",
                                             {"term": 1, "candidate_id": "n2",
                                              "last_log_index": 0, "last_log_term": 0}))
        self.assertTrue(resp[0].payload["vote_granted"])
        # Storage must already contain the vote when RPC is returned.
        self.assertEqual(storage.read()["voted_for"], "n2")
        # AppendEntries log change persisted before response
        resp2 = node.on_message(1020, Message("n2", "n1", "AppendEntries",
                                              {"term": 1, "leader_id": "n2", "prev_log_index": 0,
                                               "prev_log_term": 0,
                                               "entries": [{"kind": "put", "key": "k", "value": 1,
                                                            "lease_id": None, "req_id": "r1",
                                                            "index": 1, "term": 1}],
                                               "leader_commit": 0}))
        self.assertTrue(resp2[-1].payload["success"])
        self.assertEqual(storage.read()["log"][0]["key"], "k")

    def test_compaction_and_snapshot_restart(self):
        sim = make_sim(seed=7, snapshot_threshold=10)
        for i in range(30):
            r = sim.submit_and_wait({"type": "put", "key": f"k{i % 5}", "value": i})
            self.assertTrue(r["ok"], r)
        for n in sim.nodes:
            st = sim.nodes[n].debug_state()
            self.assertGreater(st["snapshot_index"], 0)
            self.assertLessEqual(st["log_length"], 12)
        leader = sim.find_leader()
        sim.crash_node(leader)
        sim.step(1200)
        self.assertIsNotNone(sim.find_leader())
        r = sim.submit_and_wait({"type": "get", "key": "k0"})
        self.assertEqual(r["value"], 25)  # last write to k0 (i=25)
        sim.restart_node(leader)
        sim.step(1000)
        self.assertEqual(sim.safety_violations, [])

    def test_install_snapshot_catchup(self):
        sim = make_sim(seed=13, snapshot_threshold=10)
        sim.crash_node("n2")
        for i in range(30):
            sim.submit_and_wait({"type": "put", "key": f"k{i % 4}", "value": i})
        sim.restart_node("n2")
        sim.step(1500)
        self.assertEqual(sim.nodes["n2"].debug_state()["commit_index"],
                         sim.find_leader() and sim.nodes[sim.find_leader()].debug_state()["commit_index"])
        self.assertEqual(sim.submit_and_wait({"type": "get", "key": "k1"})["value"], 29)

    def test_transfer_leader(self):
        for seed in range(5):
            sim = make_sim(seed=seed)
            leader = sim.find_leader()
            target = next(n for n in sim.nodes if n != leader)
            r = sim.submit_and_wait({"type": "transfer_leader", "target": target},
                                    target=leader, timeout_ms=8000)
            self.assertEqual(r, {"ok": True, "new_leader": target}, f"seed {seed}")
            sim.step(500)
            self.assertEqual(sim.find_leader(), target)
            self.assertEqual(sim.safety_violations, [])

    def test_transfer_invalid_and_timeout(self):
        sim = make_sim(seed=8)
        leader = sim.find_leader()
        self.assertEqual(sim.submit_and_wait({"type": "transfer_leader", "target": leader},
                                             target=leader)["error"], "invalid_target")
        target = next(n for n in sim.nodes if n != leader)
        sim.block_link(leader, target)
        r = sim.submit_and_wait({"type": "transfer_leader", "target": target},
                                target=leader, timeout_ms=8000)
        self.assertEqual(r.get("error"), "transfer_timeout")
        self.assertEqual(sim.find_leader(), leader)
        sim.unblock_link(leader, target)

    def test_transfer_pauses_mutating(self):
        sim = make_sim(seed=8)
        leader = sim.find_leader()
        target = next(n for n in sim.nodes if n != leader)
        sim.block_link(leader, target)
        sim.submit(leader, {"type": "transfer_leader", "target": target}, req_id="tr-1")
        sim.step(10)
        imm, _ = sim.nodes[leader].client_request(sim.local_now_ms(leader), "p1",
                                                  {"type": "put", "key": "x", "value": 1})
        self.assertEqual(imm.get("error"), "transfer_in_progress")
        sim.unblock_link(leader, target)
        sim.step(1500)


class TestMembership(unittest.TestCase):
    def test_config_add_remove(self):
        sim = make_sim(seed=2)
        sim.submit_and_wait({"type": "put", "key": "a", "value": 1})
        sim.add_node_process("n4", initial_members=["n1", "n2", "n3", "n4"])
        r = sim.submit_and_wait({"type": "config_add", "node_id": "n4"})
        self.assertEqual(r, {"ok": True, "members": ["n1", "n2", "n3", "n4"]})
        sim.step(500)
        self.assertEqual(sim.nodes["n4"].debug_state()["commit_index"] > 0, True)
        r = sim.submit_and_wait({"type": "config_remove", "node_id": "n4"})
        self.assertEqual(r, {"ok": True, "members": ["n1", "n2", "n3"]})
        self.assertEqual(sim.safety_violations, [])

    def test_config_set_full_replacement(self):
        for seed in (1, 2, 42):
            sim = make_sim(seed=seed)
            sim.submit_and_wait({"type": "put", "key": "a", "value": 1})
            for nid in ("n4", "n5", "n6"):
                sim.add_node_process(nid, initial_members=["n4", "n5", "n6"])
            sim.step(200)
            leader = sim.find_leader()
            r = sim.submit_and_wait({"type": "config_set", "members": ["n4", "n5", "n6"]},
                                    target=leader, timeout_ms=8000)
            self.assertEqual(r, {"ok": True, "members": ["n4", "n5", "n6"]}, f"seed {seed}")
            sim.step(1500)
            self.assertIn(sim.find_leader(), ("n4", "n5", "n6"))
            self.assertTrue(sim.submit_and_wait({"type": "put", "key": "b", "value": 2})["ok"])
            self.assertEqual(sim.submit_and_wait({"type": "get", "key": "a"})["value"], 1)
            self.assertEqual(sim.safety_violations, [])

    def test_config_set_empty_and_in_progress(self):
        sim = make_sim(seed=4)
        self.assertEqual(sim.submit_and_wait({"type": "config_set", "members": []})["error"],
                         "cannot_remove_last")
        leader = sim.find_leader()
        sim.submit(leader, {"type": "config_set", "members": ["n1", "n2"]}, req_id="cs-first")
        imm, _ = sim.nodes[leader].client_request(sim.local_now_ms(leader), "cs-second",
                                                  {"type": "config_set", "members": ["n1", "n3"]})
        self.assertEqual(imm.get("error"), "config_in_progress")
        sim.step(1000)

    def test_config_set_uncommitted_rollback(self):
        sim = make_sim(seed=3)
        sim.step(500)  # leader commits its no-op in current term
        leader = sim.find_leader()
        others = [n for n in sim.nodes if n != leader]
        sim.set_partition([[leader], others])
        sim.step(100)
        sim.submit(leader, {"type": "config_set", "members": ["n1", "n2", "n3", "n4"]},
                   req_id="cs-rollback")
        sim.step(200)
        self.assertTrue(sim.nodes[leader].debug_state()["in_joint"])
        sim.set_partition(None)
        sim.step(2000)
        self.assertIsNotNone(sim.find_leader())
        for n in sim.nodes:
            self.assertFalse(sim.nodes[n].debug_state()["in_joint"], n)
            self.assertEqual(sim.nodes[n].debug_state()["members"], ["n1", "n2", "n3"])
        self.assertEqual(sim.safety_violations, [])


class TestMVCCLeases(unittest.TestCase):
    def test_txn_bank_transfer(self):
        sim = make_sim(seed=1)
        sim.submit_and_wait({"type": "put", "key": "acct1", "value": 100})
        sim.submit_and_wait({"type": "put", "key": "acct2", "value": 0})
        txn = {"type": "txn",
               "compare": [{"key": "acct1", "target": "value", "op": ">=", "value": 100}],
               "success": [{"type": "put", "key": "acct1", "value": 50},
                           {"type": "put", "key": "acct2", "value": 50}],
               "failure": [{"type": "put", "key": "acct2", "value": -1}]}
        r = sim.submit_and_wait(txn)
        self.assertTrue(r["succeeded"])
        self.assertEqual(sim.submit_and_wait({"type": "get", "key": "acct1"})["value"], 50)
        self.assertEqual(sim.submit_and_wait({"type": "get", "key": "acct2"})["value"], 50)
        # Insufficient funds -> failure branch, atomic
        txn["compare"] = [{"key": "acct1", "target": "value", "op": ">=", "value": 999}]
        r = sim.submit_and_wait(txn)
        self.assertFalse(r["succeeded"])
        self.assertEqual(sim.submit_and_wait({"type": "get", "key": "acct1"})["value"], 50)

    def test_txn_strict_and_missing_defaults(self):
        sim = make_sim(seed=1)
        sim.submit_and_wait({"type": "put", "key": "flag", "value": True})
        r = sim.submit_and_wait({"type": "cas", "key": "flag", "expected": 1, "new": "bad"})
        self.assertFalse(r["swapped"])  # True != 1 strictly
        txn = {"type": "txn",
               "compare": [{"key": "nope", "target": "exists", "op": "=", "value": False},
                           {"key": "nope", "target": "version", "op": "=", "value": 0},
                           {"key": "nope", "target": "mod_revision", "op": "=", "value": 0}],
               "success": [{"type": "put", "key": "created", "value": 1}],
               "failure": [{"type": "put", "key": "created", "value": 2}]}
        self.assertTrue(sim.submit_and_wait(txn)["succeeded"])
        self.assertEqual(sim.submit_and_wait({"type": "get", "key": "created"})["value"], 1)

    def test_txn_lease_abort_atomic(self):
        sim = make_sim(seed=1)
        txn = {"type": "txn", "compare": [],
               "success": [{"type": "put", "key": "x", "value": 1, "lease_id": "BAD"},
                           {"type": "put", "key": "y", "value": 2}],
               "failure": []}
        r = sim.submit_and_wait(txn)
        self.assertEqual(r.get("error"), "lease_not_found")
        self.assertFalse(sim.submit_and_wait({"type": "get", "key": "x"})["found"])
        self.assertFalse(sim.submit_and_wait({"type": "get", "key": "y"})["found"])

    def test_lease_grant_keepalive_revoke(self):
        sim = make_sim(seed=1)
        self.assertEqual(sim.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 5000}),
                         {"ok": True, "lease_id": "L1", "ttl_ms": 5000})
        self.assertEqual(sim.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 5000})["error"],
                         "lease_exists")
        self.assertTrue(sim.submit_and_wait({"type": "put", "key": "lk", "value": "v", "lease_id": "L1"})["ok"])
        self.assertEqual(sim.submit_and_wait({"type": "put", "key": "bad", "value": 1, "lease_id": "NOPE"})["error"],
                         "lease_not_found")
        self.assertTrue(sim.submit_and_wait({"type": "lease_keepalive", "lease_id": "L1"})["ok"])
        self.assertEqual(sim.submit_and_wait({"type": "lease_keepalive", "lease_id": "NOPE"})["error"],
                         "lease_not_found")
        r = sim.submit_and_wait({"type": "lease_revoke", "lease_id": "L1"})
        self.assertEqual(r, {"ok": True, "revoked": True, "deleted_keys": ["lk"]})
        self.assertFalse(sim.submit_and_wait({"type": "get", "key": "lk"})["found"])

    def test_lease_expiry(self):
        sim = make_sim(seed=1)
        sim.submit_and_wait({"type": "lease_grant", "lease_id": "short", "ttl_ms": 300})
        self.assertTrue(sim.submit_and_wait({"type": "put", "key": "lk", "value": "x", "lease_id": "short"})["ok"])
        sim.step(900)
        self.assertFalse(sim.submit_and_wait({"type": "get", "key": "lk"})["found"])
        # All replicas agree (deterministic lease_expire entry)
        states = {n: (sim.nodes[n].kv, sim.nodes[n].revision) for n in sim.nodes}
        self.assertEqual(len({str(v) for v in states.values()}), 1)

    def test_lease_keepalive_failover(self):
        sim = make_sim(seed=11)
        sim.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 1000})
        sim.submit_and_wait({"type": "put", "key": "lk", "value": "v", "lease_id": "L"})
        leader = sim.find_leader()
        sim.crash_node(leader)
        sim.step(1200)
        self.assertTrue(sim.submit_and_wait({"type": "lease_keepalive", "lease_id": "L"})["ok"])
        sim.step(400)
        self.assertTrue(sim.submit_and_wait({"type": "get", "key": "lk"})["found"])

    def test_clock_skew_no_divergence(self):
        sim = make_sim(seed=9, clock_offsets_ms={"n1": 1400, "n2": 0, "n3": 700})
        for i in range(10):
            sim.submit_and_wait({"type": "put", "key": f"k{i % 3}", "value": i})
        sim.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 1500})
        sim.submit_and_wait({"type": "put", "key": "lk", "value": "v", "lease_id": "L"})
        sim.step(3000)
        # Lease must expire deterministically on all nodes despite skew.
        for n in sim.nodes:
            self.assertNotIn("lk", sim.nodes[n].kv, n)
        states = [(sim.nodes[n].kv, sim.nodes[n].revision, sim.nodes[n].leases) for n in sim.nodes]
        self.assertEqual(len({str(s) for s in states}), 1)
        self.assertEqual(sim.safety_violations, [])


class TestChaos(unittest.TestCase):
    def test_50_seed_extreme_chaos(self):
        for seed in range(50):
            sim = SimCluster(RaftKVNode, ["n1", "n2", "n3"], seed=seed,
                             drop_rate=0.05, dup_rate=0.05)
            if not wait_leader(sim, timeout=8000):
                self.fail(f"seed {seed}: no leader")
            for i in range(8):
                r = sim.submit_and_wait({"type": "put", "key": f"k{i % 3}", "value": i * seed + i},
                                        timeout_ms=8000)
                self.assertTrue(r and r.get("ok"), f"seed {seed} put {i}: {r}")
            sim.step(500)
            self.assertEqual(sim.safety_violations, [], f"seed {seed}")
            # Final consistency: all nodes applied same kv/revision
            sim.step(500)
            states = [(sim.nodes[n].kv, sim.nodes[n].revision) for n in sim.nodes]
            self.assertEqual(len({str(s) for s in states}), 1,
                             f"seed {seed} divergence: {states}")

    def test_linearizability_sweep(self):
        sim = make_sim(seed=42)
        last_value = None
        for i in range(20):
            sim.submit_and_wait({"type": "put", "key": "counter", "value": i})
            r = sim.submit_and_wait({"type": "get", "key": "counter"})
            self.assertTrue(r["found"])
            self.assertEqual(r["value"], i)  # read must observe latest committed write
            last_value = i
        self.assertEqual(last_value, 19)
        self.assertEqual(sim.safety_violations, [])


if __name__ == "__main__":
    unittest.main()
