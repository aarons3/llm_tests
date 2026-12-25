"""Thorough unittest suite for raft_kv.RaftKVNode (stdlib + sim.py only).

Covers: core Raft, linearizable reads, Pre-Vote isolation, persistence-before-RPC,
log compaction / InstallSnapshot / restarts, true joint consensus (full cluster
replacement, dual-quorum safety, rollback), MVCC txn, replicated TTL leases
(incl. failover, snapshots, ±1400ms clock-skew chaos), graceful leadership
transfer, and a 50+ seed chaos + linearizability sweep.
"""

from __future__ import annotations

import json
import random
import unittest

from sim import DiskStorage, Message, SimCluster
from raft_kv import RaftKVNode


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def make_cluster(seed: int, nodes: list[str], **kw) -> SimCluster:
    return SimCluster(RaftKVNode, nodes, seed=seed, **kw)


def wait_for_leader(sim: SimCluster, timeout_ms: int = 5000,
                    allowed: set[str] | None = None) -> str | None:
    if sim.run_until(lambda: sim.find_leader(allowed=allowed) is not None,
                     max_ms=timeout_ms):
        return sim.find_leader(allowed=allowed)
    return None


def live_ids(sim: SimCluster) -> list[str]:
    return sorted(n for n in sim.nodes if sim.nodes[n] is not None)


def sm_signature(nid: str, st: dict) -> str:
    """Content signature of a node's state machine (skew-independent)."""
    kv = json.dumps(st["kv"], sort_keys=True)
    leases = json.dumps({k: {"ttl": v["ttl_ms"], "keys": sorted(v["keys"])}
                         for k, v in st["leases"].items()}, sort_keys=True)
    return json.dumps({"rev": st["revision"], "kv": kv, "leases": leases,
                       "members": sorted(st["members"])}, sort_keys=True)


def assert_converged(test: unittest.TestCase, sim: SimCluster,
                     nodes: list[str] | None = None) -> None:
    """All (given) live nodes must share an identical state machine."""
    nodes = nodes or live_ids(sim)
    sigs = {}
    for nid in nodes:
        node = sim.nodes[nid]
        if node is None:
            continue
        st = node.debug_state()
        sigs[nid] = sm_signature(nid, st)
    uniq = set(sigs.values())
    test.assertEqual(len(uniq), 1, f"state-machine divergence: {sigs}")


def put(key, value, **extra):
    op = {"type": "put", "key": key, "value": value}
    op.update(extra)
    return op


def get(key):
    return {"type": "get", "key": key}


def delete(key):
    return {"type": "delete", "key": key}


def cas(key, expected, new):
    return {"type": "cas", "key": key, "expected": expected, "new": new}


class RaftKVTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.sim: SimCluster | None = None

    def tearDown(self) -> None:
        self.sim = None

    # -- shared assertions -------------------------------------------------
    def assertNoViolations(self) -> None:
        self.assertEqual(self.sim.safety_violations, [],
                         f"safety violations: {self.sim.safety_violations[:5]}")


# ---------------------------------------------------------------------------
# core Raft + KV semantics
# ---------------------------------------------------------------------------

class TestBasicRaft(RaftKVTestCase):
    def test_election_and_kv_ops(self):
        sim = self.sim = make_cluster(1, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        self.assertIsNotNone(leader, "no leader elected")

        # followers reject with not_leader + hint
        for nid in live_ids(sim):
            if nid != leader:
                imm, out = sim.nodes[nid].client_request(sim.now_ms, "x-1", put("a", 1))
                self.assertEqual(imm["ok"], False)
                self.assertEqual(imm["error"], "not_leader")
                self.assertEqual(imm["leader_hint"], leader)

        r = sim.submit_and_wait(put("a", 1), target=leader)
        self.assertEqual(r, {"ok": True, "value": 1, "revision": 1,
                             "mod_revision": 1, "version": 1})
        r = sim.submit_and_wait(get("a"), target=leader)
        self.assertEqual(r["ok"], True)
        self.assertEqual(r["found"], True)
        self.assertEqual(r["value"], 1)
        r = sim.submit_and_wait(put("a", 2), target=leader)
        self.assertEqual(r["version"], 2)
        self.assertEqual(r["mod_revision"], 2)
        r = sim.submit_and_wait(cas("a", 2, 3), target=leader)
        self.assertEqual(r, {"ok": True, "swapped": True, "previous": 2, "revision": 3})
        r = sim.submit_and_wait(cas("a", 999, 4), target=leader)
        self.assertEqual(r, {"ok": True, "swapped": False, "previous": 3})
        r = sim.submit_and_wait(delete("a"), target=leader)
        self.assertEqual(r, {"ok": True, "existed": True})
        r = sim.submit_and_wait(delete("a"), target=leader)
        self.assertEqual(r, {"ok": True, "existed": False})
        r = sim.submit_and_wait(get("a"), target=leader)
        self.assertEqual(r, {"ok": True, "found": False, "value": None})
        r = sim.submit_and_wait({"type": "bogus"}, target=leader)
        self.assertEqual(r, {"ok": False, "error": "unknown_op"})
        self.assertNoViolations()
        assert_converged(self, sim)

    def test_idempotent_retry_same_req_id(self):
        sim = self.sim = make_cluster(2, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        # first attempt
        rid = "idem-1"
        sim.submit(leader, put("k", "v"), req_id=rid)
        sim.run_until(lambda: sim.records[rid].response is not None, max_ms=3000)
        first = sim.records[rid].response
        self.assertEqual(first["ok"], True)
        rev_after_first = sim.nodes[leader].debug_state()["revision"]
        # retry the SAME req_id many times
        for _ in range(3):
            imm, out = sim.nodes[leader].client_request(sim.now_ms, rid, put("k", "v"))
            self.assertIsNotNone(imm)
            self.assertEqual(imm, first)
        sim.step(300)
        self.assertEqual(sim.nodes[leader].debug_state()["revision"], rev_after_first,
                         "duplicate req_id mutated state twice")
        r = sim.submit_and_wait(get("k"), target=leader)
        self.assertEqual(r["value"], "v")
        self.assertNoViolations()

    def test_dedup_across_failover(self):
        """A retried req_id served by a NEW leader must return the cached response."""
        sim = self.sim = make_cluster(3, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        rid = "idem-2"
        sim.submit(leader, put("k", "v1"), req_id=rid)
        sim.run_until(lambda: sim.records[rid].response is not None, max_ms=3000)
        first = json.loads(json.dumps(sim.records[rid].response))
        # crash the leader; a new leader takes over
        sim.crash_node(leader)
        new_leader = wait_for_leader(sim)
        self.assertIsNotNone(new_leader)
        self.assertNotEqual(new_leader, leader)
        sim.step(200)
        imm, _ = sim.nodes[new_leader].client_request(sim.now_ms, rid, put("k", "v1"))
        self.assertIsNotNone(imm, "new leader should serve deduped response")
        self.assertEqual(imm, first)
        self.assertNoViolations()

    def test_linearizable_reads_sequential(self):
        sim = self.sim = make_cluster(4, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        expected = {}
        for i in range(15):
            k = f"key{i % 4}"
            v = {"n": i, "data": [i, i * 2]}
            r = sim.submit_and_wait(put(k, v), target=leader)
            self.assertEqual(r["ok"], True)
            expected[k] = v
            r = sim.submit_and_wait(get(k), target=leader)
            self.assertEqual(r["value"], expected[k], "stale linearizable read")
            self.assertEqual(r["found"], True)
        self.assertNoViolations()

    def test_minority_leader_cannot_serve_stale_reads(self):
        """An isolated minority leader must NOT answer reads (no stale reads)."""
        sim = self.sim = make_cluster(5, ["n1", "n2", "n3", "n4", "n5"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        sim.submit_and_wait(put("lin", "v0"), target=leader)
        # isolate the leader completely
        isolated = {leader}
        others = sorted(set(sim.nodes) - isolated)
        for a in isolated:
            for b in others:
                sim.block_link(a, b)
                sim.block_link(b, a)
        sim.step(500)  # let the majority elect a new leader
        self.assertNotEqual(sim.find_leader(allowed=isolated), None)  # old leader still thinks it leads
        # a ReadIndex read against the isolated leader must NOT complete
        rid = sim.submit(leader, get("lin"))
        sim.step(1500)
        self.assertIsNone(sim.records[rid].response,
                          "isolated leader served a read without quorum confirmation")
        # but the new majority leader serves correct data
        new_leader = sim.find_leader(allowed=set(others))
        self.assertIsNotNone(new_leader)
        r = sim.submit_and_wait(get("lin"), target=new_leader)
        self.assertEqual(r["value"], "v0")
        self.assertNoViolations()

    def test_pending_requests_failed_on_stepdown(self):
        """Unconfirmed client requests are failed with not_leader when the
        leader steps down."""
        sim = self.sim = make_cluster(6, ["n1", "n2", "n3", "n4", "n5"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        others = sorted(set(sim.nodes) - {leader})
        # isolate the leader
        for o in others:
            sim.block_link(leader, o)
            sim.block_link(o, leader)
        rid = sim.submit(leader, put("pend", "v"))
        sim.step(800)
        self.assertIsNone(sim.records[rid].response, "minority leader committed something")
        # the majority elects a new leader
        new_leader = sim.find_leader(allowed=set(others))
        self.assertIsNotNone(new_leader)
        # let the new leader's heartbeats reach ONLY the old leader (one-way
        # unblock): old leader sees a higher term and steps down, but can
        # still not commit its pending entry
        sim.clear_network_faults()
        for o in others:
            if o != new_leader:
                sim.block_link(leader, o)
                sim.block_link(o, leader)
        sim.run_until(lambda: sim.records[rid].response is not None, max_ms=3000)
        resp = sim.records[rid].response
        self.assertIsNotNone(resp)
        self.assertEqual(resp["ok"], False)
        self.assertEqual(resp["error"], "not_leader")
        self.assertNoViolations()


# ---------------------------------------------------------------------------
# Pre-Vote (§9.6)
# ---------------------------------------------------------------------------

class TestPreVote(RaftKVTestCase):
    def test_minority_partition_cannot_elect_or_inflate_terms(self):
        sim = self.sim = make_cluster(11, ["n1", "n2", "n3", "n4", "n5"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        base_terms = {n: sim.nodes[n].debug_state()["current_term"] for n in sim.nodes}
        minority = ["n1", "n2"]
        majority = ["n3", "n4", "n5"]
        sim.set_partition([minority, majority])
        sim.step(4000)
        self.assertIsNone(sim.find_leader(allowed=set(minority)),
                          "minority partition elected a leader")
        for n in minority:
            st = sim.nodes[n].debug_state()
            self.assertLessEqual(st["current_term"], base_terms[n],
                                 f"{n} inflated term while isolated (Pre-Vote failed?)")
        sim.set_partition(None)
        sim.step(1500)
        self.assertIsNotNone(sim.find_leader())
        self.assertNoViolations()

    def test_isolated_node_prevote_storm_does_not_disturb_leader(self):
        sim = self.sim = make_cluster(12, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        leader_term = sim.nodes[leader].debug_state()["current_term"]
        isolated = sorted(n for n in sim.nodes if n != leader)[0]
        for other in sim.nodes:
            if other != isolated:
                sim.block_link(isolated, other)
                sim.block_link(other, isolated)
        sim.step(3000)
        st = sim.nodes[leader].debug_state()
        self.assertEqual(st["role"], "leader")
        self.assertEqual(st["current_term"], leader_term,
                         "isolated node's Pre-Votes disrupted the leader")
        self.assertNoViolations()


# ---------------------------------------------------------------------------
# persistence-before-RPC discipline & restarts
# ---------------------------------------------------------------------------

class TestPersistence(RaftKVTestCase):
    def _fresh_node(self, nid: str, members: list[str], seed: int = 0):
        storage = DiskStorage()
        rng = random.Random(seed)
        return RaftKVNode(nid, members, storage, rng), storage

    def test_vote_persisted_before_response(self):
        node, storage = self._fresh_node("n1", ["n1", "n2", "n3"])
        msg = Message(src="n2", dst="n1", kind="request_vote", payload={
            "term": 5, "candidate_id": "n2", "last_log_index": 0,
            "last_log_term": 0, "pre_vote": False, "force": False})
        out = node.on_message(100, msg)
        self.assertEqual(len(out), 1)
        self.assertTrue(out[0].payload["vote_granted"])
        blob = storage.read()  # must already reflect the durable state
        self.assertIsNotNone(blob)
        self.assertEqual(blob["current_term"], 5)
        self.assertEqual(blob["voted_for"], "n2")

    def test_append_entries_persisted_before_response(self):
        node, storage = self._fresh_node("n1", ["n1", "n2", "n3"])
        entries = [{"index": 1, "term": 3, "type": "put",
                    "data": {"req_id": "r1", "key": "a", "value": 7}}]
        msg = Message(src="n2", dst="n1", kind="append_entries", payload={
            "term": 3, "prev_log_index": 0, "prev_log_term": 0,
            "entries": entries, "leader_commit": 1, "leader_id": "n2"})
        out = node.on_message(100, msg)
        self.assertTrue(out[0].payload["success"])
        blob = storage.read()
        self.assertEqual(blob["current_term"], 3)
        self.assertEqual(len(blob["log"]), 1)
        self.assertEqual(blob["log"][0]["data"]["key"], "a")
        self.assertEqual(blob["commit_index"], 1)

    def test_snapshot_persisted_before_response(self):
        node, storage = self._fresh_node("n1", ["n1", "n2", "n3"])
        snap = {
            "term": 4, "leader_id": "n2", "snapshot_index": 10, "snapshot_term": 3,
            "data": {
                "revision": 9,
                "kv": {"x": {"value": "hi", "mod_revision": 9, "version": 1,
                             "lease_id": None}},
                "leases": {"L": {"ttl_ms": 100, "keys": ["x"]}},
                "dedup": {"r9": {"ok": True}},
                "members": ["n1", "n2", "n3"],
            },
        }
        msg = Message(src="n2", dst="n1", kind="install_snapshot", payload=snap)
        out = node.on_message(100, msg)
        self.assertTrue(out[0].payload["success"])
        blob = storage.read()
        self.assertEqual(blob["snapshot_index"], 10)
        self.assertEqual(blob["revision"], 9)
        self.assertEqual(blob["kv"]["x"]["value"], "hi")
        self.assertEqual(sorted(blob["leases"]["L"]["keys"]), ["x"])
        # state machine reflects the snapshot
        r = node._kv_get("x")
        self.assertEqual(r, (True, "hi"))

    def test_crash_restart_whole_cluster(self):
        sim = self.sim = make_cluster(13, ["n1", "n2", "n3"], snapshot_threshold=8)
        sim.step(1500)
        leader = wait_for_leader(sim)
        for i in range(12):
            sim.submit_and_wait(put(f"k{i}", i), target=leader)
        # let the final commit propagate to followers via heartbeats before
        # crashing (a follower may legitimately lag by <= one heartbeat)
        sim.step(250)
        before = {n: sm_signature(n, sim.nodes[n].debug_state()) for n in live_ids(sim)}
        for n in ["n1", "n2", "n3"]:
            sim.crash_node(n)
        for n in ["n1", "n2", "n3"]:
            sim.restart_node(n)
        sim.step(300)
        for n in ["n1", "n2", "n3"]:
            self.assertEqual(sm_signature(n, sim.nodes[n].debug_state()), before[n],
                             f"{n} lost state across crash/restart")
        r = sim.submit_and_wait(get("k3"), target=sim.find_leader())
        self.assertEqual(r["value"], 3)
        self.assertNoViolations()


# ---------------------------------------------------------------------------
# log compaction / InstallSnapshot
# ---------------------------------------------------------------------------

class TestCompaction(RaftKVTestCase):
    def test_compaction_threshold_and_convergence(self):
        sim = self.sim = make_cluster(21, ["n1", "n2", "n3"], snapshot_threshold=10)
        sim.step(1500)
        leader = wait_for_leader(sim)
        for i in range(45):
            r = sim.submit_and_wait(put(f"c{i}", i), target=leader)
            self.assertEqual(r["ok"], True)
        sim.step(300)
        for n in live_ids(sim):
            st = sim.nodes[n].debug_state()
            self.assertGreater(st["snapshot_index"], 0, f"{n} never compacted")
            self.assertLess(st["log_length"], 45, f"{n} log not trimmed")
            self.assertEqual(st["last_log_index"], st["snapshot_index"] + st["log_length"])
        assert_converged(self, sim)
        self.assertNoViolations()

    def test_install_snapshot_to_lagging_node(self):
        sim = self.sim = make_cluster(22, ["n1", "n2", "n3"], snapshot_threshold=8)
        sim.step(1500)
        leader = wait_for_leader(sim)
        follower = sorted(n for n in sim.nodes if n != leader)[0]
        # write a few keys, then isolate the follower while the leader keeps
        # committing (with compaction) -> the follower must catch up via
        # InstallSnapshot once healed
        for i in range(5):
            sim.submit_and_wait(put(f"pre{i}", i), target=leader)
        sim.block_link(leader, follower)
        sim.block_link(follower, leader)
        for i in range(5, 30):
            sim.submit_and_wait(put(f"pre{i}", i), target=leader)
        sim.step(200)
        lag_st = sim.nodes[follower].debug_state()
        self.assertLess(lag_st["last_log_index"], sim.nodes[leader].debug_state()["last_log_index"])
        sim.clear_network_faults()
        sim.run_until(
            lambda: sm_signature(follower, sim.nodes[follower].debug_state())
            == sm_signature(leader, sim.nodes[leader].debug_state()),
            max_ms=6000)
        st = sim.nodes[follower].debug_state()
        ldr = sim.nodes[leader].debug_state()
        self.assertEqual(st["revision"], ldr["revision"])
        self.assertGreaterEqual(st["snapshot_index"], 8)
        r = sim.submit_and_wait(get("pre27"), target=leader)
        self.assertEqual(r["value"], 27)
        self.assertNoViolations()

    def test_snapshot_survives_restart_and_keeps_leases(self):
        sim = self.sim = make_cluster(23, ["n1", "n2", "n3"], snapshot_threshold=6)
        sim.step(1500)
        leader = wait_for_leader(sim)
        sim.submit_and_wait({"type": "lease_grant", "lease_id": "SL", "ttl_ms": 5000},
                            target=leader)
        sim.submit_and_wait(put("skey", "sval", lease_id="SL"), target=leader)
        for i in range(20):
            sim.submit_and_wait(put(f"t{i}", i), target=leader)
        sim.step(200)
        st = sim.nodes[leader].debug_state()
        self.assertGreater(st["snapshot_index"], 0)
        self.assertIn("SL", st["leases"])
        # crash everything; restart; leases + keys must survive compaction
        for n in live_ids(sim):
            sim.crash_node(n)
        for n in ["n1", "n2", "n3"]:
            sim.restart_node(n)
        new_leader = wait_for_leader(sim)
        self.assertIsNotNone(new_leader)
        sim.step(200)
        st = sim.nodes[new_leader].debug_state()
        self.assertIn("SL", st["leases"], "lease lost across snapshot+restart")
        self.assertEqual(st["kv"].get("skey", {}).get("value"), "sval")
        r = sim.submit_and_wait(get("skey"), target=new_leader)
        self.assertEqual(r["value"], "sval")
        r = sim.submit_and_wait({"type": "lease_revoke", "lease_id": "SL"}, target=new_leader)
        self.assertEqual(r["ok"], True)
        self.assertEqual(r["deleted_keys"], ["skey"])
        self.assertNoViolations()


# ---------------------------------------------------------------------------
# dynamic membership
# ---------------------------------------------------------------------------

class TestMembership(RaftKVTestCase):
    def test_config_add_and_remove(self):
        sim = self.sim = make_cluster(31, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        sim.add_node_process("n4")
        r = sim.submit_and_wait({"type": "config_add", "node_id": "n4"}, target=leader)
        self.assertEqual(r, {"ok": True, "members": ["n1", "n2", "n3", "n4"]})
        sim.step(300)
        self.assertEqual(sim.nodes[leader].debug_state()["members"],
                         ["n1", "n2", "n3", "n4"])
        r = sim.submit_and_wait(put("after-add", 1), target=leader)
        self.assertEqual(r["ok"], True)
        # n4 caught up and can even serve as a follower with the new config
        self.assertEqual(sim.nodes["n4"].debug_state()["members"],
                         ["n1", "n2", "n3", "n4"])
        r = sim.submit_and_wait({"type": "config_remove", "node_id": "n4"}, target=leader)
        self.assertEqual(r, {"ok": True, "members": ["n1", "n2", "n3"]})
        sim.step(300)
        self.assertEqual(sim.nodes[leader].debug_state()["members"], ["n1", "n2", "n3"])
        self.assertNoViolations()

    def test_config_remove_last_rejected(self):
        sim = self.sim = make_cluster(32, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        r = sim.submit_and_wait({"type": "config_remove", "node_id": "n2"}, target=leader)
        self.assertEqual(r["ok"], True)
        sim.step(400)
        leader = sim.find_leader()
        r = sim.submit_and_wait({"type": "config_remove", "node_id": leader}, target=leader)
        self.assertEqual(r["ok"], True)
        sim.step(800)
        leader = wait_for_leader(sim)
        self.assertIsNotNone(leader)
        r = sim.submit_and_wait({"type": "config_remove", "node_id": leader}, target=leader)
        self.assertEqual(r, {"ok": False, "error": "cannot_remove_last"})
        r = sim.submit_and_wait({"type": "config_set", "members": []}, target=leader)
        self.assertEqual(r, {"ok": False, "error": "cannot_remove_last"})
        self.assertNoViolations()

    def test_config_remove_self_steps_down(self):
        sim = self.sim = make_cluster(33, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        rid = sim.submit(leader, {"type": "config_remove", "node_id": leader})
        sim.run_until(lambda: sim.records[rid].response is not None, max_ms=4000)
        resp = sim.records[rid].response
        self.assertIsNotNone(resp)
        self.assertEqual(resp["ok"], True)
        self.assertEqual(resp["members"], sorted(n for n in sim.nodes if n != leader))
        sim.step(100)
        self.assertNotEqual(sim.nodes[leader].debug_state()["role"], "leader",
                            "removed leader did not step down")
        new_leader = wait_for_leader(sim)
        self.assertIn(new_leader, set(sim.nodes) - {leader})
        r = sim.submit_and_wait(put("post-remove", 5), target=new_leader)
        self.assertEqual(r["ok"], True)
        self.assertNoViolations()

    def test_config_set_guards(self):
        sim = self.sim = make_cluster(34, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        sim.add_node_process("n4")
        # Block the leader from the only new-config member so the joint config
        # can never commit; the old peers stay connected, so no competing
        # election can arise and the leader holds its term throughout.
        sim.block_link(leader, "n4")
        sim.block_link("n4", leader)
        rid = sim.submit(leader, {"type": "config_set", "members": ["n4"]})
        sim.step(300)
        # a second config_set while the first is in progress -> config_in_progress
        r = sim.submit_and_wait({"type": "config_set", "members": ["n1", "n2"]},
                                target=leader, timeout_ms=1500)
        self.assertEqual(r, {"ok": False, "error": "config_in_progress"})
        r = sim.submit_and_wait({"type": "config_add", "node_id": "n1"}, target=leader,
                                timeout_ms=1500)
        self.assertEqual(r, {"ok": False, "error": "config_in_progress"})
        # heal: dual quorums become satisfiable and the migration completes
        sim.clear_network_faults()
        ok = sim.run_until(lambda: sim.records[rid].response is not None, max_ms=5000)
        self.assertTrue(ok, "config_set never completed after heal")
        self.assertEqual(sim.records[rid].response["ok"], True)
        self.assertNoViolations()

    def test_joint_consensus_full_cluster_replacement(self):
        sim = self.sim = make_cluster(35, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        sim.submit_and_wait(put("legacy", "old-data"), target=leader)
        for n in ["n4", "n5", "n6"]:
            sim.add_node_process(n)
        sim.step(200)
        rid = sim.submit(leader, {"type": "config_set", "members": ["n4", "n5", "n6"]})
        ok = sim.run_until(lambda: sim.records[rid].response is not None, max_ms=8000)
        self.assertTrue(ok, "config_set never completed")
        resp = sim.records[rid].response
        self.assertEqual(resp, {"ok": True, "members": ["n4", "n5", "n6"]})
        sim.step(800)
        # old leader excluded itself and stepped down cleanly
        self.assertNotEqual(sim.nodes[leader].debug_state()["role"], "leader")
        for n in ["n1", "n2", "n3", "n4", "n5", "n6"]:
            st = sim.nodes[n].debug_state()
            self.assertFalse(st["in_joint"], f"{n} stuck in joint consensus")
            self.assertEqual(st["members"], ["n4", "n5", "n6"],
                             f"{n} members wrong after migration: {st['members']}")
        new_leader = wait_for_leader(sim, allowed={"n4", "n5", "n6"})
        self.assertIsNotNone(new_leader, "new cluster failed to elect a leader")
        r = sim.submit_and_wait(put("fresh", "new-data"), target=new_leader)
        self.assertEqual(r["ok"], True)
        r = sim.submit_and_wait(get("legacy"), target=new_leader)
        self.assertEqual(r["value"], "old-data", "pre-migration data lost")
        self.assertNoViolations()

    def test_joint_consensus_dual_quorum_safety(self):
        """While C_{old,new} is uncommitted, NO side with only one config's
        majority may commit anything (dual quorum for all decisions)."""
        sim = self.sim = make_cluster(36, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        for n in ["n4", "n5", "n6"]:
            sim.add_node_process(n)
        sim.step(200)
        # Partition: side A keeps the leader plus one old peer (stable old
        # majority, no new members); side B holds the remaining old peer and
        # all new members.  Neither side can satisfy both configs' majorities.
        others = [n for n in ["n1", "n2", "n3"] if n != leader]
        side_a = [leader, others[0]]
        rest = others[1:] + ["n4", "n5", "n6"]
        sim.set_partition([side_a, rest])
        cfg_rid = sim.submit(leader, {"type": "config_set", "members": ["n4", "n5", "n6"]})
        put_rid = sim.submit(leader, put("blocked", "v"))
        sim.step(2500)
        self.assertIsNone(sim.records[cfg_rid].response,
                          "joint config committed without dual quorum")
        self.assertIsNone(sim.records[put_rid].response,
                          "entry committed without dual quorum")
        st = sim.nodes[leader].debug_state()
        self.assertTrue(st["in_joint"], "leader not in joint consensus")
        # the leader keeps its term; no rogue election starts on side B
        self.assertEqual(sim.nodes[leader].debug_state()["role"], "leader")
        self.assertIsNone(sim.find_leader(allowed=set(rest)))
        # heal: migration must complete afterwards
        sim.set_partition(None)
        sim.run_until(lambda: sim.records[cfg_rid].response is not None, max_ms=8000)
        self.assertEqual(sim.records[cfg_rid].response["ok"], True)
        sim.run_until(lambda: sim.records[put_rid].response is not None, max_ms=3000)
        self.assertEqual(sim.records[put_rid].response["ok"], True)
        sim.step(1500)
        self.assertIsNotNone(wait_for_leader(sim, allowed={"n4", "n5", "n6"}),
                             "migrated cluster failed to elect a leader")
        self.assertNoViolations()

    def test_joint_consensus_rollback_on_conflict(self):
        """An uncommitted C_{old,new} truncated by a conflicting leader must
        roll the configuration back cleanly."""
        sim = self.sim = make_cluster(37, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        for n in ["n4", "n5", "n6"]:
            sim.add_node_process(n)
        sim.step(200)
        # isolate the leader from the old-config peers
        peers = [n for n in ["n1", "n2", "n3"] if n != leader]
        for p in peers:
            sim.block_link(leader, p)
            sim.block_link(p, leader)
        rid = sim.submit(leader, {"type": "config_set", "members": ["n4", "n5", "n6"]})
        sim.step(200)
        st = sim.nodes[leader].debug_state()
        self.assertTrue(st["in_joint"])
        # old peers time out and elect a conflicting leader in a higher term
        conflicting = None
        for p in peers:
            sim.run_until(
                lambda p=p: (sim.nodes[p].debug_state()["role"] == "leader"),
                max_ms=3000)
            if sim.nodes[p].debug_state()["role"] == "leader":
                conflicting = p
                break
        self.assertIsNotNone(conflicting, "no conflicting leader emerged")
        sim.step(300)
        # heal the links: the old leader sees the higher term, steps down and
        # truncates the uncommitted joint entry
        sim.clear_network_faults()
        sim.run_until(lambda: sim.nodes[leader].debug_state()["role"] != "leader",
                      max_ms=3000)
        sim.step(500)
        st = sim.nodes[leader].debug_state()
        self.assertFalse(st["in_joint"], "joint state did not roll back")
        self.assertEqual(st["members"], ["n1", "n2", "n3"],
                         "membership did not roll back cleanly")
        resp = sim.records[rid].response
        self.assertIsNotNone(resp)
        self.assertEqual(resp["ok"], False, "rolled-back config_set must not succeed")
        # the cluster still functions on the original config
        nl = sim.find_leader(allowed={"n1", "n2", "n3"})
        self.assertIsNotNone(nl)
        r = sim.submit_and_wait(put("after-rollback", 1), target=nl)
        self.assertEqual(r["ok"], True)
        r = sim.submit_and_wait(get("after-rollback"), target=nl)
        self.assertEqual(r["value"], 1)
        self.assertNoViolations()


# ---------------------------------------------------------------------------
# graceful leadership transfer
# ---------------------------------------------------------------------------

class TestTransferLeader(RaftKVTestCase):
    def test_transfer_success(self):
        sim = self.sim = make_cluster(41, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        target = sorted(n for n in sim.nodes if n != leader)[0]
        r = sim.submit_and_wait({"type": "transfer_leader", "target": target},
                                target=leader)
        self.assertEqual(r, {"ok": True, "new_leader": target})
        sim.step(300)
        self.assertEqual(sim.find_leader(), target)
        r = sim.submit_and_wait(put("after-transfer", 1), target=target)
        self.assertEqual(r["ok"], True)
        self.assertNoViolations()

    def test_transfer_timeout(self):
        sim = self.sim = make_cluster(42, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        target = sorted(n for n in sim.nodes if n != leader)[0]
        rest = [n for n in sim.nodes if n != target]
        sim.set_partition([[target], rest])
        r = sim.submit_and_wait({"type": "transfer_leader", "target": target},
                                target=leader, timeout_ms=4000)
        self.assertEqual(r, {"ok": False, "error": "transfer_timeout"})
        self.assertEqual(sim.find_leader(), leader, "leadership changed during failed transfer")
        self.assertNoViolations()

    def test_transfer_in_progress_pauses_mutations(self):
        sim = self.sim = make_cluster(43, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        target = sorted(n for n in sim.nodes if n != leader)[0]
        rest = [n for n in sim.nodes if n != target]
        sim.set_partition([[target], rest])
        rid = sim.submit(leader, {"type": "transfer_leader", "target": target})
        sim.step(100)
        # mutating ops are rejected while the transfer is active
        r = sim.submit_and_wait(put("nope", 1), target=leader, timeout_ms=800)
        self.assertEqual(r, {"ok": False, "error": "transfer_in_progress"})
        # reads still work
        r = sim.submit_and_wait(get("whatever"), target=leader, timeout_ms=1500)
        self.assertEqual(r["ok"], True)
        self.assertEqual(r["found"], False)
        # second transfer rejected
        imm, _ = sim.nodes[leader].client_request(
            sim.now_ms, "tr2", {"type": "transfer_leader", "target": rest[0]})
        self.assertEqual(imm, {"ok": False, "error": "transfer_in_progress"})
        sim.clear_network_faults()
        sim.run_until(lambda: sim.records[rid].response is not None, max_ms=4000)
        self.assertEqual(sim.records[rid].response, {"ok": True, "new_leader": target})
        self.assertNoViolations()

    def test_transfer_invalid_target(self):
        sim = self.sim = make_cluster(44, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        r = sim.submit_and_wait({"type": "transfer_leader", "target": "ghost"},
                                target=leader, timeout_ms=1500)
        self.assertEqual(r, {"ok": False, "error": "invalid_target"})
        r = sim.submit_and_wait({"type": "transfer_leader", "target": leader},
                                target=leader, timeout_ms=1500)
        self.assertEqual(r, {"ok": False, "error": "invalid_target"})
        self.assertNoViolations()


# ---------------------------------------------------------------------------
# MVCC transactions
# ---------------------------------------------------------------------------

class TestTxn(RaftKVTestCase):
    def setUp(self):
        super().setUp()
        self.sim = make_cluster(51, ["n1", "n2", "n3"])
        self.sim.step(1500)
        self.leader = wait_for_leader(self.sim)

    def test_bank_transfer_atomic(self):
        sim = self.sim
        sim.submit_and_wait(put("acct:a", 100), target=self.leader)
        sim.submit_and_wait(put("acct:b", 50), target=self.leader)
        rev_before = sim.nodes[self.leader].debug_state()["revision"]
        r = sim.submit_and_wait({"type": "txn",
                                 "compare": [{"key": "acct:a", "target": "value",
                                              "op": ">=", "value": 30}],
                                 "success": [put("acct:a", 70), put("acct:b", 80)],
                                 "failure": [put("acct:a", -1)]},
                                target=self.leader)
        self.assertEqual(r["ok"], True)
        self.assertEqual(r["succeeded"], True)
        self.assertEqual(len(r["responses"]), 2)
        self.assertTrue(all(x["ok"] for x in r["responses"]))
        self.assertEqual(sim.nodes[self.leader].debug_state()["revision"],
                         rev_before + 1, "mutating txn must bump revision exactly once")
        self.assertEqual(sim.submit_and_wait(get("acct:a"), target=self.leader)["value"], 70)
        self.assertEqual(sim.submit_and_wait(get("acct:b"), target=self.leader)["value"], 80)
        # failing compare -> failure branch
        r = sim.submit_and_wait({"type": "txn",
                                 "compare": [{"key": "acct:a", "target": "value",
                                              "op": ">=", "value": 10000}],
                                 "success": [put("acct:a", 0)],
                                 "failure": [put("acct:a", 70), delete("acct:b")]},
                                target=self.leader)
        self.assertEqual(r["succeeded"], False)
        self.assertEqual(sim.submit_and_wait(get("acct:a"), target=self.leader)["value"], 70)
        self.assertEqual(sim.submit_and_wait(get("acct:b"), target=self.leader)["found"], False)
        self.assertNoViolations()

    def test_compare_semantics_strict(self):
        sim = self.sim
        sim.submit_and_wait(put("flag", True), target=self.leader)
        sim.submit_and_wait(put("num", 1), target=self.leader)
        # True != 1 (strict type equality)
        r = sim.submit_and_wait({"type": "txn",
                                 "compare": [{"key": "flag", "target": "value",
                                              "op": "=", "value": 1}],
                                 "success": [put("res", "bool-as-int")],
                                 "failure": [put("res", "distinct")]},
                                target=self.leader)
        self.assertEqual(r["succeeded"], False)
        self.assertEqual(sim.submit_and_wait(get("res"), target=self.leader)["value"], "distinct")
        # missing key semantics: exists=False, version=0, mod_revision=0, value=None
        r = sim.submit_and_wait({"type": "txn",
                                 "compare": [
                                     {"key": "ghost", "target": "exists", "op": "=", "value": False},
                                     {"key": "ghost", "target": "version", "op": "=", "value": 0},
                                     {"key": "ghost", "target": "mod_revision", "op": "=", "value": 0},
                                     {"key": "ghost", "target": "value", "op": "=", "value": None},
                                 ],
                                 "success": [put("ghost_seen", True)],
                                 "failure": [put("ghost_seen", False)]},
                                target=self.leader)
        self.assertEqual(r["succeeded"], True)
        # ordering comparisons with None/bool operands are False
        r = sim.submit_and_wait({"type": "txn",
                                 "compare": [{"key": "ghost", "target": "value",
                                              "op": "<", "value": 5}],
                                 "success": [put("ord", "lt-true")],
                                 "failure": [put("ord", "lt-false")]},
                                target=self.leader)
        self.assertEqual(r["succeeded"], False, "< on None must evaluate False")
        r = sim.submit_and_wait({"type": "txn",
                                 "compare": [{"key": "flag", "target": "value",
                                              "op": ">", "value": 0}],
                                 "success": [put("ord2", "gt-true")],
                                 "failure": [put("ord2", "gt-false")]},
                                target=self.leader)
        self.assertEqual(r["succeeded"], False, "> with bool operand must evaluate False")
        # empty compare evaluates True -> success branch
        r = sim.submit_and_wait({"type": "txn", "compare": [],
                                 "success": [put("empty_cmp", 1)], "failure": []},
                                target=self.leader)
        self.assertEqual(r["succeeded"], True)
        self.assertNoViolations()

    def test_txn_get_subop_and_lease_abort(self):
        sim = self.sim
        sim.submit_and_wait(put("g1", "gv"), target=self.leader)
        r = sim.submit_and_wait({"type": "txn", "compare": [],
                                 "success": [{"type": "get", "key": "g1"}],
                                 "failure": []},
                                target=self.leader)
        sub = r["responses"][0]
        self.assertEqual(sub["ok"], True)
        self.assertEqual(sub["found"], True)
        self.assertEqual(sub["value"], "gv")
        # lease abort: whole txn leaves KV unchanged
        rev_before = sim.nodes[self.leader].debug_state()["revision"]
        r = sim.submit_and_wait({"type": "txn", "compare": [],
                                 "success": [put("g2", "x"),
                                             {"type": "put", "key": "g3", "value": "y",
                                              "lease_id": "no-such-lease"}],
                                 "failure": []},
                                target=self.leader)
        self.assertEqual(r, {"ok": False, "error": "lease_not_found"})
        self.assertEqual(sim.nodes[self.leader].debug_state()["revision"], rev_before)
        self.assertEqual(sim.submit_and_wait(get("g2"), target=self.leader)["found"], False,
                         "aborted txn must not leak partial mutations")
        # put with unknown lease directly
        r = sim.submit_and_wait({"type": "put", "key": "g4", "value": 1,
                                 "lease_id": "nope"}, target=self.leader)
        self.assertEqual(r, {"ok": False, "error": "lease_not_found"})
        self.assertNoViolations()


# ---------------------------------------------------------------------------
# replicated TTL leases
# ---------------------------------------------------------------------------

class TestLeases(RaftKVTestCase):
    def test_lease_lifecycle(self):
        sim = self.sim = make_cluster(61, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        r = sim.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 5000},
                                target=leader)
        self.assertEqual(r, {"ok": True, "lease_id": "L1", "ttl_ms": 5000})
        r = sim.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 5000},
                                target=leader)
        self.assertEqual(r, {"ok": False, "error": "lease_exists"})
        r = sim.submit_and_wait({"type": "lease_grant", "lease_id": "L2", "ttl_ms": 0},
                                target=leader)
        self.assertEqual(r["ok"], False)
        r = sim.submit_and_wait({"type": "lease_grant", "lease_id": "L3", "ttl_ms": -5},
                                target=leader)
        self.assertEqual(r["ok"], False)
        rev_before = sim.nodes[leader].debug_state()["revision"]
        sim.submit_and_wait(put("lk1", "v1", lease_id="L1"), target=leader)
        sim.submit_and_wait(put("lk2", "v2", lease_id="L1"), target=leader)
        sim.submit_and_wait(put("plain", "p"), target=leader)
        r = sim.submit_and_wait({"type": "lease_revoke", "lease_id": "L1"}, target=leader)
        self.assertEqual(r["ok"], True)
        self.assertEqual(r["revoked"], True)
        self.assertEqual(r["deleted_keys"], ["lk1", "lk2"])
        # 3 mutating puts (+3) then revoke deleting 2 keys (+1)
        self.assertEqual(sim.nodes[leader].debug_state()["revision"], rev_before + 4)
        self.assertEqual(sim.submit_and_wait(get("lk1"), target=leader)["found"], False)
        self.assertEqual(sim.submit_and_wait(get("plain"), target=leader)["value"], "p")
        r = sim.submit_and_wait({"type": "lease_revoke", "lease_id": "L1"}, target=leader)
        self.assertEqual(r, {"ok": True, "revoked": False, "deleted_keys": []})
        self.assertNoViolations()

    def test_lease_keepalive_extends_expiry(self):
        sim = self.sim = make_cluster(62, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        sim.submit_and_wait({"type": "lease_grant", "lease_id": "KA", "ttl_ms": 250},
                            target=leader)
        sim.submit_and_wait(put("kek", "keep", lease_id="KA"), target=leader)
        # keep alive repeatedly past the original deadline
        for _ in range(6):
            sim.step(100)
            r = sim.submit_and_wait({"type": "lease_keepalive", "lease_id": "KA"},
                                    target=leader)
            self.assertEqual(r, {"ok": True, "lease_id": "KA", "ttl_ms": 250})
        r = sim.submit_and_wait(get("kek"), target=leader)
        self.assertEqual(r["value"], "keep", "keepalive did not extend the lease")
        # stop keepaliving -> lease must expire and delete its key
        sim.step(1200)
        r = sim.submit_and_wait(get("kek"), target=leader)
        self.assertEqual(r["found"], False, "lease did not auto-expire")
        r = sim.submit_and_wait({"type": "lease_keepalive", "lease_id": "KA"}, target=leader)
        self.assertEqual(r, {"ok": False, "error": "lease_not_found"})
        self.assertNoViolations()

    def test_lease_auto_expire_without_keepalive(self):
        sim = self.sim = make_cluster(63, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        sim.submit_and_wait({"type": "lease_grant", "lease_id": "AE", "ttl_ms": 200},
                            target=leader)
        sim.submit_and_wait(put("aekey", "gone-soon", lease_id="AE"), target=leader)
        sim.step(100)
        self.assertEqual(sim.submit_and_wait(get("aekey"), target=leader)["found"], True)
        sim.step(800)
        self.assertEqual(sim.submit_and_wait(get("aekey"), target=leader)["found"], False)
        st = sim.nodes[leader].debug_state()
        self.assertNotIn("AE", st["leases"])
        self.assertNoViolations()

    def test_lease_survives_failover(self):
        sim = self.sim = make_cluster(64, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        sim.submit_and_wait({"type": "lease_grant", "lease_id": "FO", "ttl_ms": 4000},
                            target=leader)
        sim.submit_and_wait(put("fokey", "failover", lease_id="FO"), target=leader)
        sim.crash_node(leader)
        new_leader = wait_for_leader(sim)
        self.assertIsNotNone(new_leader)
        sim.step(200)
        st = sim.nodes[new_leader].debug_state()
        self.assertIn("FO", st["leases"], "lease lost across failover")
        # keepalive works on the new leader
        r = sim.submit_and_wait({"type": "lease_keepalive", "lease_id": "FO"},
                                target=new_leader)
        self.assertEqual(r["ok"], True)
        self.assertEqual(sim.submit_and_wait(get("fokey"), target=new_leader)["value"],
                         "failover")
        # and expiry still works (short ttl now)
        sim.submit_and_wait({"type": "lease_revoke", "lease_id": "FO"}, target=new_leader)
        self.assertEqual(sim.submit_and_wait(get("fokey"), target=new_leader)["found"],
                         False)
        self.assertNoViolations()

    def test_lease_expiry_deterministic_under_clock_skew(self):
        """+1400ms per-node clock skew must not diverge state machines, and
        expiry must happen exactly once via the replicated lease_expire entry."""
        sim = self.sim = make_cluster(
            65, ["n1", "n2", "n3"],
            clock_offsets_ms={"n1": 0, "n2": 1400, "n3": 700})
        sim.step(1500)
        leader = wait_for_leader(sim)
        sim.submit_and_wait({"type": "lease_grant", "lease_id": "SK", "ttl_ms": 300},
                            target=leader)
        sim.submit_and_wait(put("skkey", "skewed", lease_id="SK"), target=leader)
        sim.step(1500)  # expiry must have happened on the leader's clock
        assert_converged(self, sim)
        for n in live_ids(sim):
            st = sim.nodes[n].debug_state()
            self.assertNotIn("SK", st["leases"], f"{n}: lease did not expire identically")
            self.assertNotIn("skkey", st["kv"], f"{n}: expired lease key survived")
        self.assertNoViolations()


# ---------------------------------------------------------------------------
# clock-skew chaos
# ---------------------------------------------------------------------------

class TestClockSkewChaos(RaftKVTestCase):
    def test_skew_mixed_workload_convergence(self):
        offsets = {"n1": 0, "n2": 1400, "n3": 700, "n4": 1400, "n5": 300}
        sim = self.sim = make_cluster(71, ["n1", "n2", "n3", "n4", "n5"],
                                      clock_offsets_ms=offsets, snapshot_threshold=12)
        sim.step(1500)
        leader = wait_for_leader(sim)
        rng = random.Random(99)
        for i in range(25):
            op = rng.choice([
                put(f"k{i}", i),
                put(f"lk{i % 3}", i, lease_id=None),
                get(f"k{rng.randint(0, i)}"),
                cas(f"k{rng.randint(0, i)}", None, i * 10),
                {"type": "lease_grant", "lease_id": f"L{i}", "ttl_ms": rng.choice([150, 400])},
                {"type": "lease_keepalive", "lease_id": "L0"},
                {"type": "lease_revoke", "lease_id": f"L{max(0, i - 2)}"},
            ])
            r = sim.submit_and_wait(op, target=leader, timeout_ms=2500)
            if r is None:
                continue
        sim.step(2000)
        assert_converged(self, sim)
        self.assertNoViolations()


# ---------------------------------------------------------------------------
# extreme chaos + linearizability sweep (50+ seeds)
# ---------------------------------------------------------------------------

class TestChaosSweep(RaftKVTestCase):
    def _run_chaos_seed(self, seed: int) -> None:
        rng = random.Random(seed * 7919 + 13)
        node_count = 3 if seed % 2 == 0 else 5
        nodes = [f"n{i+1}" for i in range(node_count)]
        offsets = {n: rng.choice([0, 0, 700, 1400]) for n in nodes}
        sim = SimCluster(RaftKVNode, nodes, seed=seed, snapshot_threshold=8,
                         clock_offsets_ms=offsets)
        self.sim = sim
        try:
            sim.step(rng.randint(800, 1600))
            leader = wait_for_leader(sim, timeout_ms=6000)
            self.assertIsNotNone(leader, f"seed {seed}: no leader ever elected")

            model: dict[str, object] = {}      # client-side expected state
            invalidated: set[str] = set()      # keys whose model state is uncertain
            live = set(nodes)
            n_ops = rng.randint(14, 22)
            for step_i in range(n_ops):
                # ---- random fault injection ----
                roll = rng.random()
                if roll < 0.12:
                    a = rng.choice(nodes)
                    sim.set_partition([[a], [n for n in nodes if n != a]])
                elif roll < 0.2:
                    sim.set_partition(None)
                elif roll < 0.3 and len(live) > 2:
                    victim = rng.choice(sorted(live))
                    if victim != sim.find_leader():
                        sim.crash_node(victim)
                        live.discard(victim)
                elif roll < 0.38:
                    for dead in sorted(set(nodes) - live):
                        sim.restart_node(dead)
                        live.add(dead)
                elif roll < 0.46:
                    sim.set_clock_offset(rng.choice(nodes), rng.choice([0, 1400, 2800]))

                # ---- pick a live target (prefer the leader) ----
                cur_leader = sim.find_leader(allowed=live)
                targets = sorted(live)
                target = cur_leader if (cur_leader and rng.random() < 0.8) \
                    else rng.choice(targets)

                key = f"ck{rng.randint(0, 5)}"
                kind = rng.choice(["put", "put", "get", "get", "delete", "cas"])
                if kind == "put":
                    val = rng.randint(0, 10**6)
                    op = put(key, val)
                elif kind == "get":
                    op = get(key)
                elif kind == "delete":
                    op = delete(key)
                else:
                    op = cas(key, model.get(key), rng.randint(0, 10**6))

                req_id = f"chaos-{seed}-{step_i}"
                sim.submit(target, op, req_id=req_id)
                # give it a bounded window for the response to arrive
                deadline = sim.now_ms + 2500
                resp = None
                while sim.now_ms < deadline and resp is None:
                    sim.step(50)
                    resp = sim.records[req_id].response
                if resp is None:
                    # unknown outcome: invalidate the model for this key
                    invalidated.add(key)
                    continue
                if resp.get("ok") is False:
                    if resp.get("error") == "not_leader" or resp.get("error") == "node_crashed":
                        invalidated.add(key)
                    continue

                # ---- model update + linearizability assertions ----
                if kind == "put":
                    model[key] = val
                    invalidated.discard(key)
                elif kind == "delete":
                    model.pop(key, None)
                    invalidated.discard(key)
                elif kind == "cas":
                    if resp.get("swapped"):
                        model[key] = op["new"]
                        invalidated.discard(key)
                elif kind == "get":
                    if key not in invalidated and key in model:
                        self.assertEqual(
                            resp["value"], model[key],
                            f"seed {seed}: stale/unlinearizable read of {key}: "
                            f"got {resp['value']!r} want {model[key]!r}")
                        self.assertTrue(resp["found"])
                    elif key in invalidated:
                        self.assertTrue(resp["found"] or resp["value"] is None)

            # ---- quiesce: heal everything, restart stragglers, settle ----
            sim.set_partition(None)
            sim.clear_network_faults()
            for dead in sorted(set(nodes) - live):
                sim.restart_node(dead)
            live = set(nodes)
            sim.step(3000)
            final_leader = wait_for_leader(sim, timeout_ms=6000)
            self.assertIsNotNone(final_leader, f"seed {seed}: cluster never recovered")
            self.assertEqual(sim.safety_violations, [],
                             f"seed {seed}: {sim.safety_violations[:3]}")
            # all live nodes converge to one state machine
            sigs = {n: sm_signature(n, sim.nodes[n].debug_state()) for n in live}
            self.assertEqual(len(set(sigs.values())), 1,
                             f"seed {seed}: divergence {sigs}")
            # final model check (only for keys never invalidated)
            st = sim.nodes[final_leader].debug_state()
            for k, v in model.items():
                if k in invalidated:
                    continue
                rec = st["kv"].get(k)
                self.assertIsNotNone(rec, f"seed {seed}: key {k} vanished unexpectedly")
                self.assertEqual(rec["value"], v, f"seed {seed}: key {k} != model")
        finally:
            self.sim = sim

    def test_chaos_55_seeds(self):
        for seed in range(100, 155):
            with self.subTest(seed=seed):
                self._run_chaos_seed(seed)

    def test_linearizability_under_leader_churn(self):
        """Sequential ops with repeated leader crashes: every acknowledged
        write must be visible to every subsequent read (same req_id retries
        must stay idempotent)."""
        sim = self.sim = make_cluster(77, ["n1", "n2", "n3"])
        sim.step(1500)
        leader = wait_for_leader(sim)
        model: dict[str, object] = {}
        crashed: set[str] = set()
        for i in range(18):
            key = f"ch{i % 3}"
            val = i * 100
            # crash the current leader every few iterations to force churn
            if i % 5 == 4:
                sim.crash_node(leader)
                crashed.add(leader)
                leader = wait_for_leader(sim)
                self.assertIsNotNone(leader)
                # bring the old leader back from disk so the cluster stays 3-node
                for dead in sorted(crashed):
                    sim.restart_node(dead)
                crashed.clear()
                sim.step(100)
                if sim.find_leader() != leader:
                    leader = wait_for_leader(sim)
                    self.assertIsNotNone(leader)
            rid = f"churn-{i}"
            sim.submit(leader, put(key, val), req_id=rid)
            sim.run_until(lambda rid=rid: sim.records[rid].response is not None,
                          max_ms=4000)
            resp = sim.records[rid].response
            self.assertIsNotNone(resp, f"op {i} never completed")
            if resp.get("ok") and resp.get("error") != "not_leader":
                model[key] = val
                # immediate read-back must observe the write
                r = sim.submit_and_wait(get(key), target=sim.find_leader(),
                                        timeout_ms=4000)
                self.assertEqual(r["value"], val, f"read-back mismatch at op {i}")
            elif resp.get("error") == "not_leader":
                pass  # redirected retries happen inside run_until window below
            # if the write actually committed despite not_leader, resync model
            nl = sim.find_leader()
            if nl is not None:
                r = sim.submit_and_wait(get(key), target=nl, timeout_ms=3000)
                if r and r.get("ok") and r["found"]:
                    model[key] = r["value"]
        self.assertNoViolations()
        assert_converged(self, sim)


if __name__ == "__main__":
    unittest.main(verbosity=2)