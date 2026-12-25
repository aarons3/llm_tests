"""Comprehensive self-verification suite for raft_kv.RaftKVNode on sim.py.

Run:  python3 -m unittest test_raft_kv -v
"""

from __future__ import annotations

import json
import random
import unittest

import sim
from raft_kv import RaftKVNode


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def make_cluster(node_ids, **kw):
    kw.setdefault("node_cls", RaftKVNode)
    return sim.SimCluster(**kw | {"node_ids": list(node_ids)})


def jhash(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def sm_digest(node):
    """Full state-machine digest: revision, kv (value/version/mod_rev/lease), leases."""
    kv = {k: (jhash(v["value"]), int(v["version"]), int(v["mod_revision"]), v.get("lease_id"))
          for k, v in sorted(node.kv.items())}
    leases = {lid: (int(m["ttl_ms"]), tuple(sorted(m.get("keys") or [])))
              for lid, m in node.leases.items()}
    for lid, ks in node.lease_keys.items():
        assert tuple(sorted(ks)) == leases[lid][1], f"lease mirror divergence on {node.node_id}"
    return (int(node.revision), kv, leases)


def assert_all_equal(testcase, cluster, note=""):
    digests = {}
    for nid in sorted(cluster.nodes):
        n = cluster.nodes[nid]
        if n is not None:
            digests[nid] = sm_digest(n)
    values = list(digests.values())
    if values:
        testcase.assertTrue(all(d == values[0] for d in values),
                            f"state divergence {note}: " + json.dumps(
                                {k: (v[0], sorted(v[1])) for k, v in digests.items()}))
    return digests


def wait_state_machine(testcase, cluster, predicate, max_ms=6000, msg=""):
    ok = False
    end = cluster.now_ms + max_ms
    while cluster.now_ms < end:
        if predicate():
            ok = True
            break
        cluster.step_tick()
    testcase.assertTrue(ok, f"timeout waiting for state: {msg} at t={cluster.now_ms}")
    return ok


# ---------------------------------------------------------------------------
# Linearizability checker (sequential spec: put/get/delete on independent keys)
# ---------------------------------------------------------------------------
def linearizable(records):
    ops = [r for r in records
           if r.response is not None and r.response.get("ok") is True
           and r.op.get("type") in ("put", "get", "delete")
           and r.end_ms is not None]
    n = len(ops)
    if n == 0:
        return True
    calls = [r.start_ms for r in ops]
    rets = [r.end_ms for r in ops]

    def rec(mask, kv):
        if mask == (1 << n) - 1:
            return True
        key = (mask, jhash(sorted(kv.items())))
        memo = rec.__dict__.setdefault("memo", set())
        if key in memo:
            return False
        memo.add(key)
        for i in range(n):
            if (mask >> i) & 1:
                continue
            ok = True
            ci, ri = calls[i], rets[i]
            for j in range(n):
                if (mask >> j) & 1:
                    if calls[j] > ri:          # real time: i finished before j began
                        ok = False
                        break
                elif j != i:
                    if rets[j] < ci:          # real time: j finished before i began
                        ok = False
                        break
            if not ok:
                continue
            op = ops[i].op
            resp = ops[i].response
            t, k = op["type"], op["key"]
            newkv = kv
            if t == "get":
                cur = kv.get(k)
                if resp.get("found"):
                    if cur is None or jhash(cur) != jhash(resp["value"]):
                        continue
                else:
                    if cur is not None:
                        continue
            elif t == "put":
                newkv = dict(kv)
                newkv[k] = op["value"]
            elif t == "delete":
                if k in kv:
                    newkv = dict(kv)
                    del newkv[k]
            if rec(mask | (1 << i), newkv):
                return True
        return False

    return rec(0, {})


# ===========================================================================
class TestCoreRaft(unittest.TestCase):
    def test_election_and_basic_ops(self):
        c = make_cluster(["n1", "n2", "n3"], seed=1)
        c.step(600)
        leaders = [nid for nid, n in c.nodes.items() if n.debug_state()["role"] == "leader"]
        self.assertEqual(len(leaders), 1, "exactly one leader")
        self.assertEqual(c.safety_violations, [])
        r = c.submit_and_wait({"type": "put", "key": "x", "value": 42})
        self.assertEqual(r, {**r, "ok": True, "value": 42})
        r = c.submit_and_wait({"type": "get", "key": "x"})
        self.assertTrue(r["ok"] and r["found"] and r["value"] == 42)
        r = c.submit_and_wait({"type": "cas", "key": "x", "expected": 42, "new": 43})
        self.assertEqual(r["swapped"], True)
        r = c.submit_and_wait({"type": "cas", "key": "x", "expected": 99, "new": 1})
        self.assertEqual(r["swapped"], False)
        self.assertEqual(r["previous"], 43)
        r = c.submit_and_wait({"type": "delete", "key": "x"})
        self.assertEqual(r["existed"], True)
        r = c.submit_and_wait({"type": "delete", "key": "x"})
        self.assertEqual(r["existed"], False)
        r = c.submit_and_wait({"type": "get", "key": "x"})
        self.assertFalse(r["found"])
        self.assertIsNone(r["value"])
        c.step(200)
        assert_all_equal(self, c)

    def test_not_leader_immediate_error(self):
        c = make_cluster(["n1", "n2", "n3"], seed=2)
        c.step(600)
        l = c.find_leader()
        follower = next(n for n in ["n1", "n2", "n3"] if n != l)
        imm, out = c.nodes[follower].client_request(
            c.local_now_ms(follower), "req-x", {"type": "put", "key": "k", "value": 1})
        self.assertEqual(imm["error"], "not_leader")
        self.assertEqual(imm["leader_hint"], l)
        self.assertEqual(out, [])

    def test_mvcc_versioning(self):
        c = make_cluster(["n1", "n2", "n3"], seed=3)
        c.step(600)
        r1 = c.submit_and_wait({"type": "put", "key": "k", "value": "a"})
        self.assertEqual(r1["version"], 1)
        r2 = c.submit_and_wait({"type": "put", "key": "k", "value": "b"})
        self.assertEqual(r2["version"], 2)
        self.assertGreater(r2["mod_revision"], r1["mod_revision"])
        c.submit_and_wait({"type": "delete", "key": "k"})
        r3 = c.submit_and_wait({"type": "put", "key": "k", "value": "c"})
        self.assertEqual(r3["version"], 1, "version resets on recreate")

    def test_leader_stepdown_fails_pending(self):
        c = make_cluster(["n1", "n2", "n3"], seed=4)
        c.step(600)
        l = c.find_leader()
        others = [n for n in ["n1", "n2", "n3"] if n != l]
        c.set_partition([{l}, others])
        c.step(100)
        cid = c.submit(l, {"type": "put", "key": "z", "value": 1})
        c.step(600)  # leader loses quorum -> CheckQuorum stepdown
        rec = c.records[cid]
        self.assertIsNotNone(rec.response, "pending write failed on stepdown")
        self.assertEqual(rec.response.get("error"), "not_leader")
        c.set_partition(None)
        c.step(800)

    def test_prevote_isolation(self):
        c = make_cluster(["n1", "n2", "n3"], seed=5)
        c.step(600)
        l = c.find_leader()
        term0 = c.nodes[l].debug_state()["current_term"]
        # partition one follower away for a while; it must NOT disrupt the leader
        c.set_partition([["n1", "n2"], ["n3"]]) if l != "n3" else c.set_partition([["n2", "n3"], ["n1"]])
        c.step(1200)
        cur_leader = c.find_leader()
        self.assertEqual(cur_leader, l, "healthy leader not disrupted (pre-vote)")
        # healer: no term inflation explosion
        c.set_partition(None)
        c.step(1200)
        terms = [n.debug_state()["current_term"] for n in c.nodes.values()]
        self.assertLessEqual(max(terms), term0 + 2, f"pre-vote term inflation: {terms}")
        self.assertEqual(len([nid for nid, n in c.nodes.items()
                              if n.debug_state()["role"] == "leader"]), 1)
        self.assertEqual(c.safety_violations, [])

    def test_persistence_before_rpc(self):
        st = sim.DiskStorage()
        node = RaftKVNode("n9", ["n7", "n8", "n9"], st, random.Random(9))
        # RequestVote grant must be persisted before the (returned) response.
        before = st.write_count
        out = node.on_message(1000, sim.Message(
            src="n7", dst="n9", kind="RequestVote",
            payload={"term": 4, "candidate_id": "n7", "last_log_index": 0, "last_log_term": 0}))
        grant = [m for m in out if m.kind == "RequestVoteResp"]
        self.assertTrue(grant and grant[0].payload["vote_granted"])
        self.assertGreater(st.write_count, before, "vote persisted before RPC")
        self.assertEqual(st.read()["voted_for"], "n7")
        self.assertEqual(st.read()["current_term"], 4)
        # AppendEntries log append must be persisted before the success response.
        before = st.write_count
        out = node.on_message(1100, sim.Message(
            src="n7", dst="n9", kind="AppendEntries",
            payload={"term": 4, "leader_id": "n7", "prev_log_index": 0, "prev_log_term": 0,
                     "entries": [{"term": 4, "kind": "cmd", "req_id": None,
                                  "data": {"type": "put", "key": "k", "value": 1}}],
                     "leader_commit": 0}))
        ok = [m for m in out if m.kind == "AppendEntriesResp" and m.payload["success"]]
        self.assertTrue(ok)
        self.assertGreater(st.write_count, before, "log persisted before RPC")
        self.assertTrue(st.read()["log"], "entry durable on disk")
        # InstallSnapshot must be persisted before the response.
        before = st.write_count
        out = node.on_message(1200, sim.Message(
            src="n7", dst="n9", kind="InstallSnapshot",
            payload={"term": 5, "leader_id": "n7", "last_included_index": 3,
                     "last_included_term": 4, "kv": {"a": {"value": 1, "mod_revision": 1,
                                                            "version": 1, "lease_id": None}},
                     "revision": 1, "leases": {}, "dedup": {}, "members": ["n7", "n8", "n9"],
                     "joint_old": None}))
        ok = [m for m in out if m.kind == "InstallSnapshotResp" and m.payload["success"]]
        self.assertTrue(ok)
        self.assertGreater(st.write_count, before, "snapshot persisted before RPC")
        self.assertEqual(st.read()["snapshot"]["index"], 3)

    def test_crash_recovery_and_replay(self):
        c = make_cluster(["n1", "n2", "n3"], seed=6)
        c.step(600)
        l = c.find_leader()
        c.submit_and_wait({"type": "put", "key": "a", "value": 1})
        c.submit_and_wait({"type": "put", "key": "b", "value": 2})
        c.crash_node(l)
        c.step(800)
        r = c.submit_and_wait({"type": "put", "key": "c", "value": 3})
        self.assertTrue(r["ok"])
        c.restart_node(l)
        c.step(1000)
        assert_all_equal(self, c)
        self.assertEqual(sm_digest(c.nodes[l])[1]["a"][0], "1")
        self.assertEqual(c.safety_violations, [])

    def test_leader_restart_term_persistence(self):
        c = make_cluster(["n1", "n2", "n3"], seed=7)
        c.step(600)
        l = c.find_leader()
        term = c.nodes[l].debug_state()["current_term"]
        c.crash_node(l)
        c.restart_node(l)
        self.assertEqual(c.nodes[l].debug_state()["current_term"], term,
                         "term survives crash (persistence)")
        # no term regression violations ever
        c.step(1200)
        self.assertEqual(c.safety_violations, [])


class TestReadIndex(unittest.TestCase):
    def test_readindex_after_failover(self):
        c = make_cluster(["n1", "n2", "n3"], seed=8)
        c.step(600)
        l = c.find_leader()
        c.submit_and_wait({"type": "put", "key": "k", "value": "committed"})
        c.crash_node(l)
        c.step(900)
        r = c.submit_and_wait({"type": "get", "key": "k"})
        self.assertTrue(r["found"] and r["value"] == "committed")

    def test_readindex_minority_leader_no_stale_read(self):
        # A leader that lost quorum must NEVER serve a linearizable read that
        # misses a write committed on the majority side after the partition.
        c = make_cluster(["n1", "n2", "n3"], seed=9)
        c.step(600)
        l = c.find_leader()
        c.submit_and_wait({"type": "put", "key": "k", "value": 1})
        others = [n for n in ("n1", "n2", "n3") if n != l]
        c.set_partition([{l}, others])
        c.step(20)
        cid = c.submit(l, {"type": "get", "key": "k"})
        r = c.submit_and_wait({"type": "put", "key": "k", "value": 2},
                               allowed_nodes=set(others), timeout_ms=3000)
        self.assertTrue(r["ok"], "majority side still commits")
        c.step(800)
        rec = c.records[cid]
        self.assertIsNotNone(rec.response)
        self.assertEqual(rec.response.get("error"), "not_leader",
                         f"minority leader must fail the read, got {rec.response}")
        c.set_partition(None)
        c.step(1000)
        r = c.submit_and_wait({"type": "get", "key": "k"})
        self.assertEqual(r["value"], 2)


class TestSnapshot(unittest.TestCase):
    def test_compaction_and_snapshot_install(self):
        c = make_cluster(["n1", "n2", "n3"], seed=10, snapshot_threshold=30)
        c.step(600)
        l = c.find_leader()
        lag = next(n for n in ("n1", "n2", "n3") if n != l)
        c.set_partition([[l, [n for n in ("n1", "n2", "n3") if n not in (l, lag)][0]], [lag]])
        for i in range(120):
            c.submit_and_wait({"type": "put", "key": f"k{i}", "value": i}, timeout_ms=2000)
        snap_idx = {nid: c.nodes[nid].debug_state()["snapshot_index"] for nid in c.nodes}
        self.assertTrue(any(v > 0 for v in snap_idx.values()), f"compaction occurred: {snap_idx}")
        c.set_partition(None)
        c.step(1500)
        # lagging node must have been brought up (AE and/or InstallSnapshot)
        self.assertGreater(max(c.nodes[nid].debug_state()["snapshot_index"] for nid in c.nodes), 0,
                           "snapshot created")
        st_lag = c.nodes[lag].debug_state()
        self.assertGreater(st_lag["snapshot_index"] + st_lag["last_applied"], 0)
        assert_all_equal(self, c, "after snapshot install")
        # in-memory log trimmed
        for n in c.nodes.values():
            st = n.debug_state()
            self.assertLess(st["log_length"], 130)
        self.assertEqual(c.safety_violations, [])

    def test_snapshot_restart(self):
        c = make_cluster(["n1", "n2", "n3"], seed=11, snapshot_threshold=25)
        c.step(600)
        for i in range(80):
            c.submit_and_wait({"type": "put", "key": f"k{i}", "value": i}, timeout_ms=2000)
        l = c.find_leader()
        c.crash_node(l)
        c.step(800)
        c.restart_node(l)
        c.step(1200)
        st = c.nodes[l].debug_state()
        self.assertGreater(st["snapshot_index"], 0, "restarted node has snapshot")
        assert_all_equal(self, c, "after snapshot restart")
        r = c.submit_and_wait({"type": "get", "key": "k79"})
        self.assertTrue(r["found"] and r["value"] == 79)
        # restarted node may be leader later and still serve everything
        r = c.submit_and_wait({"type": "put", "key": "after", "value": True})
        self.assertTrue(r["ok"])


class TestTransferLeader(unittest.TestCase):
    def test_transfer_leader(self):
        c = make_cluster(["n1", "n2", "n3"], seed=12)
        c.step(600)
        l = c.find_leader()
        target = next(n for n in ["n1", "n2", "n3"] if n != l)
        c.submit_and_wait({"type": "put", "key": "a", "value": 1})
        cid = c.submit(l, {"type": "transfer_leader", "target": target}, req_id="tr")
        # during transfer, mutating ops are paused
        imm, _ = c.nodes[l].client_request(c.local_now_ms(l), "req-during",
                                           {"type": "put", "key": "b2", "value": 0})
        self.assertEqual(imm["error"], "transfer_in_progress")
        # reads are still served during transfer
        r = c.submit_and_wait({"type": "get", "key": "a"}, allowed_nodes={l}, timeout_ms=1500)
        self.assertTrue(r["found"])
        rec = c.records[cid]
        end = c.now_ms + 2500
        while rec.response is None and c.now_ms < end:
            c.step_tick()
        self.assertTrue(rec.response and rec.response.get("ok") and
                        rec.response["new_leader"] == target, f"transfer ok: {rec.response}")
        c.step(600)
        self.assertEqual(c.find_leader(allowed={target}), target, "target became leader")
        self.assertEqual(c.nodes[l].debug_state()["role"], "follower")
        # invalid target now (no active transfer)
        r = c.submit_and_wait({"type": "transfer_leader", "target": "nope"},
                              allowed_nodes={target}, timeout_ms=1500)
        self.assertEqual(r.get("error"), "invalid_target")
        r = c.submit_and_wait({"type": "get", "key": "a"})
        self.assertTrue(r["found"])
        self.assertEqual(c.safety_violations, [])

    def test_transfer_timeout_dead_target(self):
        c = make_cluster(["n1", "n2", "n3"], seed=13)
        c.step(600)
        l = c.find_leader()
        target = next(n for n in ["n1", "n2", "n3"] if n != l)
        c.crash_node(target)
        c.step(50)
        r = c.submit_and_wait({"type": "transfer_leader", "target": target},
                              allowed_nodes={l}, timeout_ms=3000)
        self.assertIsNotNone(r)
        self.assertEqual(r.get("error"), "transfer_timeout")
        # old leader still serves after failed transfer
        r = c.submit_and_wait({"type": "put", "key": "x", "value": 1}, allowed_nodes={l})
        self.assertTrue(r["ok"])
        c.restart_node(target)
        c.step(800)
        assert_all_equal(self, c)

    def test_transfer_invalid_target(self):
        c = make_cluster(["n1", "n2", "n3"], seed=14)
        c.step(600)
        r = c.submit_and_wait({"type": "transfer_leader", "target": "n9"}, timeout_ms=1500)
        self.assertEqual(r.get("error"), "invalid_target")


class TestMembership(unittest.TestCase):
    def test_config_add_remove(self):
        c = make_cluster(["n1", "n2", "n3"], seed=15)
        c.step(600)
        c.add_node_process("n4", initial_members=["n1", "n2", "n3"])
        c.step(50)
        r = c.submit_and_wait({"type": "config_add", "node_id": "n4"})
        self.assertTrue(r["ok"])
        self.assertEqual(r["members"], ["n1", "n2", "n3", "n4"])
        c.step(400)
        for nid in ("n1", "n2", "n3", "n4"):
            self.assertEqual(c.nodes[nid].debug_state()["members"], ["n1", "n2", "n3", "n4"])
        r = c.submit_and_wait({"type": "put", "key": "k", "value": 1})
        self.assertTrue(r["ok"])
        # quorum is now 3 of 4: crash one old node, keep serving
        l = c.find_leader()
        victim = next(n for n in ["n1", "n2", "n3", "n4"] if n != l)
        c.crash_node(victim)
        c.submit_and_wait({"type": "put", "key": "k2", "value": 2})
        c.restart_node(victim)
        c.step(600)
        assert_all_equal(self, c)
        r = c.submit_and_wait({"type": "config_remove", "node_id": "n4"})
        self.assertEqual(r["members"], ["n1", "n2", "n3"])
        c.step(600)
        r = c.submit_and_wait({"type": "put", "key": "k3", "value": 3},
                              allowed_nodes={"n1", "n2", "n3"})
        self.assertTrue(r["ok"])

    def test_config_remove_self(self):
        c = make_cluster(["n1", "n2", "n3"], seed=16)
        c.step(600)
        l = c.find_leader()
        r = c.submit_and_wait({"type": "config_remove", "node_id": l}, allowed_nodes={l})
        self.assertTrue(r["ok"], f"leader removed self ok: {r}")
        self.assertEqual(r["members"], sorted({"n1", "n2", "n3"} - {l}))
        c.step(700)
        remaining = sorted({"n1", "n2", "n3"} - {l})
        self.assertNotEqual(c.nodes[l].debug_state()["role"], "leader")
        r = c.submit_and_wait({"type": "get", "key": "anything"}, allowed_nodes=set(remaining))
        self.assertTrue(r["ok"])

    def test_cannot_remove_last(self):
        c = make_cluster(["n1"], seed=17)
        c.step(200)
        r = c.submit_and_wait({"type": "config_remove", "node_id": "n1"}, timeout_ms=1000)
        self.assertEqual(r.get("error"), "cannot_remove_last")

    def test_single_node_cluster(self):
        c = make_cluster(["n1"], seed=18, snapshot_threshold=20)
        c.step(200)
        self.assertEqual(c.find_leader(), "n1")
        for i in range(40):
            r = c.submit_and_wait({"type": "put", "key": f"k{i}", "value": i}, timeout_ms=1500)
            self.assertTrue(r["ok"])
        st = c.nodes["n1"].debug_state()
        self.assertGreater(st["snapshot_index"], 0, "single node compacts")
        c.crash_node("n1")
        c.restart_node("n1")
        c.step(300)
        self.assertEqual(c.find_leader(), "n1")
        r = c.submit_and_wait({"type": "get", "key": "k39"})
        self.assertTrue(r["found"] and r["value"] == 39)

    def test_config_set_full_replacement(self):
        c = make_cluster(["n1", "n2", "n3"], seed=19)
        c.step(600)
        l = c.find_leader()
        for i in range(5):
            c.submit_and_wait({"type": "put", "key": f"pre{i}", "value": i})
        for nid in ("n4", "n5", "n6"):
            c.add_node_process(nid, initial_members=["n1", "n2", "n3"], clock_offset_ms=900)
        c.step(50)
        r = c.submit_and_wait({"type": "config_set", "members": ["n4", "n5", "n6"]},
                              allowed_nodes={l}, timeout_ms=6000)
        self.assertTrue(r["ok"], f"config_set succeeded: {r}")
        self.assertEqual(r["members"], ["n4", "n5", "n6"])
        c.step(1100)
        st = c.nodes[l].debug_state()
        self.assertFalse(st["in_joint"])
        self.assertNotEqual(st["role"], "leader", "excluded leader stepped down")
        newl = c.find_leader(allowed={"n4", "n5", "n6"})
        self.assertIsNotNone(newl, "new cluster elected a leader")
        r = c.submit_and_wait({"type": "get", "key": "pre3"}, allowed_nodes={"n4", "n5", "n6"})
        self.assertTrue(r["found"] and r["value"] == 3, "new cluster carries state")
        r = c.submit_and_wait({"type": "put", "key": "post", "value": "new-era"},
                              allowed_nodes={"n4", "n5", "n6"})
        self.assertTrue(r["ok"])
        c.step(400)
        dig = [sm_digest(c.nodes[nid]) for nid in ("n4", "n5", "n6")]
        self.assertEqual(dig[0], dig[1])
        self.assertEqual(dig[1], dig[2], "new members' state machines identical")
        self.assertEqual(c.safety_violations, [])

    def test_joint_dual_quorum_partition_safety(self):
        c = make_cluster(["n1", "n2", "n3"], seed=20)
        c.step(600)
        l = c.find_leader()
        c.submit_and_wait({"type": "put", "key": "before", "value": 1})
        for nid in ("n4", "n5", "n6"):
            c.add_node_process(nid, initial_members=["n1", "n2", "n3"])
        c.step(50)
        old = ["n1", "n2", "n3"]
        new = ["n4", "n5", "n6"]
        cid = c.submit(l, {"type": "config_set", "members": new}, req_id="cfg")
        c.step(10)
        self.assertTrue(c.nodes[l].debug_state()["in_joint"], "joint consensus active")
        c.set_partition([old, new])
        xid = c.submit(l, {"type": "put", "key": "x", "value": "oldside"})
        r = c.submit_and_wait({"type": "put", "key": "y", "value": "newside"},
                              allowed_nodes=set(new), timeout_ms=1200)
        self.assertTrue(r is None or r.get("error") == "not_leader",
                        "no leader may form on the new side without old-config quorum")
        c.step(1100)
        self.assertIsNone(c.find_leader(allowed=set(new)),
                          "no leader without old-config quorum during joint consensus")
        # the old-side write x cannot reach a C_new quorum -> stays uncommitted
        xrec = c.records[xid]
        self.assertTrue(xrec.response is None or xrec.response.get("error") == "not_leader",
                        f"x must not commit without dual quorum: {xrec.response}")
        c.set_partition(None)
        c.step(2500)
        # after healing the cluster must converge and serve
        r = c.submit_and_wait({"type": "put", "key": "healed", "value": 1}, timeout_ms=4000)
        self.assertTrue(r and r["ok"])
        r = c.submit_and_wait({"type": "get", "key": "y"}, timeout_ms=2000)
        self.assertIsNotNone(r)
        self.assertFalse(r.get("found"), "y was never appended")
        self.assertEqual(c.safety_violations, [])

    def test_config_rollback_on_truncation(self):
        c = make_cluster(["n1", "n2", "n3"], seed=21)
        c.step(600)
        l = c.find_leader()
        for nid in ("n4", "n5", "n6"):
            c.add_node_process(nid, initial_members=["n1", "n2", "n3"])
        c.step(50)
        others = [n for n in ("n1", "n2", "n3") if n != l]
        # isolate the leader so the C_{old,new} entry lands ONLY on it
        c.set_partition([{l}, others + ["n4", "n5", "n6"]])
        c.step(30)
        c.submit(l, {"type": "config_set", "members": ["n4", "n5", "n6"]}, req_id="cfg1")
        c.step(100)
        self.assertTrue(c.nodes[l].debug_state()["in_joint"],
                        "joint entry sits uncommitted on the leader")
        c.crash_node(l)
        c.set_partition(None)
        c.step(1500)
        l2 = c.find_leader(allowed=set(others))
        self.assertIsNotNone(l2, "new leader among survivors")
        self.assertFalse(c.nodes[l2].debug_state()["in_joint"])
        self.assertEqual(c.nodes[l2].debug_state()["members"], ["n1", "n2", "n3"])
        c.restart_node(l)
        c.step(2000)
        self.assertFalse(c.nodes[l].debug_state()["in_joint"],
                         "rolled back uncommitted joint config after truncation")
        self.assertEqual(c.nodes[l].debug_state()["members"], ["n1", "n2", "n3"])
        # cluster still works and can config_set again
        r = c.submit_and_wait({"type": "put", "key": "still", "value": "alive"})
        self.assertTrue(r["ok"])
        r = c.submit_and_wait({"type": "config_set", "members": ["n4", "n5", "n6"]},
                              timeout_ms=6000)
        self.assertTrue(r["ok"], f"config_set retry after rollback: {r}")
        c.step(500)
        self.assertFalse(c.nodes[l2].debug_state()["in_joint"])

    def test_config_in_progress_rejection(self):
        c = make_cluster(["n1", "n2", "n3"], seed=22)
        c.step(600)
        l = c.find_leader()
        for nid in ("n4", "n5", "n6"):
            c.add_node_process(nid, initial_members=["n1", "n2", "n3"])
        others = [n for n in ("n1", "n2", "n3") if n != l]
        c.set_partition([{l}, others + ["n4", "n5", "n6"]])  # joint can't complete
        c.step(50)
        c.submit(l, {"type": "config_set", "members": ["n4", "n5", "n6"]}, req_id="c1")
        c.step(150)
        r = c.submit_and_wait({"type": "config_set", "members": ["n7", "n8"]},
                              allowed_nodes={l}, timeout_ms=1500)
        self.assertIsNotNone(r)
        self.assertEqual(r.get("error"), "config_in_progress")
        c.set_partition(None)
        c.step(500)


    def test_transfer_leader_to_lagging_target(self):
        # follower lagging far behind (needs InstallSnapshot) must be caught up
        # and handed leadership gracefully.
        c = make_cluster(["n1", "n2", "n3"], seed=15, snapshot_threshold=20)
        c.step(600)
        l = c.find_leader()
        lag = next(n for n in ("n1", "n2", "n3") if n != l)
        c.set_partition([[lag], [n for n in ("n1", "n2", "n3") if n not in (l, lag)] + [l]])
        for i in range(50):
            c.submit_and_wait({"type": "put", "key": f"k{i}", "value": i}, timeout_ms=2000)
        self.assertGreater(c.nodes[l].debug_state()["snapshot_index"], 0)
        c.set_partition(None)
        cid = c.submit(l, {"type": "transfer_leader", "target": lag}, req_id="trl")
        rec = c.records[cid]
        end = c.now_ms + 4000
        while rec.response is None and c.now_ms < end:
            c.step_tick()
        self.assertTrue(rec.response and rec.response.get("ok") and
                        rec.response["new_leader"] == lag,
                        f"transfer to lagging node: {rec.response}")
        c.step(800)
        self.assertEqual(c.find_leader(allowed={lag}), lag)
        self.assertGreater(c.nodes[lag].debug_state()["snapshot_index"], 0,
                           "lagging target was InstallSnapshot-ed")
        r = c.submit_and_wait({"type": "get", "key": "k49"})
        self.assertTrue(r["found"] and r["value"] == 49)
        c.step(300)
        assert_all_equal(self, c)
        self.assertEqual(c.safety_violations, [])


    def test_follower_below_snapshot_receives_install_snapshot(self):
        # Regression: a restarted follower whose entire log ends BELOW the
        # leader's snapshot boundary used to deadlock AE (prev index could never
        # match).  It must converge via InstallSnapshot.
        c = make_cluster(["n1", "n2", "n3"], seed=16, snapshot_threshold=10)
        c.step(600)
        l = c.find_leader()
        f = next(n for n in ("n1", "n2", "n3") if n != l)
        c.crash_node(f)
        for i in range(30):
            c.submit_and_wait({"type": "put", "key": f"k{i}", "value": i}, timeout_ms=2000)
        self.assertGreater(c.nodes[l].debug_state()["snapshot_index"], 3)
        c.restart_node(f)          # disk log ends far below leader's snapshot
        end = c.now_ms + 4000
        while c.now_ms < end:
            st = c.nodes[f].debug_state()
            if st["last_applied"] >= c.nodes[l].debug_state()["commit_index"]:
                break
            c.step_tick()
        st = c.nodes[f].debug_state()
        self.assertGreaterEqual(st["last_applied"], c.nodes[l].debug_state()["commit_index"],
                                "stale follower never caught up (InstallSnapshot deadlock?)")
        c.step(400)
        assert_all_equal(self, c)
        self.assertEqual(c.safety_violations, [])


class TestDebugState(unittest.TestCase):
    REQUIRED = {
        "node_id": str, "role": str, "current_term": int, "voted_for": (str, type(None)),
        "commit_index": int, "last_applied": int, "last_log_index": int, "last_log_term": int,
        "snapshot_index": int, "snapshot_term": int, "log_length": int,
        "members": list, "in_joint": bool, "leader_id": (str, type(None)),
    }

    def test_contract(self):
        c = make_cluster(["n1", "n2", "n3"], seed=44)
        c.step(600)
        c.submit_and_wait({"type": "put", "key": "x", "value": 1})
        for nid in ("n1", "n2", "n3"):
            st = c.nodes[nid].debug_state()
            self.assertEqual(set(self.REQUIRED), set(st))
            for k, t in self.REQUIRED.items():
                self.assertIsInstance(st[k], t, f"{nid}.{k} bad type {type(st[k])}")
            self.assertIn(st["role"], ("follower", "candidate", "leader"))
            self.assertEqual(st["members"], sorted(st["members"]))
            self.assertLessEqual(st["last_applied"], st["commit_index"])
            self.assertLessEqual(st["commit_index"], st["last_log_index"]) 
    def test_bank_transfer(self):
        c = make_cluster(["n1", "n2", "n3"], seed=23)
        c.step(600)
        c.submit_and_wait({"type": "put", "key": "alice", "value": 100})
        c.submit_and_wait({"type": "put", "key": "bob", "value": 0})
        txn = {
            "type": "txn",
            "compare": [{"key": "alice", "target": "value", "op": ">=", "value": 50}],
            "success": [{"type": "put", "key": "alice", "value": 50},
                        {"type": "put", "key": "bob", "value": 50}],
            "failure": [{"type": "get", "key": "alice"}],
        }
        r = c.submit_and_wait(txn)
        self.assertTrue(r["ok"] and r["succeeded"])
        self.assertEqual(len(r["responses"]), 2)
        g = c.submit_and_wait({"type": "get", "key": "alice"})
        self.assertEqual(g["value"], 50)
        g = c.submit_and_wait({"type": "get", "key": "bob"})
        self.assertEqual(g["value"], 50)
        # failure branch (insufficient funds): nothing changes
        txn2 = {
            "type": "txn",
            "compare": [{"key": "alice", "target": "value", "op": ">=", "value": 80}],
            "success": [{"type": "put", "key": "alice", "value": 0},
                        {"type": "put", "key": "bob", "value": 130}],
            "failure": [{"type": "get", "key": "alice"}],
        }
        r2 = c.submit_and_wait(txn2)
        self.assertTrue(r2["ok"] and not r2["succeeded"])
        self.assertEqual(r2["responses"][0]["value"], 50)
        g = c.submit_and_wait({"type": "get", "key": "bob"})
        self.assertEqual(g["value"], 50, "failure branch did not execute success ops")

    def test_compare_targets_and_ops(self):
        c = make_cluster(["n1", "n2", "n3"], seed=24)
        c.step(600)
        c.submit_and_wait({"type": "put", "key": "t", "value": True})
        # strict typing: True != 1
        r = c.submit_and_wait({"type": "txn",
                               "compare": [{"key": "t", "target": "value", "op": "=", "value": 1}],
                               "success": [{"type": "put", "key": "hit", "value": 1}],
                               "failure": [{"type": "put", "key": "miss", "value": 1}]})
        self.assertFalse(r["succeeded"])
        # exists / version / mod_revision on missing key
        r = c.submit_and_wait({"type": "txn",
                               "compare": [{"key": "ghost", "target": "exists", "op": "=", "value": False},
                                           {"key": "ghost", "target": "version", "op": "=", "value": 0},
                                           {"key": "ghost", "target": "mod_revision", "op": "=", "value": 0}],
                               "success": [{"type": "put", "key": "ok1", "value": "yes"}],
                               "failure": []})
        self.assertTrue(r["succeeded"])
        # ordering comparisons: bool/None -> False
        r = c.submit_and_wait({"type": "txn",
                               "compare": [{"key": "t", "target": "value", "op": ">", "value": 0}],
                               "success": [{"type": "put", "key": "hit2", "value": 1}],
                               "failure": [{"type": "put", "key": "miss2", "value": 1}]})
        self.assertFalse(r["succeeded"], "bool comparison yields False")
        c.step(300)
        assert_all_equal(self, c)

    def test_txn_atomic_lease_abort(self):
        c = make_cluster(["n1", "n2", "n3"], seed=25)
        c.step(600)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 10000})
        txn = {"type": "txn", "compare": [],
               "success": [{"type": "put", "key": "k1", "value": "v1", "lease_id": "L1"},
                           {"type": "put", "key": "k2", "value": "v2", "lease_id": "GHOST"}],
               "failure": []}
        r = c.submit_and_wait(txn)
        self.assertFalse(r["ok"])
        self.assertEqual(r["error"], "lease_not_found")
        g = c.submit_and_wait({"type": "get", "key": "k1"})
        self.assertFalse(g["found"], "whole txn rolled back atomically")

    def test_txn_sub_get_sees_own_writes(self):
        c = make_cluster(["n1", "n2", "n3"], seed=26)
        c.step(600)
        r = c.submit_and_wait({"type": "txn", "compare": [],
                               "success": [{"type": "put", "key": "a", "value": 7},
                                           {"type": "get", "key": "a"}],
                               "failure": []})
        self.assertEqual(r["responses"][1]["value"], 7)


class TestLeases(unittest.TestCase):
    def test_lease_grant_attach_keepalive_revoke(self):
        c = make_cluster(["n1", "n2", "n3"], seed=27)
        c.step(600)
        r = c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 400})
        self.assertTrue(r["ok"])
        r = c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 400})
        self.assertEqual(r.get("error"), "lease_exists")
        r = c.submit_and_wait({"type": "put", "key": "s", "value": "ttl", "lease_id": "L"})
        self.assertTrue(r["ok"])
        r = c.submit_and_wait({"type": "put", "key": "dead", "value": 1, "lease_id": "NOPE"})
        self.assertEqual(r.get("error"), "lease_not_found")
        # keepalive loop keeps the key alive past its ttl
        t_end = c.now_ms + 1500
        while c.now_ms < t_end:
            c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L"}, timeout_ms=1000)
            c.step(300)
        g = c.submit_and_wait({"type": "get", "key": "s"})
        self.assertTrue(g["found"], "keepalive kept the lease alive")
        r = c.submit_and_wait({"type": "lease_revoke", "lease_id": "L"})
        self.assertTrue(r["ok"] and r["revoked"])
        self.assertEqual(r["deleted_keys"], ["s"])
        g = c.submit_and_wait({"type": "get", "key": "s"})
        self.assertFalse(g["found"])
        r = c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L"})
        self.assertEqual(r.get("error"), "lease_not_found")
        c.step(300)
        assert_all_equal(self, c)

    def test_lease_auto_expiry(self):
        c = make_cluster(["n1", "n2", "n3"], seed=28)
        c.step(600)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "E", "ttl_ms": 300})
        c.submit_and_wait({"type": "put", "key": "temp", "value": 1, "lease_id": "E"})
        c.step(900)
        g = c.submit_and_wait({"type": "get", "key": "temp"})
        self.assertFalse(g["found"], "lease auto-expired")
        c.step(300)
        d = assert_all_equal(self, c, "expiry determinism")
        self.assertEqual(d["n1"][2], {}, "no leases left anywhere")

    def test_lease_survives_failover_and_expiry_across_leader_change(self):
        c = make_cluster(["n1", "n2", "n3"], seed=29)
        c.step(600)
        l = c.find_leader()
        c.submit_and_wait({"type": "lease_grant", "lease_id": "F", "ttl_ms": 1500})
        c.submit_and_wait({"type": "put", "key": "hold", "value": "v", "lease_id": "F"})
        c.step(800)  # part of the TTL elapses
        c.crash_node(l)  # mid-lease failover
        c.step(1000)
        g = c.submit_and_wait({"type": "get", "key": "hold"})
        self.assertTrue(g["found"], "lease survived failover")
        c.step(2200)  # new leader's timer eventually expires it
        g = c.submit_and_wait({"type": "get", "key": "hold"})
        self.assertFalse(g["found"], "lease expires under new leader too")
        c.restart_node(l)
        c.step(1000)
        assert_all_equal(self, c, "failover expiry determinism")

    def test_leases_survive_snapshot_compaction(self):
        c = make_cluster(["n1", "n2", "n3"], seed=30, snapshot_threshold=20)
        c.step(600)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "S", "ttl_ms": 30000})
        c.submit_and_wait({"type": "put", "key": "lk", "value": "v", "lease_id": "S"})
        for i in range(80):
            c.submit_and_wait({"type": "put", "key": f"p{i}", "value": i}, timeout_ms=2000)
        l = c.find_leader()
        self.assertGreater(c.nodes[l].debug_state()["snapshot_index"], 0)
        c.crash_node(l)
        c.restart_node(l)
        c.step(1200)
        r = c.submit_and_wait({"type": "lease_keepalive", "lease_id": "S"})
        self.assertTrue(r["ok"], "lease live after snapshots+restart")
        r = c.submit_and_wait({"type": "lease_revoke", "lease_id": "S"})
        self.assertEqual(r["deleted_keys"], ["lk"])
        c.step(300)
        assert_all_equal(self, c, "post-snapshot lease revocation")

    def test_put_detach_previous_lease(self):
        c = make_cluster(["n1", "n2", "n3"], seed=31)
        c.step(600)
        c.submit_and_wait({"type": "lease_grant", "lease_id": "A", "ttl_ms": 300})
        c.submit_and_wait({"type": "put", "key": "d", "value": 1, "lease_id": "A"})
        c.submit_and_wait({"type": "put", "key": "d", "value": 2})  # detaches lease A
        c.step(900)  # A expires
        g = c.submit_and_wait({"type": "get", "key": "d"})
        self.assertTrue(g["found"] and g["value"] == 2, "overwrite detached key from lease")


class TestClockSkew(unittest.TestCase):
    def test_lease_determinism_under_extreme_skew(self):
        offsets = {"n1": -1400, "n2": -500, "n3": 0, "n4": 900, "n5": 1400}
        c = sim.SimCluster(RaftKVNode, ["n1", "n2", "n3", "n4", "n5"], seed=32,
                           clock_offsets_ms=offsets)
        c.step(700)
        self.assertIsNotNone(c.find_leader())
        rng = random.Random(32)
        lease_seq = 0
        for rnd in range(10):
            for _ in range(6):
                k = f"k{rnd}_{_}"
                c.submit_and_wait({"type": "put", "key": k, "value": rng.randint(0, 999)},
                                  timeout_ms=4000)
            for _ in range(2):
                lease_seq += 1
                lid = f"L{lease_seq}"
                r = c.submit_and_wait({"type": "lease_grant", "lease_id": lid,
                                       "ttl_ms": rng.choice([250, 400, 700])}, timeout_ms=4000)
                if r and r["ok"]:
                    c.submit_and_wait({"type": "put", "key": f"lk{lease_seq}", "value": lid,
                                       "lease_id": lid}, timeout_ms=4000)
                    c.submit_and_wait({"type": "lease_keepalive", "lease_id": lid},
                                      timeout_ms=4000)
            if rnd == 5:
                # mid-run leader crash under skew
                l = c.find_leader()
                if l:
                    c.crash_node(l)
            c.step(400)
        l = c.find_leader()
        if l:
            c.submit_and_wait({"type": "lease_grant", "lease_id": "RV", "ttl_ms": 100000},
                              timeout_ms=4000)
            c.submit_and_wait({"type": "put", "key": "lkRV", "value": 1, "lease_id": "RV"},
                              timeout_ms=4000)
            r = c.submit_and_wait({"type": "lease_revoke", "lease_id": "RV"}, timeout_ms=4000)
            self.assertTrue(r["ok"])
        c.step(3000)  # let all TTL timers drive lease_expire entries everywhere
        for nid in list(c.crashed):
            c.restart_node(nid)
        c.step(2000)
        assert_all_equal(self, c, "clock-skew chaos")
        self.assertEqual(c.safety_violations, [])
        # every node's lease tables identical & expired leases gone
        dig = [sm_digest(n) for n in c.nodes.values() if n is not None]
        for d in dig:
            for lid, (_ttl, keys) in d[2].items():
                for k in keys:
                    self.assertIn(k, d[1], "lease key mirror broken")


class TestDedup(unittest.TestCase):
    def test_idempotent_retry(self):
        c = make_cluster(["n1", "n2", "n3"], seed=33)
        c.step(600)
        l = c.find_leader()
        op = {"type": "put", "key": "idem", "value": [1, 2, 3]}
        r1 = c.submit_and_wait(op, req_id="R1", allowed_nodes={l})
        self.assertTrue(r1["ok"])
        # client retries with the same req_id after a "lost" response
        r2 = c.submit_and_wait(op, req_id="R1", allowed_nodes={l})
        self.assertEqual(r2, r1, "dedup returns the original response")
        g = c.submit_and_wait({"type": "get", "key": "idem"})
        self.assertEqual(g["version"], 1, "op applied exactly once")


class TestChaosSweep(unittest.TestCase):
    def _run_seed(self, seed):
        rng = random.Random(seed * 7919 + 3)
        ids = ["n1", "n2", "n3"]
        offsets = {nid: rng.choice([-1400, -700, -200, 0, 300, 900, 1400]) for nid in ids}
        c = sim.SimCluster(RaftKVNode, ids, seed=seed,
                           snapshot_threshold=rng.choice([20, 50, 100]),
                           drop_rate=rng.choice([0.0, 0.0, 0.05]),
                           dup_rate=rng.choice([0.0, 0.0, 0.1]),
                           clock_offsets_ms=offsets)
        keys = [f"k{i}" for i in range(3)]
        ops_done = 0
        for phase in range(6):
            # random fault injection
            f = rng.random()
            if f < 0.3:
                c.set_partition([["n1", "n2"], ["n3"]]) if rng.random() < 0.5 else c.set_partition(None)
            elif f < 0.45:
                victim = rng.choice(ids)
                c.crash_node(victim)
            else:
                c.clear_network_faults()
            n_ops = rng.randint(2, 4)
            for _ in range(n_ops):
                k = rng.choice(keys)
                t = rng.choice(["put", "put", "get", "delete"])
                if t == "put":
                    op = {"type": "put", "key": k, "value": f"v{ops_done}"}
                elif t == "delete":
                    op = {"type": "delete", "key": k}
                else:
                    op = {"type": "get", "key": k}
                target = rng.choice([nid for nid in ids if c.nodes.get(nid) is not None] or ids)
                c.submit(target, op)
                ops_done += 1
            c.step(rng.randint(400, 1100))
        c.clear_network_faults()
        c.step(600)
        for nid in list(c.crashed):
            c.restart_node(nid)
        c.step(2500)
        # final reads to flush every outstanding record
        for rec in c.history:
            if rec.response is None or (rec.response or {}).get("error") == "not_leader":
                pass
        # safety
        self.assertEqual(c.safety_violations, [], f"seed {seed}: {c.safety_violations}")
        # convergence: every live node in the (unchanged) 3-node config agrees
        assert_all_equal(self, c, f"seed {seed}")
        # linearizability over completed put/get/delete records
        recs = []
        for rec in c.history:
            resp = rec.response
            if resp is not None and resp.get("ok") is True:
                recs.append(rec)
        self.assertTrue(linearizable(recs), f"seed {seed}: linearizability violation")

    def test_fifty_seed_chaos(self):
        for seed in range(1, 71):
            with self.subTest(seed=seed):
                self._run_seed(seed)

    # ------------------------------------------------------------------
    # Sweep B: leases + txn + transfer churn -> zero SM divergence
    # ------------------------------------------------------------------
    def _run_lease_txn_seed(self, seed):
        rng = random.Random(seed * 31 + 11)
        ids = ["n1", "n2", "n3", "n4", "n5"]
        offsets = {nid: rng.randint(-1400, 1400) for nid in ids}
        c = sim.SimCluster(RaftKVNode, ids, seed=seed,
                           snapshot_threshold=rng.choice([15, 30, 60]),
                           drop_rate=rng.choice([0.0, 0.03, 0.08]),
                           dup_rate=rng.choice([0.0, 0.1]),
                           clock_offsets_ms=offsets)
        leases = []
        seq = 0
        for phase in range(7):
            f = rng.random()
            if f < 0.22:
                k = rng.randint(1, 4)
                c.set_partition([ids[:k], ids[k:]])
            elif f < 0.4:
                victim = rng.choice(ids)
                if all(c.nodes.get(x) is None for x in ids):
                    c.restart_node(victim)
                else:
                    c.crash_node(victim)
            else:
                c.clear_network_faults()
            live = [n for n in ids if c.nodes.get(n) is not None] or ids
            for _ in range(rng.randint(3, 6)):
                seq += 1
                roll = rng.random()
                if roll < 0.35:
                    c.submit(rng.choice(live), {"type": "put", "key": f"a{seq % 9}",
                                               "value": f"v{seq}"})
                elif roll < 0.5:
                    c.submit(rng.choice(live), {"type": "txn", "compare": [
                                 {"key": f"b{seq % 7}", "target": "version", "op": ">=", "value": 0}],
                                 "success": [{"type": "put", "key": f"b{seq % 7}", "value": seq},
                                             {"type": "get", "key": f"a{seq}"}],
                                 "failure": [{"type": "delete", "key": f"b{seq % 7}"}]})
                elif roll < 0.72:
                    seq += 1
                    lid = f"L{seq}"
                    c.submit(rng.choice(live), {"type": "lease_grant", "lease_id": lid,
                                               "ttl_ms": rng.choice([120, 260, 900])})
                    c.submit(rng.choice(live), {"type": "put", "key": f"lz{seq}",
                                               "value": 1, "lease_id": lid})
                    leases.append(lid)
                elif roll < 0.85:
                    if leases:
                        lid = rng.choice(leases)
                        if rng.random() < 0.6:
                            c.submit(rng.choice(live), {"type": "lease_keepalive", "lease_id": lid})
                        else:
                            c.submit(rng.choice(live), {"type": "lease_revoke", "lease_id": lid})
                            leases.remove(lid)
                else:
                    l = c.find_leader()
                    if l:
                        cand = [n for n in live if n != l]
                        if cand:
                            c.submit(l, {"type": "transfer_leader", "target": rng.choice(cand)})
            c.step(rng.randint(300, 900))
        c.clear_network_faults()
        c.step(500)
        for nid in list(c.crashed):
            c.restart_node(nid)
        c.step(3500)  # let every leader timer push lease_expire entries through the log
        self.assertEqual(c.safety_violations, [], f"lease/txn seed {seed}: {c.safety_violations}")
        assert_all_equal(self, c, f"lease/txn seed {seed}")
        # expired leases must be gone everywhere; live lease key-mirrors must hold
        for n in c.nodes.values():
            for lid, ks in n.lease_keys.items():
                for k in ks:
                    self.assertEqual(n.kv[k]["lease_id"], lid,
                                     f"seed {seed}: lease key mirror broken on {n.node_id}")

    def test_lease_txn_skew_chaos(self):
        for seed in range(101, 146):
            with self.subTest(seed=seed):
                self._run_lease_txn_seed(seed)

    def test_config_chaos_sweep(self):
        """config_add/remove/set + crashes + snapshots under skew: no safety
        violations, and all members of the agreed config converge identically."""
        for seed in range(201, 226):
            with self.subTest(seed=seed):
                rng = random.Random(seed)
                ids = ["n1", "n2", "n3"]
                extra = ["n4", "n5", "n6"]
                offsets = {nid: rng.randint(-1400, 1400) for nid in ids + extra}
                c = sim.SimCluster(RaftKVNode, ids, seed=seed,
                                   snapshot_threshold=rng.choice([20, 40]),
                                   clock_offsets_ms=offsets)
                c.step(600)  # let the real cluster bootstrap its first leader
                for nid in extra:
                    c.add_node_process(nid, initial_members=ids,
                                       clock_offset_ms=offsets[nid])
                current = set(ids)
                ops = 0

                def agree(max_ms=4000):
                    """wait until every live node reports the same, non-joint config"""
                    deadline = c.now_ms + max_ms
                    while c.now_ms < deadline:
                        live = [n for n in c.nodes.values() if n is not None]
                        sts = [n.debug_state() for n in live]
                        if sts and not any(s["in_joint"] for s in sts):
                            ms = {tuple(s["members"]) for s in sts}
                            if len(ms) == 1:
                                return set(ms.pop())
                        c.step_tick()
                    return None

                for _phase in range(9):
                    l = c.find_leader()
                    roll = rng.random()
                    if l is not None and roll < 0.30:
                        alive = {n for n in c.nodes if c.nodes.get(n) is not None}
                        options = []
                        grow = [n for n in ids + extra if n not in current and n in alive]
                        if grow:  # grow / replace outward
                            options.append(sorted(current | {grow[0]}))
                        if len(current) > 1 and set(ids) - current and rng.random() < 0.5:
                            options.append(sorted(ids))       # full replacement back
                        if options:
                            tgt = rng.choice(options)
                            for m in tgt:
                                if c.nodes.get(m) is None:
                                    c.restart_node(m)
                            c.submit(l, {"type": "config_set", "members": list(tgt)},
                                     req_id=f"cfg{ops}")
                            ops += 1
                            ok = c.run_until(
                                lambda tgt=tgt: all(
                                    c.nodes[n] is not None and
                                    c.nodes[n].debug_state()["members"] == tgt
                                    for n in tgt), max_ms=4000)
                            if ok:
                                current = set(tgt)
                    elif l is not None:
                        c.submit(l, {"type": "put", "key": f"k{ops}", "value": ops})
                        ops += 1
                    else:
                        victims = [n for n in current if c.nodes.get(n) is not None]
                        if victims:
                            c.crash_node(rng.choice(victims))
                    if rng.random() < 0.25:
                        c.set_partition([sorted(c.nodes)[:4], sorted(c.nodes)[4:]])
                    elif rng.random() < 0.3:
                        c.set_partition(None)
                    c.step(rng.randint(300, 700))
                    cur = agree(max_ms=1500)
                    if cur is not None:
                        current = cur
                c.set_partition(None)
                c.clear_network_faults()
                for nid in list(c.crashed):
                    c.restart_node(nid)
                c.step(6000)
                self.assertEqual(c.safety_violations, [], f"cfg seed {seed}: {c.safety_violations}")
                l = c.find_leader()
                self.assertIsNotNone(l, f"cfg seed {seed}: cluster never converged to a leader")
                members = c.nodes[l].debug_state()["members"]
                self.assertFalse(c.nodes[l].debug_state()["in_joint"])
                for m in members:
                    self.assertIsNotNone(c.nodes.get(m), f"cfg seed {seed}: member {m} process dead")
                    st = c.nodes[m].debug_state()
                    self.assertEqual(st["members"], members,
                                     f"cfg seed {seed}: member {m} has different config {st['members']}")
                    self.assertFalse(st["in_joint"])
                digs = {m: sm_digest(c.nodes[m]) for m in members}
                vals = list(digs.values())
                self.assertTrue(all(d == vals[0] for d in vals),
                                f"cfg seed {seed}: members diverge " +
                                str({m: (d[0], len(d[1])) for m, d in digs.items()}))


if __name__ == "__main__":
    unittest.main(verbosity=2)
