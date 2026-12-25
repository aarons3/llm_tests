#!/usr/bin/env python3
"""Hidden automated grader for Benchmark #2: Deterministic Raft + MVCC KV (v2.2).

60 tests across 4 tiers:
  - Tier 1: Core Consensus & KV State Machine (9 tests)
  - Tier 2: Adversarial Protocol, Pre-Vote, Transfer, Joint Consensus, MVCC Txn & Leases (22 tests)
  - Tier 3: Deterministic Chaos, Clock Skew, Bank-Txn & 50-Seed Safety Sweep (18 tests)
  - Tier 4: Scale, Multi-Gen Cluster Replacement & Extreme Skew Stress (11 tests)

Usage:
    python benchmarks/raft_sim/grader.py --json <run_dir>
    python benchmarks/raft_sim/grader.py <run_dir_1> [<run_dir_2> ...]
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import random
import sys
import time
import traceback
import unittest
from pathlib import Path
from typing import Any

# Always import the unmodified reference simulator from starter/
STARTER_DIR = Path(__file__).resolve().parent / "starter"
if str(STARTER_DIR) not in sys.path:
    sys.path.insert(0, str(STARTER_DIR))
import sim  # noqa: E402


# ---------------------------------------------------------------------------
# Exact Backtracking Linearizability Checker (Wing & Gong style)
# ---------------------------------------------------------------------------

def _apply_kv_model(state: tuple[tuple[str, Any], ...], op: dict[str, Any]) -> tuple[tuple[tuple[str, Any], ...], dict[str, Any]]:
    d = dict(state)
    t = op["type"]
    k = op["key"]
    if t == "get":
        if k in d:
            return state, {"ok": True, "found": True, "value": d[k]}
        return state, {"ok": True, "found": False, "value": None}
    if t == "put":
        d[k] = op["value"]
        return tuple(sorted(d.items())), {"ok": True, "value": op["value"]}
    if t == "delete":
        existed = k in d
        if existed:
            del d[k]
        return tuple(sorted(d.items())), {"ok": True, "existed": existed}
    if t == "cas":
        prev = d.get(k, None)
        if prev == op["expected"] and type(prev) is type(op["expected"]):
            d[k] = op["new"]
            return tuple(sorted(d.items())), {"ok": True, "swapped": True, "previous": prev}
        return state, {"ok": True, "swapped": False, "previous": prev}
    raise ValueError(f"Unsupported model op: {t}")


def _resp_matches(actual: dict[str, Any], expected: dict[str, Any]) -> bool:
    for k, v in expected.items():
        if k not in actual:
            return False
        av = actual[k]
        if av != v or type(av) is not type(v):
            return False
    return True


def check_linearizable(records: list[sim.ClientRecord], max_steps: int = 200_000) -> tuple[bool, str]:
    """Check whether completed KV operations in `records` admit a linearizable history.

    Handles:
      - Completed successful ops (`response["ok"] is True`)
      - Uncertain/in-flight ops (`response is None` or `error == "not_leader"`):
        Note: for write ops that timed out / got not_leader after possible replication,
        we track completed ops strictly; if a write timed out (response is None),
        it MAY optionally have taken effect once between start_ms and infinity.
      - Deduplicates repeated client retries with the same `req_id` (keeping earliest start_ms
        and the successful completion).
    """
    # Group by req_id for KV ops only
    kv_types = {"get", "put", "delete", "cas"}
    by_req: dict[str, list[sim.ClientRecord]] = {}
    for r in records:
        if r.op.get("type") not in kv_types:
            continue
        by_req.setdefault(r.req_id, []).append(r)

    completed: list[tuple[int, int, dict[str, Any], dict[str, Any], str]] = []
    uncertain_writes: list[tuple[int, dict[str, Any], str]] = []

    for req_id, recs in by_req.items():
        start_ms = min(r.start_ms for r in recs)
        ok_recs = [r for r in recs if r.response is not None and r.response.get("ok") is True]
        if ok_recs:
            # Verify all ok responses for same req_id agree (dedup invariant!)
            first_resp = ok_recs[0].response
            for other in ok_recs[1:]:
                if other.response != first_resp:
                    return False, f"Inconsistent duplicate req_id {req_id} responses: {first_resp} vs {other.response}"
            end_ms = max(r.end_ms for r in ok_recs if r.end_ms is not None)
            completed.append((start_ms, end_ms, ok_recs[0].op, first_resp, req_id))
        else:
            # No ok response: if mutating op was ever sent to a node that didn't immediately reject,
            # it might have committed silently (optional linearization point).
            op = recs[0].op
            if op["type"] in ("put", "delete", "cas"):
                if any(r.response is None or (r.end_ms is not None and r.end_ms > r.start_ms) for r in recs):
                    uncertain_writes.append((start_ms, op, req_id))

    if not completed:
        return True, "empty"

    # Sort completed ops by end_ms for tight pruning
    completed.sort(key=lambda x: (x[1], x[0]))
    n_comp = len(completed)
    n_unc = len(uncertain_writes)
    full_comp_mask = (1 << n_comp) - 1

    steps = [0]
    visited: set[tuple[int, int, tuple[tuple[str, Any], ...]]] = set()

    def dfs(comp_mask: int, unc_mask: int, state: tuple[tuple[str, Any], ...]) -> bool:
        if comp_mask == full_comp_mask:
            return True
        steps[0] += 1
        if steps[0] > max_steps:
            return False
        memo_key = (comp_mask, unc_mask, state)
        if memo_key in visited:
            return False
        visited.add(memo_key)

        # Minimum end_ms among all remaining unlinearized completed ops
        min_end = None
        for i in range(n_comp):
            if not (comp_mask & (1 << i)):
                min_end = completed[i][1]
                break  # completed is sorted by end_ms!
        assert min_end is not None

        # Candidate completed ops: any unlinearized op whose start_ms <= min_end
        for i in range(n_comp):
            if comp_mask & (1 << i):
                continue
            s_ms, e_ms, op, resp, _ = completed[i]
            if s_ms <= min_end:
                new_state, exp_resp = _apply_kv_model(state, op)
                if _resp_matches(resp, exp_resp):
                    if dfs(comp_mask | (1 << i), unc_mask, new_state):
                        return True

        # Optional uncertain writes whose start_ms <= min_end (tried only if needed!)
        for j in range(n_unc):
            if unc_mask & (1 << j):
                continue
            s_ms, op, _ = uncertain_writes[j]
            if s_ms <= min_end:
                new_state, _ = _apply_kv_model(state, op)
                if new_state != state:
                    if dfs(comp_mask, unc_mask | (1 << j), new_state):
                        return True
        return False

    ok = dfs(0, 0, ())
    if not ok:
        if steps[0] > max_steps:
            return False, f"Linearizability search exceeded step budget ({max_steps}) on {n_comp} ops"
        return False, f"History is NOT linearizable ({n_comp} completed ops, {n_unc} uncertain writes)"
    return True, f"linearizable ({n_comp} ops)"


def _load_raft_module(target_dir: Path):
    mod_path = target_dir / "raft_kv.py"
    if not mod_path.is_file():
        raise FileNotFoundError(f"raft_kv.py not found in {target_dir}")
    # Ensure starter sim.py is the ONLY `sim` module imported
    sys.modules["sim"] = sim
    for m in list(sys.modules):
        if m == "raft_kv":
            del sys.modules[m]
    tstr = str(target_dir.resolve())
    if tstr in sys.path:
        sys.path.remove(tstr)
    sys.path.insert(0, tstr)
    importlib.invalidate_caches()
    mod = importlib.import_module("raft_kv")
    if not hasattr(mod, "RaftKVNode"):
        raise AttributeError("raft_kv.py must export RaftKVNode")
    return mod


def _build_test_suite(mod: Any) -> tuple[unittest.TestSuite, dict[str, str]]:
    RaftKVNode = mod.RaftKVNode

    class BaseRaftTest(unittest.TestCase):
        def make_cluster(
            self,
            n: int = 3,
            seed: int = 42,
            drop_rate: float = 0.0,
            dup_rate: float = 0.0,
            snapshot_threshold: int = 50,
            min_delay_ms: int = 5,
            max_delay_ms: int = 25,
            clock_offsets_ms: dict[str, int] | None = None,
        ) -> sim.SimCluster:
            ids = [f"n{i}" for i in range(1, n + 1)]
            return sim.SimCluster(
                node_cls=RaftKVNode,
                node_ids=ids,
                seed=seed,
                drop_rate=drop_rate,
                dup_rate=dup_rate,
                snapshot_threshold=snapshot_threshold,
                min_delay_ms=min_delay_ms,
                max_delay_ms=max_delay_ms,
                clock_offsets_ms=clock_offsets_ms,
            )

        def assertResp(self, actual: dict[str, Any] | None, expected: dict[str, Any], msg: str = "") -> None:
            self.assertIsNotNone(actual, msg or f"Expected response {expected}, got None")
            assert actual is not None
            for k, v in expected.items():
                self.assertIn(k, actual, msg or f"Missing key {k!r} in {actual}")
                self.assertEqual(actual[k], v, msg or f"Key {k!r}: {actual[k]!r} != {v!r} in {actual}")
                self.assertIs(type(actual[k]), type(v), msg or f"Type mismatch on {k!r}: {type(actual[k])} vs {type(v)}")

        def assertNoSafetyViolations(self, c: sim.SimCluster) -> None:
            self.assertEqual(c.safety_violations, [], f"Safety violations: {c.safety_violations[:5]}")

        def wait_leader(self, c: sim.SimCluster, max_ms: int = 5000, allowed: set[str] | None = None) -> str:
            ok = c.run_until(lambda: c.find_leader(allowed=allowed) is not None, max_ms=max_ms)
            self.assertTrue(ok, f"No leader elected within {max_ms}ms")
            leader = c.find_leader(allowed=allowed)
            self.assertIsNotNone(leader)
            assert leader is not None
            return leader

        def assertLinearizable(self, c: sim.SimCluster) -> None:
            self.assertNoSafetyViolations(c)
            ok, msg = check_linearizable(c.history)
            self.assertTrue(ok, msg)

        def _rand_op(self, rng: random.Random, keys: list[str]) -> dict[str, Any]:
            k = rng.choice(keys)
            kind = rng.choice(["put", "get", "cas", "delete", "put", "cas"])
            if kind == "put":
                return {"type": "put", "key": k, "value": rng.randint(1, 3)}
            if kind == "get":
                return {"type": "get", "key": k}
            if kind == "delete":
                return {"type": "delete", "key": k}
            return {"type": "cas", "key": k, "expected": rng.choice([None, 1, 2, 3]), "new": rng.randint(1, 3)}

        def _run_chaos(
            self,
            seed: int,
            n_nodes: int = 5,
            rounds: int = 25,
            drop_rate: float = 0.0,
            dup_rate: float = 0.0,
            snapshot_threshold: int = 15,
            do_partitions: bool = False,
            do_asymmetric: bool = False,
            do_crashes: bool = False,
            concurrent_burst: int = 1,
            retry_prob: float = 0.2,
        ) -> sim.SimCluster:
            rng = random.Random(seed)
            c = self.make_cluster(
                n_nodes,
                seed=seed + 777,
                drop_rate=drop_rate,
                dup_rate=dup_rate,
                snapshot_threshold=snapshot_threshold,
            )
            self.wait_leader(c, max_ms=5000)
            keys = ["a", "b"]
            sent_mut_reqs: list[tuple[str, dict[str, Any]]] = []
            success_count = 0

            for rd in range(rounds):
                if do_partitions and rd % 6 == 2:
                    all_ids = sorted(c.nodes)
                    rng.shuffle(all_ids)
                    split = n_nodes // 2
                    c.set_partition([all_ids[:split], all_ids[split:]])
                elif do_partitions and rd % 6 == 4:
                    c.set_partition(None)

                if do_asymmetric and rd % 5 == 1:
                    u, v = rng.sample(sorted(c.nodes), 2)
                    c.block_link(u, v)
                elif do_asymmetric and rd % 5 == 3:
                    c.clear_network_faults()
                    c.drop_rate = drop_rate
                    c.dup_rate = dup_rate

                if do_crashes and rd % 5 == 2:
                    alive = [n for n in sorted(c.nodes) if n not in c.crashed]
                    if len(alive) > (n_nodes // 2) + 1:
                        victim = c.find_leader() if rng.random() < 0.6 else rng.choice(alive)
                        if victim and victim in alive:
                            c.crash_node(victim)
                elif do_crashes and rd % 5 == 4:
                    for nid in list(c.crashed):
                        c.restart_node(nid)

                if concurrent_burst > 1:
                    leader = c.find_leader()
                    if leader is not None:
                        rids = []
                        for _ in range(concurrent_burst):
                            op = self._rand_op(rng, keys)
                            rid = c.submit(leader, op)
                            rids.append(rid)
                        c.step(rng.randint(100, 350))
                        for rid in rids:
                            rec = c.records[rid]
                            if rec.response and rec.response.get("ok"):
                                success_count += 1
                else:
                    if sent_mut_reqs and rng.random() < retry_prob:
                        rid, op = rng.choice(sent_mut_reqs)
                        r = c.submit_and_wait(op, req_id=rid, timeout_ms=2500)
                    else:
                        op = self._rand_op(rng, keys)
                        rid = f"chaos-{seed}-{rd}"
                        r = c.submit_and_wait(op, req_id=rid, timeout_ms=2500)
                        if op["type"] != "get":
                            sent_mut_reqs.append((rid, op))
                    if r and r.get("ok"):
                        success_count += 1

            c.clear_network_faults()
            for nid in list(c.crashed):
                c.restart_node(nid)
            self.wait_leader(c, max_ms=6000)
            r_end = c.submit_and_wait({"type": "put", "key": "a", "value": 999}, timeout_ms=5000)
            self.assertTrue(r_end and r_end["ok"], "Cluster failed to recover after chaos")
            r_chk = c.submit_and_wait({"type": "get", "key": "a"}, timeout_ms=5000)
            self.assertResp(r_chk, {"ok": True, "found": True, "value": 999})
            self.assertGreater(success_count, 0, "Zero ops succeeded during chaos")
            self.assertLinearizable(c)
            return c

    # ==================================================================
    # TIER 1: Core Consensus & KV State Machine (9 tests)
    # ==================================================================
    class Tier1Core(BaseRaftTest):
        def test_01_election_and_debug_state_contract(self) -> None:
            c = self.make_cluster(3, seed=101)
            leader = self.wait_leader(c, max_ms=3000)
            st = c.nodes[leader].debug_state()
            for req_key in (
                "node_id", "role", "current_term", "voted_for", "commit_index",
                "last_applied", "last_log_index", "last_log_term",
                "snapshot_index", "snapshot_term", "log_length", "members", "in_joint", "leader_id",
            ):
                self.assertIn(req_key, st, f"Missing debug_state key: {req_key}")
            self.assertEqual(st["role"], "leader")
            self.assertEqual(st["members"], ["n1", "n2", "n3"])
            self.assertGreaterEqual(st["current_term"], 1)
            self.assertNoSafetyViolations(c)

        def test_02_five_node_election_and_stability(self) -> None:
            c = self.make_cluster(5, seed=102)
            l1 = self.wait_leader(c, max_ms=4000)
            t1 = c.nodes[l1].debug_state()["current_term"]
            c.step(1500)
            l2 = c.find_leader()
            self.assertEqual(l1, l2, "Healthy 5-node cluster should keep stable leader")
            self.assertEqual(c.nodes[l2].debug_state()["current_term"], t1)
            self.assertNoSafetyViolations(c)

        def test_03_put_get_delete_cas_semantics(self) -> None:
            c = self.make_cluster(3, seed=103)
            self.wait_leader(c)
            r = c.submit_and_wait({"type": "get", "key": "k1"})
            self.assertResp(r, {"ok": True, "found": False, "value": None})
            r = c.submit_and_wait({"type": "put", "key": "k1", "value": "v1"})
            self.assertResp(r, {"ok": True, "value": "v1"})
            r = c.submit_and_wait({"type": "get", "key": "k1"})
            self.assertResp(r, {"ok": True, "found": True, "value": "v1"})
            # CAS mismatch
            r = c.submit_and_wait({"type": "cas", "key": "k1", "expected": "wrong", "new": "v2"})
            self.assertResp(r, {"ok": True, "swapped": False, "previous": "v1"})
            # CAS match
            r = c.submit_and_wait({"type": "cas", "key": "k1", "expected": "v1", "new": "v2"})
            self.assertResp(r, {"ok": True, "swapped": True, "previous": "v1"})
            # Delete existing and non-existing
            r = c.submit_and_wait({"type": "delete", "key": "k1"})
            self.assertResp(r, {"ok": True, "existed": True})
            r = c.submit_and_wait({"type": "delete", "key": "k1"})
            self.assertResp(r, {"ok": True, "existed": False})
            # CAS on missing key with expected=None succeeds
            r = c.submit_and_wait({"type": "cas", "key": "k1", "expected": None, "new": 42})
            self.assertResp(r, {"ok": True, "swapped": True, "previous": None})
            self.assertLinearizable(c)

        def test_04_follower_redirect_and_leader_hint(self) -> None:
            c = self.make_cluster(3, seed=104)
            leader = self.wait_leader(c)
            c.step(300)  # let heartbeats inform followers of leader_id
            follower = [n for n in c.nodes if n != leader][0]
            r = c.submit_and_wait({"type": "put", "key": "x", "value": 1}, target=follower, follow_redirects=False)
            self.assertIsNotNone(r)
            assert r is not None
            self.assertFalse(r["ok"])
            self.assertEqual(r["error"], "not_leader")
            self.assertEqual(r["leader_hint"], leader)

        def test_05_client_req_id_idempotency(self) -> None:
            c = self.make_cluster(3, seed=105)
            self.wait_leader(c)
            c.submit_and_wait({"type": "put", "key": "cnt", "value": 1})
            # CAS 1 -> 2 with req_id="dup-cas"
            r1 = c.submit_and_wait({"type": "cas", "key": "cnt", "expected": 1, "new": 2}, req_id="dup-cas")
            self.assertResp(r1, {"ok": True, "swapped": True, "previous": 1})
            # Retrying the exact same req_id MUST return the cached original result (swapped=True, previous=1),
            # NOT re-execute CAS against current value 2!
            r2 = c.submit_and_wait({"type": "cas", "key": "cnt", "expected": 1, "new": 2}, req_id="dup-cas")
            self.assertResp(r2, {"ok": True, "swapped": True, "previous": 1})
            self.assertEqual(r2, r1)
            # Also test across leader failover
            leader = c.find_leader()
            assert leader is not None
            c.crash_node(leader)
            self.wait_leader(c)
            r3 = c.submit_and_wait({"type": "cas", "key": "cnt", "expected": 1, "new": 2}, req_id="dup-cas")
            self.assertResp(r3, {"ok": True, "swapped": True, "previous": 1})
            self.assertEqual(r3, r1)
            self.assertLinearizable(c)

        def test_06_leader_crash_failover_preserves_committed_data(self) -> None:
            c = self.make_cluster(3, seed=106)
            l1 = self.wait_leader(c)
            for i in range(10):
                r = c.submit_and_wait({"type": "put", "key": f"k{i}", "value": i})
                self.assertTrue(r and r["ok"])
            c.crash_node(l1)
            l2 = self.wait_leader(c, max_ms=4000)
            self.assertNotEqual(l1, l2)
            for i in range(10):
                r = c.submit_and_wait({"type": "get", "key": f"k{i}"})
                self.assertResp(r, {"ok": True, "found": True, "value": i})
            self.assertLinearizable(c)

        def test_07_disk_persistence_and_term_monotonicity_on_restart(self) -> None:
            c = self.make_cluster(3, seed=107)
            l1 = self.wait_leader(c)
            self.assertGreater(c.storages[l1].write_count, 0, "Leader must persist state to DiskStorage")
            c.submit_and_wait({"type": "put", "key": "persist", "value": "yes"})
            c.step(300)
            # Crash all 3 nodes and restart them!
            for nid in list(c.nodes):
                c.crash_node(nid)
            for nid in list(c.nodes):
                c.restart_node(nid)
            self.wait_leader(c, max_ms=4000)
            r = c.submit_and_wait({"type": "get", "key": "persist"})
            self.assertResp(r, {"ok": True, "found": True, "value": "yes"})
            self.assertLinearizable(c)

        def test_08_minority_partition_halts_majority_continues(self) -> None:
            c = self.make_cluster(3, seed=108)
            l1 = self.wait_leader(c)
            c.submit_and_wait({"type": "put", "key": "a", "value": 1})
            others = [n for n in c.nodes if n != l1]
            c.set_partition([[l1], others])
            # Majority elects a new leader and commits
            l2 = self.wait_leader(c, max_ms=4000, allowed=set(others))
            self.assertIn(l2, others)
            r_maj = c.submit_and_wait({"type": "put", "key": "a", "value": 2}, target=l2, allowed_nodes=set(others))
            self.assertResp(r_maj, {"ok": True, "value": 2})
            # Minority leader cannot commit a write
            r_min = c.submit_and_wait(
                {"type": "put", "key": "a", "value": 999},
                target=l1,
                timeout_ms=1000,
                follow_redirects=False,
            )
            self.assertTrue(r_min is None or r_min.get("ok") is False, f"Minority leader committed write! {r_min}")
            # Heal partition -> old leader steps down and converges to value 2
            c.set_partition(None)
            c.step(1000)
            r_get = c.submit_and_wait({"type": "get", "key": "a"})
            self.assertResp(r_get, {"ok": True, "found": True, "value": 2})
            self.assertLinearizable(c)

        def test_09_divergent_uncommitted_log_reconciliation(self) -> None:
            c = self.make_cluster(5, seed=109)
            l1 = self.wait_leader(c)
            c.submit_and_wait({"type": "put", "key": "x", "value": "base"})
            c.step(300)
            others = [n for n in c.nodes if n != l1]
            minority = [l1, others[0]]
            majority = others[1:]
            c.set_partition([minority, majority])
            # Submit 5 writes to minority leader (will stay uncommitted in minority logs)
            for i in range(5):
                c.submit(l1, {"type": "put", "key": "x", "value": f"stale-{i}"})
            c.step(400)
            # Majority commits 5 different writes
            l2 = self.wait_leader(c, max_ms=4000, allowed=set(majority))
            for i in range(5):
                r = c.submit_and_wait({"type": "put", "key": "x", "value": f"good-{i}"}, target=l2, allowed_nodes=set(majority))
                self.assertTrue(r and r["ok"])
            # Heal partition and crash majority leader to ensure healed minority nodes have truncated stale logs
            c.set_partition(None)
            c.step(1500)
            r = c.submit_and_wait({"type": "get", "key": "x"})
            self.assertResp(r, {"ok": True, "found": True, "value": "good-4"})
            self.assertNoSafetyViolations(c)

    # ==================================================================
    # TIER 2: Adversarial Protocol & Safety Invariants (11 tests)
    # ==================================================================
    class Tier2Adversarial(BaseRaftTest):
        def test_10_stale_leader_linearizable_read_prevented(self) -> None:
            """Partitioned old leader MUST NOT return stale value on get()!"""
            c = self.make_cluster(3, seed=201)
            l1 = self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "secret", "value": "OLD"})["ok"])
            c.step(200)

            others = [n for n in c.nodes if n != l1]
            c.set_partition([[l1], others])
            l2 = self.wait_leader(c, max_ms=4000, allowed=set(others))
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "secret", "value": "NEW"}, target=l2, allowed_nodes=set(others))["ok"])

            # Now issue GET directly to the partitioned stale leader l1!
            r_stale = c.submit_and_wait(
                {"type": "get", "key": "secret"},
                target=l1,
                timeout_ms=1200,
                follow_redirects=False,
            )
            if r_stale is not None and r_stale.get("ok") is True:
                self.fail(f"STALE LINEARIZABLE READ VIOLATION: partitioned leader {l1} returned {r_stale}")
            c.set_partition(None)
            c.step(800)
            r_fresh = c.submit_and_wait({"type": "get", "key": "secret"})
            self.assertResp(r_fresh, {"ok": True, "found": True, "value": "NEW"})
            self.assertLinearizable(c)

        def test_11_asymmetric_partition_no_split_brain_or_stale_read(self) -> None:
            """Leader can send to followers, but followers' replies are dropped (one-way link failure)."""
            c = self.make_cluster(3, seed=202)
            l1 = self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": "v1"})["ok"])
            others = [n for n in c.nodes if n != l1]
            # Block replies FROM others TO l1 (l1 still sends heartbeats, or block l1 -> others[0] only)
            c.block_link(others[0], l1)
            c.block_link(others[1], l1)
            # l1 cannot confirm quorum replies, so read on l1 MUST NOT succeed with stale value once majority moves on
            c.block_link(l1, others[0])
            c.block_link(l1, others[1])
            l2 = self.wait_leader(c, max_ms=4000, allowed=set(others))
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": "v2"}, target=l2, allowed_nodes=set(others))["ok"])
            # Unblock only l1 -> others (asymmetric!) so l1 can send heartbeats to others, while others -> l1 still blocked
            c.unblock_link(l1, others[0])
            c.unblock_link(l1, others[1])
            r_stale = c.submit_and_wait({"type": "get", "key": "k"}, target=l1, timeout_ms=1000, follow_redirects=False)
            self.assertTrue(r_stale is None or not r_stale.get("ok"), f"Asymmetric stale read succeeded: {r_stale}")
            c.clear_network_faults()
            c.step(1000)
            self.assertResp(c.submit_and_wait({"type": "get", "key": "k"}), {"ok": True, "found": True, "value": "v2"})
            self.assertLinearizable(c)

        def test_12_figure8_commit_safety_rule(self) -> None:
            """Verify leader never commits a previous-term entry purely by replica count before current-term commit."""
            c = self.make_cluster(5, seed=203)
            l1 = self.wait_leader(c)
            c.submit_and_wait({"type": "put", "key": "init", "value": 0})
            c.step(300)
            # Isolate l1 + 1 follower so l1 appends an entry in term T replicated to only 2/5 nodes
            others = [n for n in c.nodes if n != l1]
            helper = others[0]
            rest = others[1:]
            c.set_partition([[l1, helper], rest])
            # Submit write on l1 -> replicated to [l1, helper] ONLY (not committed!)
            c.submit(l1, {"type": "put", "key": "fig8", "value": "old_term_entry"})
            c.step(300)
            # Crash l1; isolate helper with rest[0], rest[1] (3 nodes) while rest[2] is separate,
            # OR let rest elect a higher-term leader and commit a write, then heal.
            c.crash_node(l1)
            l_rest = self.wait_leader(c, max_ms=4000, allowed=set(rest))
            r = c.submit_and_wait({"type": "put", "key": "fig8", "value": "winner"}, target=l_rest, allowed_nodes=set(rest))
            self.assertTrue(r and r["ok"])
            c.set_partition(None)
            c.restart_node(l1)
            c.step(1500)
            # All 5 nodes must agree on "winner", never diverging!
            r_final = c.submit_and_wait({"type": "get", "key": "fig8"})
            self.assertResp(r_final, {"ok": True, "found": True, "value": "winner"})
            self.assertLinearizable(c)

        def test_13_heavy_packet_loss_duplication_and_reordering(self) -> None:
            c = self.make_cluster(5, seed=204, drop_rate=0.30, dup_rate=0.25, min_delay_ms=5, max_delay_ms=60)
            self.wait_leader(c, max_ms=8000)
            for i in range(15):
                r = c.submit_and_wait({"type": "put", "key": f"k{i % 5}", "value": i}, timeout_ms=8000)
                self.assertTrue(r and r["ok"], f"Op {i} failed under packet loss: {r}")
            for i in range(5):
                r = c.submit_and_wait({"type": "get", "key": f"k{i}"}, timeout_ms=8000)
                self.assertTrue(r and r["ok"])
            self.assertLinearizable(c)

        def test_14_rapid_rolling_leader_crashes(self) -> None:
            c = self.make_cluster(5, seed=205)
            for step_i in range(6):
                leader = self.wait_leader(c, max_ms=5000)
                r = c.submit_and_wait({"type": "put", "key": "step", "value": step_i}, timeout_ms=5000)
                self.assertTrue(r and r["ok"])
                c.crash_node(leader)
                c.step(200)
                # Restart any previously crashed node so at most 1-2 nodes are down
                for nid in list(c.crashed):
                    if nid != leader:
                        c.restart_node(nid)
            for nid in list(c.crashed):
                c.restart_node(nid)
            self.wait_leader(c, max_ms=5000)
            self.assertResp(c.submit_and_wait({"type": "get", "key": "step"}), {"ok": True, "found": True, "value": 5})
            self.assertLinearizable(c)

        def test_15_log_compaction_trims_memory_log(self) -> None:
            c = self.make_cluster(3, seed=206, snapshot_threshold=15)
            self.wait_leader(c)
            for i in range(80):
                r = c.submit_and_wait({"type": "put", "key": f"k{i % 10}", "value": i})
                self.assertTrue(r and r["ok"])
            c.step(600)
            for nid, node in c.nodes.items():
                st = node.debug_state()
                self.assertGreaterEqual(st["snapshot_index"], 45, f"{nid} did not compact log: {st}")
                self.assertLessEqual(st["log_length"], 35, f"{nid} log not physically trimmed: {st}")
            self.assertLinearizable(c)

        def test_16_lagging_follower_catches_up_via_install_snapshot(self) -> None:
            c = self.make_cluster(3, seed=207, snapshot_threshold=12)
            l1 = self.wait_leader(c)
            lagging = [n for n in c.nodes if n != l1][0]
            # Crash lagging follower BEFORE 60 writes happen and get compacted
            c.crash_node(lagging)
            for i in range(60):
                r = c.submit_and_wait({"type": "put", "key": f"k{i % 8}", "value": i})
                self.assertTrue(r and r["ok"])
            c.step(400)
            self.assertGreaterEqual(c.nodes[l1].debug_state()["snapshot_index"], 36)

            # Bring lagging follower back -> MUST catch up via InstallSnapshot
            c.restart_node(lagging)
            ok = c.run_until(lambda: c.nodes[lagging].debug_state()["last_applied"] >= 60, max_ms=5000)
            self.assertTrue(ok, f"Lagging follower failed to catch up via InstallSnapshot: {c.nodes[lagging].debug_state()}")
            # Now crash the other two? No, crash l1 so lagging + other form majority and serve all keys!
            c.crash_node(l1)
            self.wait_leader(c, max_ms=4000)
            for k_i in range(8):
                r = c.submit_and_wait({"type": "get", "key": f"k{k_i}"})
                self.assertTrue(r and r["ok"] and r["found"])
            self.assertLinearizable(c)

        def test_17_restart_from_snapshot_preserves_kv_and_dedup(self) -> None:
            c = self.make_cluster(3, seed=208, snapshot_threshold=10)
            self.wait_leader(c)
            c.submit_and_wait({"type": "put", "key": "x", "value": 1})
            r1 = c.submit_and_wait({"type": "cas", "key": "x", "expected": 1, "new": 2}, req_id="snap-dedup-1")
            self.assertResp(r1, {"ok": True, "swapped": True, "previous": 1})
            # Push well past snapshot threshold
            for i in range(35):
                c.submit_and_wait({"type": "put", "key": f"pad{i % 5}", "value": i})
            c.step(500)
            for nid in c.nodes:
                self.assertGreaterEqual(c.nodes[nid].debug_state()["snapshot_index"], 20)
            # Crash ALL nodes and reboot from disk (snapshots!)
            for nid in list(c.nodes):
                c.crash_node(nid)
            for nid in list(c.nodes):
                c.restart_node(nid)
            self.wait_leader(c, max_ms=4000)
            # Verify KV restored AND dedup table survived snapshot!
            self.assertResp(c.submit_and_wait({"type": "get", "key": "x"}), {"ok": True, "found": True, "value": 2})
            r_dup = c.submit_and_wait({"type": "cas", "key": "x", "expected": 1, "new": 2}, req_id="snap-dedup-1")
            self.assertResp(r_dup, {"ok": True, "swapped": True, "previous": 1})
            self.assertEqual(r_dup, r1)
            self.assertLinearizable(c)

        def test_18_dynamic_membership_config_add_with_snapshot_catchup(self) -> None:
            c = self.make_cluster(3, seed=209, snapshot_threshold=12)
            self.wait_leader(c)
            for i in range(40):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": f"k{i % 5}", "value": i})["ok"])
            c.step(400)

            # Spawn n4 and n5, then add them one at a time
            c.add_node_process("n4", initial_members=["n1", "n2", "n3", "n4"])
            r_add4 = c.submit_and_wait({"type": "config_add", "node_id": "n4"}, timeout_ms=6000)
            self.assertTrue(r_add4 and r_add4["ok"], f"config_add n4 failed: {r_add4}")
            self.assertEqual(r_add4["members"], ["n1", "n2", "n3", "n4"])

            c.add_node_process("n5", initial_members=["n1", "n2", "n3", "n4", "n5"])
            r_add5 = c.submit_and_wait({"type": "config_add", "node_id": "n5"}, timeout_ms=6000)
            self.assertTrue(r_add5 and r_add5["ok"], f"config_add n5 failed: {r_add5}")
            self.assertEqual(r_add5["members"], ["n1", "n2", "n3", "n4", "n5"])

            # Wait for n4 and n5 to catch up, then crash TWO original nodes (n1, n2):
            # Remaining [n3, n4, n5] is a 3/5 quorum ONLY if membership change succeeded!
            ok = c.run_until(
                lambda: c.nodes["n4"].debug_state()["last_applied"] >= 40
                and c.nodes["n5"].debug_state()["last_applied"] >= 40,
                max_ms=5000,
            )
            self.assertTrue(ok, "Added nodes did not catch up")
            c.crash_node("n1")
            c.crash_node("n2")
            self.wait_leader(c, max_ms=5000, allowed={"n3", "n4", "n5"})
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "after_add", "value": 99}, allowed_nodes={"n3", "n4", "n5"})["ok"])
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "k0"}, allowed_nodes={"n3", "n4", "n5"})["found"], True)
            self.assertLinearizable(c)

        def test_19_dynamic_membership_remove_follower_and_leader_self_removal(self) -> None:
            c = self.make_cluster(5, seed=210)
            l1 = self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "m", "value": "start"})["ok"])

            # Remove a follower first
            fol = [n for n in c.nodes if n != l1][0]
            r_rm = c.submit_and_wait({"type": "config_remove", "node_id": fol}, timeout_ms=5000)
            self.assertTrue(r_rm and r_rm["ok"], f"remove follower failed: {r_rm}")
            self.assertNotIn(fol, r_rm["members"])

            # Now remove the CURRENT LEADER ITSELF!
            cur_leader = self.wait_leader(c)
            r_self = c.submit_and_wait({"type": "config_remove", "node_id": cur_leader}, timeout_ms=6000)
            self.assertTrue(r_self and r_self["ok"], f"leader self-removal failed: {r_self}")
            self.assertNotIn(cur_leader, r_self["members"])
            c.step(1000)
            # Removed leader must not remain leader of the remaining 3 nodes
            remaining = set(r_self["members"])
            new_leader = self.wait_leader(c, max_ms=5000, allowed=remaining)
            self.assertIn(new_leader, remaining)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "m", "value": "after_self_rm"}, allowed_nodes=remaining)["ok"])
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "m"}, allowed_nodes=remaining)["value"], "after_self_rm")
            self.assertLinearizable(c)

        def test_20_concurrent_config_change_rejected_and_rollback(self) -> None:
            c = self.make_cluster(3, seed=211)
            l1 = self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": 1})["ok"])
            others = [n for n in c.nodes if n != l1]
            # Partition l1 so first config change stays uncommitted in l1's log
            c.set_partition([[l1], others])
            c.add_node_process("n4", initial_members=["n1", "n2", "n3", "n4"])
            c.add_node_process("n5", initial_members=["n1", "n2", "n3", "n5"])
            c.submit(l1, {"type": "config_add", "node_id": "n4"}, req_id="cfg1")
            c.step(20)
            r2 = c.submit_and_wait({"type": "config_add", "node_id": "n5"}, target=l1, timeout_ms=500, follow_redirects=False)
            self.assertIsNotNone(r2)
            assert r2 is not None
            self.assertFalse(r2["ok"])
            self.assertIn(r2["error"], ("config_in_progress", "not_leader"))
            # Majority elects new leader & commits a conflicting entry at that index!
            l2 = self.wait_leader(c, max_ms=4000, allowed=set(others))
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": 2}, target=l2, allowed_nodes=set(others))["ok"])
            # Heal partition -> l1 MUST truncate uncommitted config_add(n4) and roll back members to 3 nodes!
            c.set_partition(None)
            c.step(1200)
            self.assertEqual(c.nodes[l1].debug_state()["members"], ["n1", "n2", "n3"], "Uncommitted config_add was not rolled back on truncation!")
            self.assertNoSafetyViolations(c)

        def test_20b_prevote_prevents_partitioned_node_term_disruption(self) -> None:
            """Raft §9.6 Pre-Vote: isolated minority MUST NOT inflate term or disrupt healthy leader on heal!"""
            c = self.make_cluster(3, seed=212)
            l1 = self.wait_leader(c, max_ms=3000)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": 1})["ok"])
            c.step(300)
            term_before = c.nodes[l1].debug_state()["current_term"]
            followers = [n for n in c.nodes if n != l1]
            iso = followers[0]
            healthy = [l1, followers[1]]

            # Isolate `iso` for 3,000 ms (>10 election timeouts!)
            c.set_partition([[iso], healthy])
            c.step(3000)
            # Isolated node MUST NOT have inflated its current_term while partitioned!
            self.assertEqual(
                c.nodes[iso].debug_state()["current_term"],
                term_before,
                f"Isolated node {iso} inflated term without Pre-Vote: {c.nodes[iso].debug_state()['current_term']} > {term_before}",
            )
            # Heal partition -> healthy leader l1 MUST remain leader at the EXACT same term!
            c.set_partition(None)
            c.step(1000)
            self.assertEqual(c.find_leader(), l1, "Reconnecting isolated node disrupted healthy leader!")
            self.assertEqual(
                c.nodes[l1].debug_state()["current_term"],
                term_before,
                "Reconnecting isolated node bumped cluster term!",
            )
            self.assertNoSafetyViolations(c)

        def test_20c_prevote_allows_fast_failover_on_real_leader_crash(self) -> None:
            c = self.make_cluster(3, seed=213)
            l1 = self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "x", "value": 42})["ok"])
            c.crash_node(l1)
            l2 = self.wait_leader(c, max_ms=3000)
            self.assertNotEqual(l1, l2)
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "x"})["value"], 42)
            self.assertLinearizable(c)

        def test_20d_leadership_transfer_clean_handoff_to_target(self) -> None:
            c = self.make_cluster(3, seed=214)
            l1 = self.wait_leader(c)
            target = [n for n in sorted(c.nodes) if n != l1][0]
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": "before"})["ok"])
            r = c.submit_and_wait({"type": "transfer_leader", "target": target}, target=l1, timeout_ms=4000, follow_redirects=False)
            self.assertTrue(r and r.get("ok"), f"transfer_leader failed: {r}")
            self.assertEqual(r.get("new_leader"), target)
            ok = c.run_until(lambda: c.find_leader() == target, max_ms=2000)
            self.assertTrue(ok, f"Expected leader {target}, got {c.find_leader()}")
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": "after"}, target=target)["ok"])
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "k"})["value"], "after")
            self.assertLinearizable(c)

        def test_20e_leadership_transfer_pauses_writes_and_times_out_on_crashed_target(self) -> None:
            c = self.make_cluster(3, seed=215)
            l1 = self.wait_leader(c)
            dead = [n for n in sorted(c.nodes) if n != l1][0]
            c.crash_node(dead)
            # Invalid target rejected immediately
            r_inv = c.submit_and_wait({"type": "transfer_leader", "target": "n99"}, target=l1, timeout_ms=500, follow_redirects=False)
            self.assertIsNotNone(r_inv)
            assert r_inv is not None
            self.assertFalse(r_inv["ok"])
            self.assertEqual(r_inv["error"], "invalid_target")

            # Start transfer to crashed peer
            rid_t = c.submit(l1, {"type": "transfer_leader", "target": dead})
            c.step(20)
            # While transfer is active, new write MUST be rejected with transfer_in_progress
            r_w = c.submit_and_wait({"type": "put", "key": "during", "value": 1}, target=l1, timeout_ms=200, follow_redirects=False)
            self.assertIsNotNone(r_w)
            assert r_w is not None
            self.assertFalse(r_w["ok"])
            self.assertEqual(r_w["error"], "transfer_in_progress")

            # Transfer must eventually time out cleanly and resume normal writes!
            ok = c.run_until(lambda: c.records[rid_t].response is not None, max_ms=3000)
            self.assertTrue(ok, "transfer_leader to crashed target never timed out!")
            self.assertFalse(c.records[rid_t].response["ok"])
            self.assertEqual(c.records[rid_t].response["error"], "transfer_timeout")
            r_after = c.submit_and_wait({"type": "put", "key": "resumed", "value": 7}, target=l1, timeout_ms=3000)
            self.assertTrue(r_after and r_after["ok"], "Leader failed to resume writes after transfer_timeout")
            self.assertLinearizable(c)

        def test_20f_leadership_transfer_to_lagging_peer_via_snapshot(self) -> None:
            c = self.make_cluster(3, seed=216, snapshot_threshold=10)
            l1 = self.wait_leader(c)
            lag = [n for n in sorted(c.nodes) if n != l1][0]
            c.crash_node(lag)
            for i in range(45):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": f"k{i % 5}", "value": i})["ok"])
            c.step(300)
            self.assertGreaterEqual(c.nodes[l1].debug_state()["snapshot_index"], 30)
            c.restart_node(lag)
            # Immediately request transfer to the lagging node (must snapshot-catchup then TimeoutNow!)
            r = c.submit_and_wait({"type": "transfer_leader", "target": lag}, target=l1, timeout_ms=5000, follow_redirects=False)
            self.assertTrue(r and r.get("ok"), f"transfer_leader to lagging snapshot peer failed: {r}")
            ok = c.run_until(lambda: c.find_leader() == lag, max_ms=2000)
            self.assertTrue(ok)
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "k0"}, target=lag)["found"], True)
            self.assertLinearizable(c)

        def test_20g_persistence_before_rpc_ordering_audit(self) -> None:
            """Verify nodes persist to DiskStorage BEFORE emitting RequestVote / vote grants / log-append acks."""
            c = self.make_cluster(3, seed=217)
            for nid in sorted(c.nodes):
                st = c.storages[nid]
                self.assertIsNotNone(st)
            l1 = self.wait_leader(c)
            writes_before = {nid: c.storages[nid].write_count for nid in c.nodes}
            self.assertGreater(writes_before[l1], 0)
            # Trigger a new write -> leader AND at least 1 follower MUST increment DiskStorage.write_count
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "dur", "value": "persisted"})["ok"])
            c.step(200)
            inc_nodes = [nid for nid in c.nodes if c.storages[nid].write_count > writes_before[nid]]
            self.assertGreaterEqual(len(inc_nodes), 2, f"Expected quorum persistence on write, only {inc_nodes} wrote to disk")
            # Crash leader -> new election MUST persist new term & vote on majority
            writes_pre_elec = {nid: c.storages[nid].write_count for nid in c.nodes}
            c.crash_node(l1)
            self.wait_leader(c, max_ms=3000)
            elec_persisted = [nid for nid in c.nodes if nid != l1 and c.storages[nid].write_count > writes_pre_elec[nid]]
            self.assertGreaterEqual(len(elec_persisted), 2, f"Election did not persist term/vote on quorum: {elec_persisted}")

        def test_20h_joint_consensus_full_cluster_swap_3_to_3(self) -> None:
            """Raft §6 Joint Consensus: atomically replace [n1,n2,n3] -> [n4,n5,n6] in ONE config_set!"""
            c = self.make_cluster(3, seed=220, snapshot_threshold=12)
            l1 = self.wait_leader(c)
            for i in range(30):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": f"k{i % 6}", "value": i})["ok"])
            c.step(300)

            new_set = ["n4", "n5", "n6"]
            for nid in new_set:
                c.add_node_process(nid, initial_members=["n1", "n2", "n3", "n4", "n5", "n6"])

            r_cfg = c.submit_and_wait({"type": "config_set", "members": new_set}, target=l1, timeout_ms=8000)
            self.assertTrue(r_cfg and r_cfg.get("ok"), f"Joint consensus config_set [n1..n3]->[n4..n6] failed: {r_cfg}")
            self.assertEqual(r_cfg["members"], new_set)

            # Old nodes step down; crash ALL of n1, n2, n3 completely!
            c.step(600)
            for old_n in ("n1", "n2", "n3"):
                c.crash_node(old_n)

            # New cluster [n4, n5, n6] MUST elect leader, retain all prior keys, and accept new writes!
            new_ld = self.wait_leader(c, max_ms=5000, allowed=set(new_set))
            self.assertIn(new_ld, new_set)
            self.assertFalse(c.nodes[new_ld].debug_state()["in_joint"])
            self.assertEqual(c.nodes[new_ld].debug_state()["members"], new_set)
            for i in range(6):
                g = c.submit_and_wait({"type": "get", "key": f"k{i}"}, allowed_nodes=set(new_set))
                self.assertTrue(g and g["ok"] and g["found"], f"Key k{i} lost across joint consensus swap: {g}")
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "after_swap", "value": 999}, allowed_nodes=set(new_set))["ok"])
            self.assertLinearizable(c)

        def test_20i_joint_consensus_dual_quorum_safety_during_partition(self) -> None:
            """During C_{old,new}, neither C_old-only majority nor C_new-only majority may commit alone!"""
            c = self.make_cluster(3, seed=221)
            l1 = self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "base", "value": 1})["ok"])
            new_set = ["n4", "n5", "n6"]
            for nid in new_set:
                c.add_node_process(nid, initial_members=["n1", "n2", "n3", "n4", "n5", "n6"])

            # Partition [n1,n2,n3] away from [n4,n5,n6] BEFORE submitting config_set!
            c.set_partition([["n1", "n2", "n3"], new_set])
            rid_cfg = c.submit(l1, {"type": "config_set", "members": new_set})
            c.step(600)
            # C_{old,new} MUST NOT commit because C_new majority is unreachable!
            self.assertIsNone(c.records[rid_cfg].response, "Joint C_{old,new} illegally committed without C_new majority!")
            # Also a write on l1 MUST NOT commit while in C_{old,new} without C_new majority!
            r_w = c.submit_and_wait({"type": "put", "key": "blocked", "value": 2}, target=l1, timeout_ms=700, follow_redirects=False)
            self.assertTrue(r_w is None or not r_w.get("ok"), f"Write committed in C_old,new without C_new quorum: {r_w}")
            # Reject concurrent config_set while in_joint
            r_dup = c.submit_and_wait({"type": "config_set", "members": ["n1", "n2", "n4"]}, target=l1, timeout_ms=400, follow_redirects=False)
            self.assertTrue(r_dup is None or (not r_dup["ok"] and r_dup["error"] in ("config_in_progress", "not_leader")))

            # Heal partition -> joint consensus MUST finish committing C_{old,new} -> C_new cleanly!
            c.set_partition(None)
            ok = c.run_until(lambda: c.records[rid_cfg].response is not None, max_ms=6000)
            self.assertTrue(ok, "Joint consensus failed to complete after partition healed")
            self.assertTrue(c.records[rid_cfg].response["ok"])
            self.assertNoSafetyViolations(c)

        def test_20j_joint_consensus_uncommitted_rollback(self) -> None:
            c = self.make_cluster(3, seed=222)
            l1 = self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": 1})["ok"])
            others = [n for n in sorted(c.nodes) if n != l1]
            for nid in ("n4", "n5"):
                c.add_node_process(nid, initial_members=["n1", "n2", "n3", "n4", "n5"])
            # Isolate l1 alone so C_{old,new} stays uncommitted on l1 only
            c.set_partition([[l1], others, ["n4", "n5"]])
            c.submit(l1, {"type": "config_set", "members": ["n1", "n4", "n5"]})
            c.step(100)
            self.assertTrue(c.nodes[l1].debug_state()["in_joint"], "Leader should be in_joint after appending C_old,new")
            # Majority [others] elects l2 and commits a conflicting entry
            l2 = self.wait_leader(c, max_ms=4000, allowed=set(others))
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": 2}, target=l2, allowed_nodes=set(others))["ok"])
            # Heal [l1] + [others] -> l1 truncates uncommitted C_{old,new} and rolls back!
            c.set_partition([["n1", "n2", "n3"], ["n4", "n5"]])
            c.step(1000)
            st = c.nodes[l1].debug_state()
            self.assertFalse(st["in_joint"], "Uncommitted C_{old,new} was not rolled back!")
            self.assertEqual(st["members"], ["n1", "n2", "n3"])
            self.assertNoSafetyViolations(c)

        def test_20k_mvcc_txn_atomic_compare_then_else_and_dedup(self) -> None:
            c = self.make_cluster(3, seed=223)
            self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "a", "value": 100})["ok"])
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "b", "value": 50})["ok"])

            # Successful atomic transfer: if a == 100 and b exists and version(a) == 1 -> a=70, b=80
            txn_ok = {
                "type": "txn",
                "compare": [
                    {"key": "a", "target": "value", "op": "=", "value": 100},
                    {"key": "b", "target": "exists", "op": "=", "value": True},
                    {"key": "a", "target": "version", "op": "=", "value": 1},
                    {"key": "missing", "target": "exists", "op": "=", "value": False},
                ],
                "success": [
                    {"type": "put", "key": "a", "value": 70},
                    {"type": "put", "key": "b", "value": 80},
                    {"type": "get", "key": "a"},
                ],
                "failure": [
                    {"type": "get", "key": "a"},
                ],
            }
            r1 = c.submit_and_wait(txn_ok, req_id="txn-transfer-1")
            self.assertTrue(r1 and r1["ok"] and r1["succeeded"], f"txn failed: {r1}")
            self.assertEqual(len(r1["responses"]), 3)
            self.assertEqual(r1["responses"][2]["value"], 70)

            # Retry exact same req_id -> MUST return cached original result (succeeded=True), NOT re-evaluate!
            r1_dup = c.submit_and_wait(txn_ok, req_id="txn-transfer-1")
            self.assertEqual(r1_dup, r1)

            # Failing compare -> runs failure branch atomically!
            txn_fail = {
                "type": "txn",
                "compare": [{"key": "a", "target": "version", "op": "=", "value": 1}],  # now version is 2!
                "success": [{"type": "put", "key": "a", "value": 0}],
                "failure": [{"type": "put", "key": "flag", "value": "else_ran"}, {"type": "get", "key": "b"}],
            }
            r2 = c.submit_and_wait(txn_fail)
            self.assertTrue(r2 and r2["ok"] and r2["succeeded"] is False)
            self.assertEqual(r2["responses"][1]["value"], 80)
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "flag"})["value"], "else_ran")

            # Atomicity rollback on invalid lease_id inside txn
            txn_bad_lease = {
                "type": "txn",
                "compare": [],
                "success": [
                    {"type": "put", "key": "a", "value": 999},
                    {"type": "put", "key": "c", "value": 1, "lease_id": "no-such-lease"},
                ],
                "failure": [],
            }
            r_bad = c.submit_and_wait(txn_bad_lease)
            self.assertTrue(r_bad is not None and r_bad["ok"] is False and r_bad["error"] == "lease_not_found")
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "a"})["value"], 70, "Failed txn partially mutated key 'a'!")

        def test_20l_lease_grant_keepalive_expire_and_revoke(self) -> None:
            c = self.make_cluster(3, seed=224)
            self.wait_leader(c)
            # Grant lease with 400ms TTL and attach 2 keys
            rg = c.submit_and_wait({"type": "lease_grant", "lease_id": "L1", "ttl_ms": 400})
            self.assertTrue(rg and rg["ok"])
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "ephem1", "value": "v1", "lease_id": "L1"})["ok"])
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "ephem2", "value": "v2", "lease_id": "L1"})["ok"])

            # Keep alive past 2x TTL (at 200ms, 400ms, 600ms)
            for _ in range(3):
                c.step(200)
                rk = c.submit_and_wait({"type": "lease_keepalive", "lease_id": "L1"})
                self.assertTrue(rk and rk["ok"], f"keepalive failed: {rk}")
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "ephem1"})["found"], True)

            # Stop renewing -> lease MUST auto-expire and delete attached keys!
            c.step(900)
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "ephem1"})["found"], False, "Expired lease key was not deleted!")
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "ephem2"})["found"], False)
            # Attaching to expired lease fails cleanly
            r_exp = c.submit_and_wait({"type": "put", "key": "k", "value": 1, "lease_id": "L1"})
            self.assertFalse(r_exp["ok"])
            self.assertEqual(r_exp["error"], "lease_not_found")

            # Explicit lease_revoke deletes attached keys immediately
            self.assertTrue(c.submit_and_wait({"type": "lease_grant", "lease_id": "L2", "ttl_ms": 5000})["ok"])
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "r1", "value": 1, "lease_id": "L2"})["ok"])
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "r2", "value": 2, "lease_id": "L2"})["ok"])
            rr = c.submit_and_wait({"type": "lease_revoke", "lease_id": "L2"})
            self.assertTrue(rr and rr["ok"] and rr["revoked"] is True)
            self.assertEqual(rr["deleted_keys"], ["r1", "r2"])
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "r1"})["found"], False)

    # ==================================================================
    # TIER 3: Deterministic Chaos Fuzzing + Linearizability Oracle (10 tests)
    # ==================================================================
    class Tier3ChaosLinearizability(BaseRaftTest):
        def test_21_chaos_3node_partitions_and_retries(self) -> None:
            self._run_chaos(seed=301, n_nodes=3, rounds=24, do_partitions=True, snapshot_threshold=12)

        def test_22_chaos_5node_partitions_and_crashes(self) -> None:
            self._run_chaos(seed=302, n_nodes=5, rounds=28, do_partitions=True, do_crashes=True, snapshot_threshold=14)

        def test_23_chaos_packet_loss_and_duplication(self) -> None:
            self._run_chaos(seed=303, n_nodes=5, rounds=25, drop_rate=0.22, dup_rate=0.25, snapshot_threshold=12)

        def test_24_chaos_asymmetric_links(self) -> None:
            self._run_chaos(seed=304, n_nodes=5, rounds=24, do_asymmetric=True, snapshot_threshold=12)

        def test_25_chaos_concurrent_client_bursts(self) -> None:
            self._run_chaos(seed=305, n_nodes=3, rounds=18, concurrent_burst=3, do_crashes=True, snapshot_threshold=15)

        def test_26_chaos_full_kitchen_sink_seed_a(self) -> None:
            self._run_chaos(seed=306, n_nodes=5, rounds=30, drop_rate=0.12, dup_rate=0.15, do_partitions=True, do_asymmetric=True, do_crashes=True, snapshot_threshold=10)

        def test_27_chaos_full_kitchen_sink_seed_b(self) -> None:
            self._run_chaos(seed=307, n_nodes=5, rounds=30, drop_rate=0.15, dup_rate=0.15, do_partitions=True, do_asymmetric=True, do_crashes=True, snapshot_threshold=8)

        def test_28_chaos_concurrent_bursts_under_partitions(self) -> None:
            self._run_chaos(seed=308, n_nodes=5, rounds=20, concurrent_burst=3, do_partitions=True, drop_rate=0.10, snapshot_threshold=12)

        def test_29_chaos_heavy_retries_and_leader_kills(self) -> None:
            self._run_chaos(seed=309, n_nodes=5, rounds=28, do_crashes=True, retry_prob=0.45, dup_rate=0.20, snapshot_threshold=10)

        def test_30_chaos_ultra_aggressive_snapshotting(self) -> None:
            c = self._run_chaos(seed=310, n_nodes=5, rounds=30, do_crashes=True, do_partitions=True, snapshot_threshold=5)
            for nid, node in c.nodes.items():
                self.assertLessEqual(node.debug_state()["log_length"], 25, f"{nid} log grew unbounded under snap=5")

        def _verify_extreme_safety_sweep(self, seeds: range, drop_rate: float, dup_rate: float, snap_thresh: int) -> None:
            """Run multi-seed extreme zombie-leader / term-race / snapshot chaos and verify ZERO state divergence."""
            for sd in seeds:
                rng = random.Random(sd)
                c = self.make_cluster(
                    3,
                    seed=sd * 13 + 7,
                    drop_rate=drop_rate,
                    dup_rate=dup_rate,
                    snapshot_threshold=snap_thresh,
                )
                self.wait_leader(c, max_ms=4000)
                committed_vals: dict[str, Any] = {}
                for step_i in range(14):
                    act = rng.randrange(5)
                    if act == 0:
                        # Isolate current leader as a zombie while others race!
                        ld = c.find_leader()
                        if ld:
                            others = [n for n in c.nodes if n != ld]
                            c.set_partition([[ld], others])
                    elif act == 1:
                        # Asymmetric link block
                        u, v = rng.sample(sorted(c.nodes), 2)
                        c.block_link(u, v)
                    elif act == 2:
                        # Crash a random live node (keeping at least 2 alive)
                        alive = [n for n in sorted(c.nodes) if n not in c.crashed]
                        if len(alive) >= 3:
                            c.crash_node(rng.choice(alive))
                    elif act == 3:
                        c.clear_network_faults()
                        c.drop_rate = drop_rate
                        c.dup_rate = dup_rate
                        for nid in list(c.crashed):
                            c.restart_node(nid)
                    k = rng.choice(["a", "b"])
                    val = step_i
                    r = c.submit_and_wait({"type": "put", "key": k, "value": val}, timeout_ms=900)
                    if r and r.get("ok"):
                        committed_vals[k] = val
                    c.step(rng.randint(80, 220))

                # Heal completely & verify ALL 3 nodes converge to IDENTICAL KV state!
                c.clear_network_faults()
                for nid in list(c.crashed):
                    c.restart_node(nid)
                self.wait_leader(c, max_ms=5000)
                c.step(800)
                self.assertNoSafetyViolations(c)
                # Verify linearizability AND verify that every pair of nodes agrees on final KV state
                self.assertLinearizable(c)
                ref_vals = {}
                for k in ("a", "b"):
                    g = c.submit_and_wait({"type": "get", "key": k}, timeout_ms=3000)
                    self.assertTrue(g and g["ok"], f"Seed {sd}: final get({k}) failed: {g}")
                    ref_vals[k] = (g["found"], g["value"])
                # Crash current leader to force another node to become leader and prove zero snapshot/log divergence!
                ld = c.find_leader()
                if ld:
                    c.crash_node(ld)
                    self.wait_leader(c, max_ms=4000)
                    for k in ("a", "b"):
                        g2 = c.submit_and_wait({"type": "get", "key": k}, timeout_ms=3000)
                        self.assertEqual(
                            (g2["found"], g2["value"]),
                            ref_vals[k],
                            f"STATE MACHINE DIVERGENCE on seed {sd}, key {k}: leader1={ref_vals[k]} vs leader2={(g2['found'], g2['value'])}",
                        )

        def test_30b_extreme_state_machine_safety_sweep_25_seeds_a(self) -> None:
            self._verify_extreme_safety_sweep(range(600, 625), drop_rate=0.10, dup_rate=0.15, snap_thresh=6)

        def test_30c_extreme_state_machine_safety_sweep_25_seeds_b(self) -> None:
            self._verify_extreme_safety_sweep(range(625, 650), drop_rate=0.18, dup_rate=0.20, snap_thresh=4)

        def test_30d_chaos_with_prevote_isolation_churn(self) -> None:
            c = self.make_cluster(5, seed=314, snapshot_threshold=12)
            l1 = self.wait_leader(c)
            t_start = c.nodes[l1].debug_state()["current_term"]
            followers = [n for n in sorted(c.nodes) if n != l1]
            # Repeatedly isolate single followers for 1,500ms while writing -> Pre-Vote keeps l1 stable!
            for idx, f in enumerate(followers):
                others = [n for n in sorted(c.nodes) if n != f]
                c.set_partition([[f], others])
                for j in range(3):
                    r = c.submit_and_wait({"type": "put", "key": "k", "value": idx * 10 + j}, target=l1, allowed_nodes=set(others))
                    self.assertTrue(r and r["ok"])
                c.step(1200)
                c.set_partition(None)
                c.step(600)
            self.assertEqual(c.find_leader(), l1, "Isolated minority followers disrupted healthy leader despite Pre-Vote!")
            self.assertEqual(c.nodes[l1].debug_state()["current_term"], t_start)
            self.assertLinearizable(c)

        def test_30e_chaos_with_live_leadership_transfers(self) -> None:
            c = self.make_cluster(5, seed=315, drop_rate=0.08, dup_rate=0.10, snapshot_threshold=10)
            self.wait_leader(c)
            for i in range(12):
                r = c.submit_and_wait({"type": "put", "key": "x", "value": i}, timeout_ms=4000)
                self.assertTrue(r and r["ok"])
                if i % 3 == 2:
                    ld = c.find_leader()
                    if ld:
                        tgt = [n for n in sorted(c.nodes) if n != ld][i % 4]
                        rt = c.submit_and_wait({"type": "transfer_leader", "target": tgt}, target=ld, timeout_ms=4000, follow_redirects=False)
                        if rt and rt.get("ok"):
                            c.run_until(lambda: c.find_leader() == tgt, max_ms=2000)
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "x"}, timeout_ms=4000)["value"], 11)
            self.assertLinearizable(c)

        def test_30f_clock_skew_1400ms_lease_expiry_zero_divergence(self) -> None:
            """5 nodes with +0, +350, +700, +1050, +1400ms clock skew: replicated lease expiry MUST NOT diverge!"""
            skew = {"n1": 0, "n2": 350, "n3": 700, "n4": 1050, "n5": 1400}
            c = self.make_cluster(5, seed=316, snapshot_threshold=10, clock_offsets_ms=skew)
            self.wait_leader(c, max_ms=5000)
            for i in range(6):
                lid = f"LS{i}"
                self.assertTrue(c.submit_and_wait({"type": "lease_grant", "lease_id": lid, "ttl_ms": 300 + i * 100})["ok"])
                self.assertTrue(c.submit_and_wait({"type": "put", "key": f"lk{i}", "value": i, "lease_id": lid})["ok"])
            # Advance partially, kill leader mid-TTL, advance past all TTLs
            c.step(350)
            ld = c.find_leader()
            if ld:
                c.crash_node(ld)
            self.wait_leader(c, max_ms=4000)
            c.step(1600)
            if ld:
                c.restart_node(ld)
            c.step(500)
            # Verify ALL keys expired AND every possible leader agrees identically!
            for i in range(6):
                self.assertEqual(c.submit_and_wait({"type": "get", "key": f"lk{i}"})["found"], False)
            # Put one survivor key, rotate leader twice, verify zero divergence
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "perm", "value": "alive"})["ok"])
            ld2 = c.find_leader()
            assert ld2 is not None
            c.crash_node(ld2)
            self.wait_leader(c, max_ms=4000)
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "perm"})["value"], "alive")
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "lk0"})["found"], False)
            self.assertNoSafetyViolations(c)

        def test_30g_lease_survives_snapshot_and_expires_after_failover(self) -> None:
            c = self.make_cluster(3, seed=317, snapshot_threshold=8)
            l1 = self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "lease_grant", "lease_id": "SNAP_L", "ttl_ms": 700})["ok"])
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "ephem", "value": "temp", "lease_id": "SNAP_L"})["ok"])
            # Push well past snapshot threshold!
            for i in range(20):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": f"p{i % 4}", "value": i})["ok"])
            c.step(200)
            self.assertGreaterEqual(c.nodes[l1].debug_state()["snapshot_index"], 16)
            # Crash ALL nodes and restart from snapshot BEFORE lease expires!
            for nid in list(c.nodes):
                c.crash_node(nid)
            for nid in list(c.nodes):
                c.restart_node(nid)
            self.wait_leader(c, max_ms=4000)
            # Key should still exist immediately after reboot, then expire after TTL elapses!
            c.step(1200)
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "ephem"})["found"], False, "Lease lost across snapshot+reboot (never expired)!")
            self.assertNoSafetyViolations(c)

        def test_30h_chaos_mvcc_txn_bank_transfer_conservation(self) -> None:
            """Atomic MVCC txn bank transfers under partitions, drops, crashes & snapshots: total balance == 400!"""
            rng = random.Random(318)
            c = self.make_cluster(5, seed=318, drop_rate=0.10, dup_rate=0.10, snapshot_threshold=10)
            self.wait_leader(c)
            accts = ["acc0", "acc1", "acc2", "acc3"]
            for a in accts:
                self.assertTrue(c.submit_and_wait({"type": "put", "key": a, "value": 100})["ok"])

            succeeded_transfers = 0
            for rd in range(25):
                if rd % 7 == 3:
                    ld = c.find_leader()
                    if ld:
                        c.crash_node(ld)
                elif rd % 7 == 5:
                    for nid in list(c.crashed):
                        c.restart_node(nid)
                src, dst = rng.sample(accts, 2)
                g_src = c.submit_and_wait({"type": "get", "key": src}, timeout_ms=2500)
                g_dst = c.submit_and_wait({"type": "get", "key": dst}, timeout_ms=2500)
                if not (g_src and g_src.get("ok") and g_dst and g_dst.get("ok")):
                    continue
                sv, dv = g_src["value"], g_dst["value"]
                amt = rng.randint(1, 20)
                if sv < amt:
                    continue
                txn = {
                    "type": "txn",
                    "compare": [
                        {"key": src, "target": "value", "op": "=", "value": sv},
                        {"key": dst, "target": "value", "op": "=", "value": dv},
                    ],
                    "success": [
                        {"type": "put", "key": src, "value": sv - amt},
                        {"type": "put", "key": dst, "value": dv + amt},
                    ],
                    "failure": [],
                }
                r = c.submit_and_wait(txn, timeout_ms=3000)
                if r and r.get("ok") and r.get("succeeded"):
                    succeeded_transfers += 1

            c.clear_network_faults()
            for nid in list(c.crashed):
                c.restart_node(nid)
            self.wait_leader(c, max_ms=5000)
            total = 0
            for a in accts:
                g = c.submit_and_wait({"type": "get", "key": a}, timeout_ms=3000)
                self.assertTrue(g and g["ok"] and g["found"])
                total += g["value"]
            self.assertEqual(total, 400, f"Bank conservation invariant violated! sum={total} != 400")
            self.assertGreater(succeeded_transfers, 5)
            self.assertNoSafetyViolations(c)

        def test_30i_chaos_joint_consensus_under_loss_and_snapshots(self) -> None:
            c = self.make_cluster(3, seed=319, drop_rate=0.12, dup_rate=0.12, snapshot_threshold=10)
            self.wait_leader(c, max_ms=5000)
            for i in range(18):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": i}, timeout_ms=5000)["ok"])
            for nid in ("n4", "n5"):
                c.add_node_process(nid, initial_members=["n1", "n2", "n3", "n4", "n5"])
            # Atomically grow 3 -> 5 via config_set under loss
            r1 = c.submit_and_wait({"type": "config_set", "members": ["n1", "n2", "n3", "n4", "n5"]}, timeout_ms=8000)
            self.assertTrue(r1 and r1["ok"], f"config_set 3->5 failed under loss: {r1}")
            for i in range(18, 30):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": "k", "value": i}, timeout_ms=5000)["ok"])
            # Atomically shrink & rotate 5 -> [n3, n4, n5] (removing n1, n2 simultaneously!)
            r2 = c.submit_and_wait({"type": "config_set", "members": ["n3", "n4", "n5"]}, timeout_ms=8000)
            self.assertTrue(r2 and r2["ok"], f"config_set 5->[n3,n4,n5] failed under loss: {r2}")
            c.step(800)
            rem = {"n3", "n4", "n5"}
            self.wait_leader(c, max_ms=5000, allowed=rem)
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "k"}, allowed_nodes=rem, timeout_ms=5000)["value"], 29)
            self.assertLinearizable(c)

    # ==================================================================
    # TIER 4: Scale, Churn & Recovery Stress (6 tests)
    # ==================================================================
    class Tier4Stress(BaseRaftTest):
        def test_31_seven_node_cluster_under_loss_and_partition(self) -> None:
            c = self.make_cluster(7, seed=401, drop_rate=0.15, dup_rate=0.10, snapshot_threshold=15)
            self.wait_leader(c, max_ms=6000)
            for i in range(25):
                r = c.submit_and_wait({"type": "put", "key": f"k{i % 5}", "value": i}, timeout_ms=6000)
                self.assertTrue(r and r["ok"])
            c.set_partition([["n1", "n2", "n3"], ["n4", "n5", "n6", "n7"]])
            l_maj = self.wait_leader(c, max_ms=6000, allowed={"n4", "n5", "n6", "n7"})
            for i in range(10):
                r = c.submit_and_wait({"type": "put", "key": "maj", "value": i}, target=l_maj, allowed_nodes={"n4", "n5", "n6", "n7"}, timeout_ms=6000)
                self.assertTrue(r and r["ok"])
            c.clear_network_faults()
            c.step(1500)
            self.assertResp(c.submit_and_wait({"type": "get", "key": "maj"}), {"ok": True, "found": True, "value": 9})
            self.assertLinearizable(c)

        def test_32_300_ops_high_throughput_and_compaction_speed(self) -> None:
            c = self.make_cluster(3, seed=402, snapshot_threshold=20)
            t0 = time.perf_counter()
            self.wait_leader(c)
            for i in range(300):
                r = c.submit_and_wait({"type": "put", "key": f"k{i % 25}", "value": i})
                self.assertTrue(r and r["ok"])
            c.step(400)
            dt = time.perf_counter() - t0
            self.assertLess(dt, 4.0, f"300-op Raft simulation too slow: {dt:.2f}s")
            for nid, node in c.nodes.items():
                st = node.debug_state()
                self.assertGreaterEqual(st["snapshot_index"], 260)
                self.assertLessEqual(st["log_length"], 45)
            self.assertNoSafetyViolations(c)

        def test_33_membership_churn_3_to_5_to_3(self) -> None:
            c = self.make_cluster(3, seed=403, snapshot_threshold=15)
            self.wait_leader(c)
            for i in range(20):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": "v", "value": i})["ok"])
            # Grow to 5
            c.add_node_process("n4", initial_members=["n1", "n2", "n3", "n4"])
            self.assertTrue(c.submit_and_wait({"type": "config_add", "node_id": "n4"}, timeout_ms=6000)["ok"])
            c.add_node_process("n5", initial_members=["n1", "n2", "n3", "n4", "n5"])
            self.assertTrue(c.submit_and_wait({"type": "config_add", "node_id": "n5"}, timeout_ms=6000)["ok"])
            for i in range(20, 35):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": "v", "value": i})["ok"])
            # Shrink by removing n1 and n2 (leaving n3, n4, n5!)
            self.assertTrue(c.submit_and_wait({"type": "config_remove", "node_id": "n1"}, timeout_ms=6000)["ok"])
            c.step(800)
            rem4 = {"n2", "n3", "n4", "n5"}
            self.wait_leader(c, max_ms=5000, allowed=rem4)
            self.assertTrue(c.submit_and_wait({"type": "config_remove", "node_id": "n2"}, allowed_nodes=rem4, timeout_ms=6000)["ok"])
            c.step(800)
            rem3 = {"n3", "n4", "n5"}
            self.wait_leader(c, max_ms=5000, allowed=rem3)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "v", "value": 999}, allowed_nodes=rem3)["ok"])
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "v"}, allowed_nodes=rem3)["value"], 999)
            self.assertLinearizable(c)

        def test_34_50_concurrent_cas_counter_exact_linearizability(self) -> None:
            c = self.make_cluster(3, seed=404, snapshot_threshold=20)
            leader = self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "c", "value": 0})["ok"])
            # Submit 40 competing CAS ops trying to transition 0->1, 1->2, etc. in bursts
            swapped_vals = []
            for wave in range(10):
                cur = wave
                leader = self.wait_leader(c)
                rids = [c.submit(leader, {"type": "cas", "key": "c", "expected": cur, "new": cur + 1}) for _ in range(4)]
                ok = c.run_until(lambda: all(c.records[r].response is not None for r in rids), max_ms=4000)
                self.assertTrue(ok)
                wins = [r for r in rids if c.records[r].response.get("swapped") is True]
                self.assertEqual(len(wins), 1, f"Wave {wave}: expected exactly 1 CAS winner, got {len(wins)}")
                swapped_vals.append(cur + 1)
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "c"})["value"], 10)
            self.assertLinearizable(c)

        def test_35_full_cluster_power_loss_and_reboot_cycles(self) -> None:
            c = self.make_cluster(5, seed=405, snapshot_threshold=10)
            for cycle in range(4):
                self.wait_leader(c, max_ms=5000)
                for i in range(12):
                    r = c.submit_and_wait({"type": "put", "key": f"c{cycle}", "value": i}, timeout_ms=5000)
                    self.assertTrue(r and r["ok"])
                c.step(300)
                # Total power outage
                for nid in list(c.nodes):
                    c.crash_node(nid)
                for nid in list(c.nodes):
                    c.restart_node(nid)
            self.wait_leader(c, max_ms=5000)
            for cycle in range(4):
                self.assertResp(c.submit_and_wait({"type": "get", "key": f"c{cycle}"}), {"ok": True, "found": True, "value": 11})
            self.assertLinearizable(c)

        def test_36_long_virtual_time_chaos_soak_performance(self) -> None:
            t0 = time.perf_counter()
            c = self._run_chaos(
                seed=406,
                n_nodes=5,
                rounds=45,
                drop_rate=0.10,
                dup_rate=0.10,
                do_partitions=True,
                do_crashes=True,
                snapshot_threshold=15,
            )
            dt = time.perf_counter() - t0
            self.assertLess(dt, 5.0, f"Chaos soak too slow: {dt:.2f}s")
            self.assertNoSafetyViolations(c)

        def test_37_membership_churn_plus_transfer_and_snapshots(self) -> None:
            c = self.make_cluster(3, seed=407, snapshot_threshold=8)
            self.wait_leader(c)
            for i in range(25):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": "v", "value": i})["ok"])
            c.add_node_process("n4", initial_members=["n1", "n2", "n3", "n4"])
            self.assertTrue(c.submit_and_wait({"type": "config_add", "node_id": "n4"}, timeout_ms=5000)["ok"])
            # Transfer leadership directly to the newly added node n4!
            ld = self.wait_leader(c)
            rt = c.submit_and_wait({"type": "transfer_leader", "target": "n4"}, target=ld, timeout_ms=5000, follow_redirects=False)
            self.assertTrue(rt and rt.get("ok"), f"transfer_leader to newly added n4 failed: {rt}")
            ok = c.run_until(lambda: c.find_leader() == "n4", max_ms=2000)
            self.assertTrue(ok)
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "v", "value": 777}, target="n4")["ok"])
            # Now remove old leader `ld` from n4
            self.assertTrue(c.submit_and_wait({"type": "config_remove", "node_id": ld}, target="n4", timeout_ms=5000)["ok"])
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "v"}, target="n4")["value"], 777)
            self.assertLinearizable(c)

        def test_38_asymmetric_zombie_leader_concurrent_reads_stress(self) -> None:
            c = self.make_cluster(5, seed=408, snapshot_threshold=10)
            for rd in range(4):
                l1 = self.wait_leader(c, max_ms=4000)
                self.assertTrue(c.submit_and_wait({"type": "put", "key": "z", "value": rd * 10})["ok"])
                others = [n for n in sorted(c.nodes) if n != l1]
                # Isolate l1, let others elect l2 and commit rd*10+1
                c.set_partition([[l1], others])
                l2 = self.wait_leader(c, max_ms=4000, allowed=set(others))
                self.assertTrue(c.submit_and_wait({"type": "put", "key": "z", "value": rd * 10 + 1}, target=l2, allowed_nodes=set(others))["ok"])
                # Partially unblock l1 -> others (asymmetric zombie leader!) and fire reads at l1!
                for o in others:
                    c.unblock_link(l1, o)
                r_zombie = c.submit_and_wait({"type": "get", "key": "z"}, target=l1, timeout_ms=800, follow_redirects=False)
                if r_zombie is not None and r_zombie.get("ok"):
                    self.assertEqual(r_zombie["value"], rd * 10 + 1, f"Zombie leader returned stale read in round {rd}: {r_zombie}")
                c.clear_network_faults()
                c.step(800)
            self.assertLinearizable(c)

        def test_39_joint_consensus_double_full_cluster_replacement(self) -> None:
            """Two consecutive full-cluster replacements: [n1..n3] -> [n4..n6] -> [n7..n9]!"""
            c = self.make_cluster(3, seed=409, snapshot_threshold=10)
            self.wait_leader(c)
            for i in range(15):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": "gen", "value": f"g1-{i}"})["ok"])

            gen2 = ["n4", "n5", "n6"]
            for nid in gen2:
                c.add_node_process(nid, initial_members=["n1", "n2", "n3", "n4", "n5", "n6"])
            r1 = c.submit_and_wait({"type": "config_set", "members": gen2}, timeout_ms=8000)
            self.assertTrue(r1 and r1["ok"], f"Gen1->Gen2 config_set failed: {r1}")
            c.step(600)
            for old_n in ("n1", "n2", "n3"):
                c.crash_node(old_n)
            self.wait_leader(c, max_ms=5000, allowed=set(gen2))
            for i in range(15):
                self.assertTrue(c.submit_and_wait({"type": "put", "key": "gen", "value": f"g2-{i}"}, allowed_nodes=set(gen2))["ok"])

            gen3 = ["n7", "n8", "n9"]
            for nid in gen3:
                c.add_node_process(nid, initial_members=["n4", "n5", "n6", "n7", "n8", "n9"])
            r2 = c.submit_and_wait({"type": "config_set", "members": gen3}, allowed_nodes=set(gen2), timeout_ms=8000)
            self.assertTrue(r2 and r2["ok"], f"Gen2->Gen3 config_set failed: {r2}")
            c.step(600)
            for old_n in gen2:
                c.crash_node(old_n)
            ld3 = self.wait_leader(c, max_ms=5000, allowed=set(gen3))
            self.assertIn(ld3, gen3)
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "gen"}, allowed_nodes=set(gen3))["value"], "g2-14")
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "gen", "value": "g3-ok"}, allowed_nodes=set(gen3))["ok"])
            self.assertLinearizable(c)

        def test_40_extreme_clock_skew_chaos_20_seeds_with_leases_and_txns(self) -> None:
            """20-seed extreme chaos with +-1200ms clock skew, leases, txns, partitions, crashes & snapshots."""
            for sd in range(700, 720):
                rng = random.Random(sd)
                skew = {"n1": rng.randint(0, 1200), "n2": rng.randint(0, 1200), "n3": rng.randint(0, 1200)}
                c = self.make_cluster(3, seed=sd * 17, drop_rate=0.10, dup_rate=0.10, snapshot_threshold=6, clock_offsets_ms=skew)
                self.wait_leader(c, max_ms=4000)
                c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 350}, timeout_ms=2000)
                c.submit_and_wait({"type": "put", "key": "ek", "value": 1, "lease_id": "L"}, timeout_ms=2000)
                for step_i in range(10):
                    if step_i == 3:
                        ld = c.find_leader()
                        if ld:
                            c.set_partition([[ld], [n for n in c.nodes if n != ld]])
                    elif step_i == 6:
                        c.clear_network_faults()
                    c.submit_and_wait({"type": "put", "key": "pk", "value": step_i}, timeout_ms=900)
                    c.step(120)
                c.clear_network_faults()
                self.wait_leader(c, max_ms=4000)
                c.step(800)
                self.assertNoSafetyViolations(c)
                g_p = c.submit_and_wait({"type": "get", "key": "pk"}, timeout_ms=3000)
                g_e = c.submit_and_wait({"type": "get", "key": "ek"}, timeout_ms=3000)
                self.assertTrue(g_p and g_p["ok"] and g_e and g_e["ok"])
                # Crash leader and confirm secondary agrees identically on both persistent & lease-expired keys!
                ld = c.find_leader()
                if ld:
                    c.crash_node(ld)
                    self.wait_leader(c, max_ms=4000)
                    g_p2 = c.submit_and_wait({"type": "get", "key": "pk"}, timeout_ms=3000)
                    g_e2 = c.submit_and_wait({"type": "get", "key": "ek"}, timeout_ms=3000)
                    self.assertEqual((g_p2["found"], g_p2["value"]), (g_p["found"], g_p["value"]), f"Skew divergence pk on seed {sd}")
                    self.assertEqual((g_e2["found"], g_e2["value"]), (g_e["found"], g_e["value"]), f"Skew divergence ek on seed {sd}")

        def test_41_concurrent_txn_contention_lease_revoke_and_transfer(self) -> None:
            c = self.make_cluster(3, seed=411, snapshot_threshold=12)
            self.wait_leader(c)
            self.assertTrue(c.submit_and_wait({"type": "lease_grant", "lease_id": "L", "ttl_ms": 5000})["ok"])
            self.assertTrue(c.submit_and_wait({"type": "put", "key": "cnt", "value": 0, "lease_id": "L"})["ok"])
            # 6 concurrent competing txns trying 0 -> 1 via mod_revision/value check
            ld = self.wait_leader(c)
            rids = [
                c.submit(
                    ld,
                    {
                        "type": "txn",
                        "compare": [{"key": "cnt", "target": "value", "op": "=", "value": 0}],
                        "success": [{"type": "put", "key": "cnt", "value": 1, "lease_id": "L"}],
                        "failure": [],
                    },
                )
                for _ in range(6)
            ]
            self.assertTrue(c.run_until(lambda: all(c.records[r].response is not None for r in rids), max_ms=4000))
            wins = [r for r in rids if c.records[r].response.get("succeeded") is True]
            self.assertEqual(len(wins), 1, f"Expected strictly 1 txn winner, got {len(wins)}")
            # Transfer leadership, then revoke lease on new leader!
            nxt = [n for n in sorted(c.nodes) if n != ld][0]
            rt = c.submit_and_wait({"type": "transfer_leader", "target": nxt}, target=ld, timeout_ms=4000, follow_redirects=False)
            self.assertTrue(rt and rt["ok"])
            self.assertTrue(c.run_until(lambda: c.find_leader() == nxt, max_ms=2000))
            rr = c.submit_and_wait({"type": "lease_revoke", "lease_id": "L"}, target=nxt)
            self.assertTrue(rr and rr["ok"] and rr["revoked"])
            self.assertEqual(c.submit_and_wait({"type": "get", "key": "cnt"}, target=nxt)["found"], False)
            self.assertNoSafetyViolations(c)

    classes = [
        ("Tier1: Core Consensus & KV", Tier1Core),
        ("Tier2: Adversarial Protocol", Tier2Adversarial),
        ("Tier3: Chaos Linearizability", Tier3ChaosLinearizability),
        ("Tier4: Scale & Stress", Tier4Stress),
    ]
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    test_to_cat: dict[str, str] = {}
    for cat_name, cls in classes:
        sub = loader.loadTestsFromTestCase(cls)
        for t in sub:
            test_to_cat[t.id()] = cat_name
            suite.addTest(t)
    return suite, test_to_cat


def grade_target(target_dir: Path) -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        mod = _load_raft_module(target_dir)
    except Exception as e:
        return {
            "target": str(target_dir),
            "label": target_dir.name,
            "load_error": f"{type(e).__name__}: {e}",
            "total": 0,
            "passed": 0,
            "failed": 0,
            "errors": 1,
            "duration_sec": round(time.perf_counter() - t0, 3),
            "categories": {},
            "failures": [],
        }

    try:
        suite, test_to_cat = _build_test_suite(mod)
    except Exception as e:
        return {
            "target": str(target_dir),
            "label": target_dir.name,
            "load_error": f"Suite build error: {type(e).__name__}: {e}\n{traceback.format_exc(limit=4)}",
            "total": 0,
            "passed": 0,
            "failed": 0,
            "errors": 1,
            "duration_sec": round(time.perf_counter() - t0, 3),
            "categories": {},
            "failures": [],
        }

    with open(os.devnull, "w", encoding="utf-8") as devnull:
        runner = unittest.TextTestRunner(stream=devnull, verbosity=0)
        result = runner.run(suite)
    dur = round(time.perf_counter() - t0, 3)

    categories: dict[str, dict[str, int]] = {
        cat: {"passed": 0, "total": 0, "failed": 0, "errors": 0}
        for cat in dict.fromkeys(test_to_cat.values())
    }
    fail_ids: set[str] = set()
    err_ids: set[str] = set()
    failures: list[dict[str, str]] = []

    for test, tb in result.failures:
        tid = test.id()
        fail_ids.add(tid)
        failures.append({"category": test_to_cat.get(tid, "Unknown"), "test": test._testMethodName, "kind": "FAIL", "traceback": tb})
    for test, tb in result.errors:
        tid = test.id()
        err_ids.add(tid)
        failures.append({"category": test_to_cat.get(tid, "Unknown"), "test": test._testMethodName, "kind": "ERROR", "traceback": tb})

    for tid, cat in test_to_cat.items():
        categories[cat]["total"] += 1
        if tid in fail_ids:
            categories[cat]["failed"] += 1
        elif tid in err_ids:
            categories[cat]["errors"] += 1
        else:
            categories[cat]["passed"] += 1

    total = len(test_to_cat)
    failed = len(fail_ids)
    errors = len(err_ids - fail_ids)
    passed = total - failed - errors

    return {
        "target": str(target_dir),
        "label": target_dir.name,
        "load_error": None,
        "total": total,
        "passed": passed,
        "failed": failed,
        "errors": errors,
        "duration_sec": dur,
        "categories": categories,
        "failures": failures,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Grade Raft Sim benchmark targets.")
    parser.add_argument("--json", action="store_true", help="Output JSON for a single target.")
    parser.add_argument("targets", nargs="+", help="One or more run directories to grade.")
    args = parser.parse_args()

    if args.json:
        report = grade_target(Path(args.targets[0]).resolve())
        print(json.dumps(report, indent=2))
        return 0 if (report["load_error"] is None and report["passed"] == report["total"]) else 1

    for t in args.targets:
        r = grade_target(Path(t).resolve())
        print(f"\n=== {r['target']} ===")
        if r["load_error"]:
            print(f"  LOAD ERROR: {r['load_error']}")
            continue
        print(f"  TOTAL: {r['passed']}/{r['total']} (failed={r['failed']}, errors={r['errors']}, {r['duration_sec']}s)")
        for cat, st in r["categories"].items():
            print(f"    {cat:28s}: {st['passed']:2d}/{st['total']:2d}")
        for f in r["failures"]:
            last = f["traceback"].strip().splitlines()[-1] if f["traceback"].strip() else ""
            print(f"    [{f['kind']}] {f['category']}::{f['test']} -> {last[:140]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
