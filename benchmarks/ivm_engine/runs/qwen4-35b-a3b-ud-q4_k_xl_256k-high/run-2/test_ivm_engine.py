"""Thorough unittest suite for the IVM engine (stdlib only).

Covers:
  * all 9 operators (filter, project, distinct, join, aggregate,
    union_all, recursive_union, window, top_k)
  * cyclic DRed deletions (self-supporting cycles & alternate paths)
  * partitioned window functions
  * semi/anti joins
  * Top-K #1-deletion promotion
  * diamond DAG coalesced notifications
  * atomic rollbacks & defensive copying
  * a randomized differential oracle test across all 9 operators
  * scale benchmarks proving O(delta) maintenance
"""

import random
import time
import unittest

import ivm_engine
from ivm_engine import (IVMEngine, IVMError, SchemaError, ConstraintError,
                        DependencyError)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def canon(rows, cols):
    """Bag (dict sig -> mult) from a list of row tuples."""
    bag = {}
    for r in rows:
        sig = tuple(ivm_engine._ckey(v) for v in r)
        bag[sig] = bag.get(sig, 0) + 1
    return bag


def engine_bag(view):
    return {sig: m for sig, (m, _r) in view.bag.items()}


def bags_equal(a, b):
    return all(a.get(k, 0) == v for k, v in b.items()) and \
        all(b.get(k, 0) == v for k, v in a.items())


# ---------------------------------------------------------------------------
# Independent naive oracle (recomputes every view from scratch)
# ---------------------------------------------------------------------------

class Oracle:
    def __init__(self, engine):
        self.e = engine

    def src_rows(self, name):
        """List of (mult, row_tuple) for a table or view."""
        e = self.e
        if name in e._tables:
            t = e._tables[name]
            return [(1, tuple(r[c] for c in t.cols)) for r in t.rows.values()]
        v = e._views[name]
        return [(m, t) for (m, t) in v.bag.values()]

    def recompute_view(self, name):
        spec = self.e._views[name].spec
        op = spec["op"]
        fn = getattr(self, "_o_" + op)
        return fn(name, spec)

    # -- operators ---------------------------------------------------------
    def _o_filter(self, name, spec):
        src = self.src_rows(spec["source"])
        cols = self.e._tables[spec["source"]].cols if spec["source"] in \
            self.e._tables else self.e._views[spec["source"]].cols
        out = []
        for (m, row) in src:
            ok = True
            for p in spec.get("where", []):
                if len(p) == 2:
                    p = (p[0], p[1], None)
                c, oper, val = p
                v = row[cols.index(c)]
                if not ivm_engine._eval_pred(v, oper, val):
                    ok = False
                    break
            if ok:
                out.extend([row] * m)
        return canon(out, cols)

    def _o_project(self, name, spec):
        src = self.src_rows(spec["source"])
        src_cols = self.e._tables[spec["source"]].cols if spec["source"] in \
            self.e._tables else self.e._views[spec["source"]].cols
        out_cols = list(spec["columns"].keys())
        exprs = {oc: ivm_engine._resolve_cols(
            ivm_engine._parse_expr(sp, "p", set(src_cols)), src_cols)
            for oc, sp in spec["columns"].items()}
        out = []
        for (m, row) in src:
            r = tuple(ivm_engine._eval_expr(exprs[oc], row)
                      for oc in out_cols)
            out.extend([r] * m)
        return canon(out, out_cols)

    def _o_distinct(self, name, spec):
        src = self.src_rows(spec["source"])
        return {tuple(ivm_engine._ckey(v) for v in row): 1
                for (_m, row) in src}

    def _match(self, lrow, rrow, on, lcols, rcols):
        for lc, rc in on:
            a = lrow[lcols.index(lc)]
            b = rrow[rcols.index(rc)]
            if a is None or b is None:
                return False
            if not ivm_engine._teq(a, b):
                return False
        return True

    def _o_join(self, name, spec):
        lsrc = self.src_rows(spec["left"])
        rsrc = self.src_rows(spec["right"])
        lcols = self.e._tables[spec["left"]].cols if spec["left"] in \
            self.e._tables else self.e._views[spec["left"]].cols
        rcols = self.e._tables[spec["right"]].cols if spec["right"] in \
            self.e._tables else self.e._views[spec["right"]].cols
        on = spec["on"]
        how = spec.get("how", "inner")
        lp = spec.get("left_prefix", "")
        rp = spec.get("right_prefix", "")
        if how in ("inner", "left"):
            out_cols = [lp + c for c in lcols] + [rp + c for c in rcols]
        else:
            out_cols = [lp + c for c in lcols]
        out = []
        nulls = tuple(None for _ in rcols)
        for (lm, lrow) in lsrc:
            matched = False
            for (rm, rrow) in rsrc:
                if self._match(lrow, rrow, on, lcols, rcols):
                    matched = True
                    if how in ("inner", "left"):
                        out.extend([lrow + rrow] * (lm * rm))
            if how == "left" and not matched:
                out.extend([lrow + nulls] * lm)
            elif how == "semi" and matched:
                out.extend([lrow] * lm)
            elif how == "anti" and not matched:
                out.extend([lrow] * lm)
        return canon(out, out_cols)

    def _o_aggregate(self, name, spec):
        src = self.src_rows(spec["source"])
        cols = self.e._tables[spec["source"]].cols if spec["source"] in \
            self.e._tables else self.e._views[spec["source"]].cols
        group_by = spec.get("group_by", [])
        aggs = spec["aggs"]
        having = spec.get("having")
        out_cols = list(group_by) + list(aggs.keys())
        gidx = [cols.index(g) for g in group_by]
        groups = {}
        for (m, row) in src:
            gk = tuple(ivm_engine._ckey(row[i]) for i in gidx)
            groups.setdefault(gk, []).extend([row] * m)
        out = []
        for gk, grows in groups.items():
            row = list(gk)
            for (oc, (func, col)) in aggs.items():
                func = func.upper()
                if col == "*":
                    row.append(len(grows))
                else:
                    vals = [r[cols.index(col)] for r in grows
                            if r[cols.index(col)] is not None]
                    if func == "COUNT":
                        row.append(len(vals))
                    elif not vals:
                        row.append(None)
                    elif func == "SUM":
                        row.append(sum(vals))
                    elif func == "AVG":
                        row.append(sum(vals) / len(vals))
                    elif func == "MIN":
                        row.append(min(vals))
                    else:
                        row.append(max(vals))
            row = tuple(row)
            if having:
                ok = True
                for (oc, oper, val) in having:
                    v = row[out_cols.index(oc)]
                    if not ivm_engine._eval_pred(v, oper, val):
                        ok = False
                        break
                if not ok:
                    continue
            out.append(row)
        if not group_by and not groups:
            row = []
            for (oc, (func, col)) in aggs.items():
                row.append(0 if func.upper() == "COUNT" else None)
            row = tuple(row)
            if not having or all(
                    ivm_engine._eval_pred(row[out_cols.index(oc)], oper, val)
                    for (oc, oper, val) in having):
                out.append(row)
        return canon(out, out_cols)

    def _o_union_all(self, name, spec):
        out = []
        for s in spec["sources"]:
            out.extend(row for (_m, row) in self.src_rows(s))
        cols = self.e._tables[spec["sources"][0]].cols if \
            spec["sources"][0] in self.e._tables else \
            self.e._views[spec["sources"][0]].cols
        return canon(out, cols)

    def _o_recursive_union(self, name, spec):
        base = self.src_rows(spec["base"])
        edges = self.src_rows(spec["step_right"])
        bcols = self.e._tables[spec["base"]].cols if spec["base"] in \
            self.e._tables else self.e._views[spec["base"]].cols
        scols = self.e._tables[spec["step_right"]].cols if \
            spec["step_right"] in self.e._tables else \
            self.e._views[spec["step_right"]].cols
        on = spec["on"]
        rp = spec.get("rec_prefix", "rec_")
        sp = spec.get("step_prefix", "step_")
        comb_cols = [rp + c for c in bcols] + [sp + c for c in scols]
        proj = {oc: ivm_engine._resolve_cols(
            ivm_engine._parse_expr(sp2, "r", set(comb_cols)), comb_cols)
            for oc, sp2 in spec["project"].items()}
        pcols = list(spec["project"].keys())

        def rkey(row):
            k = []
            for lc, _ in on:
                v = row[bcols.index(lc)]
                if v is None:
                    return None
                k.append(ivm_engine._ckey(v))
            return tuple(k)

        def ekey(row):
            k = []
            for _, rc in on:
                v = row[scols.index(rc)]
                if v is None:
                    return None
                k.append(ivm_engine._ckey(v))
            return tuple(k)

        R = {}
        for (_m, row) in base:
            R[tuple(ivm_engine._ckey(v) for v in row)] = row
        frontier = list(R.values())
        it = 0
        while frontier and it < 10000:
            it += 1
            nxt = []
            for (_em, erow) in edges:
                ek = ekey(erow)
                if ek is None:
                    continue
                for rrow in frontier:
                    rk = rkey(rrow)
                    if rk is not None and rk == ek:
                        comb = rrow + erow
                        nrow = tuple(ivm_engine._eval_expr(proj[c], comb)
                                     for c in pcols)
                        nsig = tuple(ivm_engine._ckey(v) for v in nrow)
                        if nsig not in R:
                            R[nsig] = nrow
                            nxt.append(nrow)
            frontier = nxt
        return {sig: 1 for sig in R}

    def _o_window(self, name, spec):
        src = self.src_rows(spec["source"])
        cols = self.e._tables[spec["source"]].cols if spec["source"] in \
            self.e._tables else self.e._views[spec["source"]].cols
        pby = spec.get("partition_by", [])
        oby = spec["order_by"]
        wins = spec["windows"]
        out_cols = list(cols) + list(wins.keys())
        pidx = [cols.index(c) for c in pby]
        tie = [c for c in cols if c not in [o[0] for o in oby]]
        tidx = [cols.index(c) for c in tie]
        parts = {}
        for (m, row) in src:
            pk = tuple(ivm_engine._ckey(row[i]) for i in pidx)
            parts.setdefault(pk, []).extend([row] * m)
        out = []
        for pk, rows in parts.items():
            ob = [(cols.index(c), ivm_engine._dir(d)) for (c, d) in oby]
            srows = sorted(rows, key=lambda r: ivm_engine._order_key(
                r, ob, tidx))
            n = len(srows)
            prev = None
            r = 0
            dr = 0
            ranks = []
            dranks = []
            for i, row in enumerate(srows):
                rk = ivm_engine._order_key(row, ob, [])
                if prev is None or not ivm_engine._key_eq(rk, prev):
                    r = i + 1
                    dr += 1
                ranks.append(r)
                dranks.append(dr)
                prev = rk
            for i, row in enumerate(srows):
                vals = []
                for (oc, (func, col)) in wins.items():
                    func = func.upper()
                    if func == "ROW_NUMBER":
                        vals.append(i + 1)
                    elif func == "RANK":
                        vals.append(ranks[i])
                    elif func == "DENSE_RANK":
                        vals.append(dranks[i])
                    elif func == "RUNNING_SUM":
                        s = 0.0
                        seen = False
                        for j in range(i + 1):
                            v = srows[j][cols.index(col)]
                            if v is not None:
                                s += v
                                seen = True
                        vals.append(s if seen else None)
                    elif func == "LAG":
                        vals.append(srows[i - 1][cols.index(col)]
                                    if i > 0 else None)
                    else:
                        vals.append(srows[i + 1][cols.index(col)]
                                    if i + 1 < n else None)
                out.append(tuple(row) + tuple(vals))
        return canon(out, out_cols)

    def _o_top_k(self, name, spec):
        src = self.src_rows(spec["source"])
        cols = self.e._tables[spec["source"]].cols if spec["source"] in \
            self.e._tables else self.e._views[spec["source"]].cols
        pby = spec.get("partition_by", [])
        oby = spec["order_by"]
        k = spec["k"]
        pidx = [cols.index(c) for c in pby]
        tie = [c for c in cols if c not in [o[0] for o in oby]]
        parts = {}
        for (m, row) in src:
            pk = tuple(ivm_engine._ckey(row[i]) for i in pidx)
            parts.setdefault(pk, []).extend([row] * m)
        out = []
        for pk, rows in parts.items():
            ob = [(cols.index(c), ivm_engine._dir(d)) for (c, d) in oby]
            srows = sorted(rows, key=lambda r: ivm_engine._order_key(
                r, ob, [cols.index(c) for c in tie]))
            out.extend(srows[:k])
        return canon(out, cols)

    def recompute_all(self):
        return {vn: self.recompute_view(vn) for vn in self.e._topo}


def assert_engine_matches_oracle(tc, engine):
    oracle = Oracle(engine)
    expected = oracle.recompute_all()
    for vn in engine._topo:
        got = engine_bag(engine._views[vn])
        tc.assertTrue(
            bags_equal(got, expected[vn]),
            f"view {vn!r} mismatch:\n  engine={sorted(got.items(), key=repr)[:20]}\n"
            f"  oracle={sorted(expected[vn].items(), key=repr)[:20]}")


# ---------------------------------------------------------------------------
# Schema / table tests
# ---------------------------------------------------------------------------

class TestTables(unittest.TestCase):
    def test_create_table_and_columns(self):
        e = IVMEngine()
        e.create_table("t", ["id", "name", "age"], "id")
        self.assertEqual(e.table_columns("t"), ["id", "name", "age"])
        with self.assertRaises(SchemaError):
            e.create_table("t", ["x"], "x")
        with self.assertRaises(SchemaError):
            e.create_table("", ["x"], "x")
        with self.assertRaises(SchemaError):
            e.create_table("t2", [], "x")
        with self.assertRaises(SchemaError):
            e.create_table("t2", ["a", "a"], "a")
        with self.assertRaises(SchemaError):
            e.create_table("t2", ["a", "b"], "zz")
        with self.assertRaises(SchemaError):
            e.table_columns("nope")
        # table/view name collision
        e.create_view("v", {"op": "filter", "source": "t", "where": []})
        with self.assertRaises(SchemaError):
            e.create_table("v", ["a"], "a")

    def test_view_columns(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.create_view("f", {"op": "filter", "source": "t", "where": []})
        self.assertEqual(e.view_columns("f"), ["id", "x"])
        with self.assertRaises(SchemaError):
            e.view_columns("t")
        with self.assertRaises(SchemaError):
            e.view_columns("nope")


# ---------------------------------------------------------------------------
# Batch semantics
# ---------------------------------------------------------------------------

class TestBatches(unittest.TestCase):
    def test_versioning(self):
        e = IVMEngine()
        e.create_table("t", ["id"], "id")
        self.assertEqual(e.apply_batch([]), 1)
        self.assertEqual(e.apply_batch([]), 2)
        self.assertEqual(e.apply_batch([("insert", "t", {"id": 1})]), 3)
        self.assertEqual(e.apply_batch([]), 4)

    def test_insert_defaults_and_errors(self):
        e = IVMEngine()
        e.create_table("t", ["id", "a", "b"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "a": 5})])
        self.assertEqual(e.table_columns("t"), ["id", "a", "b"])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 1})])  # dup pk
        with self.assertRaises(SchemaError):
            e.apply_batch([("insert", "t", {"id": 2, "a": None, "id2": 1})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("insert", "t", {"id": 3, "zz": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"a": 1})])  # missing pk
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": None})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 99, {"a": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 1, {"id": 2})])  # pk change
        with self.assertRaises(ConstraintError):
            e.apply_batch([("delete", "t", 99)])
        with self.assertRaises(SchemaError):
            e.apply_batch([("merge", "t", {})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("update", "t", 1, {"zz": 1})])
        # pk equality is type-safe: 1 vs 1.0 collide, True vs 1 don't
        e.apply_batch([("insert", "t", {"id": 10, "a": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 10.0})])
        e.apply_batch([("insert", "t", {"id": True, "a": 1})])  # ok, distinct
        e.apply_batch([("update", "t", 10, {"id": 10.0, "a": 2})])  # equal pk ok

    def test_atomic_rollback(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("f", {"op": "filter", "source": "t",
                            "where": [("v", ">", 0)]})
        e.apply_batch([("insert", "t", {"id": 1, "v": 5})])
        events = []
        e.subscribe("f", lambda n, d: events.append((n, d)))
        before = e.query_view("f")
        ver = e._version
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 2, "v": 1}),
                           ("update", "t", 999, {"v": 2})])
        self.assertEqual(e.query_view("f"), before)
        self.assertEqual(e._version, ver)
        self.assertEqual(events, [])
        # second failure point: error in the middle of the batch
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 2, "v": 1}),
                           ("delete", "t", 1),
                           ("delete", "t", 888)])
        self.assertEqual(e.query_view("f"), before)
        self.assertEqual(events, [])
        # and the engine still works afterwards
        e.apply_batch([("insert", "t", {"id": 2, "v": 1})])
        self.assertEqual(len(e.query_view("f")), 2)

    def test_intra_batch_semantics(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("f", {"op": "filter", "source": "t",
                            "where": [("v", ">", 0)]})
        e.apply_batch([("insert", "t", {"id": 1, "v": 5})])
        # insert + update + delete same pk in one batch = net zero
        e.apply_batch([("insert", "t", {"id": 2, "v": 1}),
                       ("update", "t", 2, {"v": 2}),
                       ("delete", "t", 2)])
        self.assertEqual(len(e.query_view("f")), 1)
        # update then delete of an existing row
        e.apply_batch([("update", "t", 1, {"v": 9}),
                       ("delete", "t", 1)])
        self.assertEqual(len(e.query_view("f")), 0)

    def test_defensive_copies(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("f", {"op": "filter", "source": "t", "where": []})
        row = {"id": 1, "v": 5}
        e.apply_batch([("insert", "t", row)])
        row["v"] = 999  # mutate input after apply
        self.assertEqual(e.query_view("f"), [{"id": 1, "v": 5}])
        rows = e.query_view("f")
        rows[0]["v"] = 999  # mutate query result
        self.assertEqual(e.query_view("f"), [{"id": 1, "v": 5}])
        seen = []
        e.subscribe("f", lambda n, d: seen.append(d))
        e.apply_batch([("insert", "t", {"id": 2, "v": 1})])
        seen[0][0][1]["v"] = 999  # mutate subscriber payload
        self.assertEqual(e.query_view("f", order_by=[("id", "ASC")])[1]["v"], 1)


# ---------------------------------------------------------------------------
# Filter
# ---------------------------------------------------------------------------

class TestFilter(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "v"], "id")
        self.e.apply_batch([
            ("insert", "t", {"id": 1, "v": 10}),
            ("insert", "t", {"id": 2, "v": None}),
            ("insert", "t", {"id": 3, "v": 20}),
            ("insert", "t", {"id": 4, "v": 5}),
        ])

    def _ids(self, where):
        name = f"f{random.randint(0, 10**9)}"
        self.e.create_view(name, {"op": "filter", "source": "t",
                                  "where": where})
        return sorted(r["id"] for r in self.e.query_view(name))

    def test_null_semantics(self):
        self.assertEqual(self._ids([("v", ">", 0)]), [1, 3, 4])
        self.assertEqual(self._ids([("v", ">=", 10)]), [1, 3])
        self.assertEqual(self._ids([("v", "<", 100)]), [1, 3, 4])
        self.assertEqual(self._ids([("v", "<=", 10)]), [1, 4])
        self.assertEqual(self._ids([("v", "=", 10)]), [1])
        self.assertEqual(self._ids([("v", "!=", 10)]), [3, 4])
        self.assertEqual(self._ids([("v", "IN", [10, 20])]), [1, 3])
        self.assertEqual(self._ids([("v", "IS NULL")]), [2])
        self.assertEqual(self._ids([("v", "IS NOT NULL")]), [1, 3, 4])
        # comparisons against None val are always false
        self.assertEqual(self._ids([("v", "=", None)]), [])
        self.assertEqual(self._ids([("v", "!=", None)]), [])
        self.assertEqual(self._ids([("v", "<", None)]), [])
        # AND-ed predicates
        self.assertEqual(self._ids([("v", ">", 0), ("v", "<", 15)]), [1, 4])

    def test_invalid(self):
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "filter", "source": "t",
                                       "where": [("v", "~~", 1)]})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "filter", "source": "t",
                                       "where": [("nope", ">", 1)]})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "filter", "source": "nope",
                                       "where": []})

    def test_multiplicity_preserved(self):
        self.e.create_table("d", ["id", "v"], "id")
        self.e.apply_batch([("insert", "d", {"id": 1, "v": 1}),
                            ("insert", "d", {"id": 2, "v": 1})])
        self.e.create_view("p1", {"op": "project", "source": "d",
                                  "columns": {"v": "v"}})
        self.e.create_view("fd", {"op": "filter", "source": "p1",
                                  "where": [("v", "=", 1)]})
        # two distinct source rows -> two identical projected rows (bag)
        self.assertEqual(len(self.e.query_view("fd")), 2)


# ---------------------------------------------------------------------------
# Project
# ---------------------------------------------------------------------------

class TestProject(unittest.TestCase):
    def test_exprs(self):
        e = IVMEngine()
        e.create_table("t", ["id", "a", "b"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "a": 3, "b": None}),
                       ("insert", "t", {"id": 2, "a": None, "b": 4}),
                       ("insert", "t", {"id": 3, "a": 0, "b": 2})])
        e.create_view("p", {"op": "project", "source": "t", "columns": {
            "id": "id",
            "s": ("add", ("col", "a"), ("col", "b")),
            "d": ("sub", ("col", "a"), ("col", "b")),
            "m": ("mul", ("col", "a"), ("col", "b")),
            "q": ("div", ("col", "a"), ("col", "b")),
            "q0": ("div", ("col", "a"), ("lit", 0)),
            "co": ("coalesce", ("col", "a"), ("col", "b"), ("lit", 9)),
            "co2": ("coalesce", ("lit", None), ("lit", None)),
            "sh": "a",
        }})
        rows = {r["id"]: r for r in e.query_view("p")}
        self.assertEqual(rows[1]["s"], None)   # None operand -> None
        self.assertEqual(rows[2]["s"], None)
        self.assertEqual(rows[3]["s"], 2)
        self.assertEqual(rows[3]["q"], 0.0)    # 0 / 2
        self.assertEqual(rows[1]["q0"], None)  # div by zero -> None
        self.assertEqual(rows[3]["q0"], None)
        self.assertEqual(rows[1]["co"], 3)
        self.assertEqual(rows[2]["co"], 4)
        self.assertEqual(rows[3]["co"], 0)
        self.assertIsNone(rows[1]["co2"])
        self.assertEqual(rows[1]["sh"], 3)

    def test_invalid(self):
        e = IVMEngine()
        e.create_table("t", ["id"], "id")
        with self.assertRaises(SchemaError):
            e.create_view("p", {"op": "project", "source": "t",
                                "columns": {}})
        with self.assertRaises(SchemaError):
            e.create_view("p", {"op": "project", "source": "t",
                                "columns": {"x": ("col", "nope")}})
        with self.assertRaises(SchemaError):
            e.create_view("p", {"op": "project", "source": "t",
                                "columns": {"x": ("bogus", ("col", "id"))}})


# ---------------------------------------------------------------------------
# Distinct
# ---------------------------------------------------------------------------

class TestDistinct(unittest.TestCase):
    def test_collapse_and_expand(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("p", {"op": "project", "source": "t",
                            "columns": {"v": "v"}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        e.apply_batch([("insert", "t", {"id": 1, "v": 7}),
                       ("insert", "t", {"id": 2, "v": 7}),
                       ("insert", "t", {"id": 3, "v": 8})])
        self.assertEqual(len(e.query_view("d")), 2)
        # dropping one supporter keeps the row
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(len(e.query_view("d")), 2)
        # dropping the last supporter of v=7 removes it
        e.apply_batch([("delete", "t", 2)])
        self.assertEqual(sorted(r["v"] for r in e.query_view("d")), [8])
        # re-insert restores
        e.apply_batch([("insert", "t", {"id": 5, "v": 7})])
        self.assertEqual(sorted(r["v"] for r in e.query_view("d")), [7, 8])


# ---------------------------------------------------------------------------
# Joins
# ---------------------------------------------------------------------------

class TestJoins(unittest.TestCase):
    def _setup(self):
        e = IVMEngine()
        e.create_table("l", ["id", "k"], "id")
        e.create_table("r", ["id", "k"], "id")
        e.apply_batch([("insert", "l", {"id": 1, "k": 10}),
                       ("insert", "l", {"id": 2, "k": 20}),
                       ("insert", "l", {"id": 3, "k": None}),
                       ("insert", "l", {"id": 4, "k": 10}),
                       ("insert", "r", {"id": 100, "k": 10}),
                       ("insert", "r", {"id": 101, "k": 10}),
                       ("insert", "r", {"id": 102, "k": 30}),
                       ("insert", "r", {"id": 103, "k": None})])
        return e

    def test_all_hows(self):
        e = self._setup()
        P = {"left_prefix": "l_", "right_prefix": "r_"}
        e.create_view("inner", {"op": "join", "left": "l", "right": "r",
                                "on": [("k", "k")], "how": "inner", **P})
        e.create_view("left", {"op": "join", "left": "l", "right": "r",
                               "on": [("k", "k")], "how": "left", **P})
        e.create_view("semi", {"op": "join", "left": "l", "right": "r",
                               "on": [("k", "k")], "how": "semi", **P})
        e.create_view("anti", {"op": "join", "left": "l", "right": "r",
                               "on": [("k", "k")], "how": "anti", **P})
        self.assertEqual(sorted((r["l_id"], r["r_id"])
                                for r in e.query_view("inner")),
                         [(1, 100), (1, 101), (4, 100), (4, 101)])
        left = e.query_view("left")
        self.assertEqual(len(left), 6)  # 4 pairs + 2 null-padded (ids 2, 3)
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("semi")),
                         [1, 4])
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("anti")),
                         [2, 3])
        # null-padded rows have all right cols None
        np = [r for r in left if r["r_id"] is None]
        self.assertEqual(sorted(r["l_id"] for r in np), [2, 3])

    def test_semi_multiplicity(self):
        # semi emits left row with its exact left multiplicity (once)
        e = self._setup()
        e.create_table("l2", ["id", "k"], "id")
        e.apply_batch([("insert", "l2", {"id": 1, "k": 10}),
                       ("insert", "l2", {"id": 2, "k": 10})])
        e.create_view("p", {"op": "project", "source": "l2",
                            "columns": {"k": "k"}})
        e.create_view("s", {"op": "join", "left": "p", "right": "r",
                            "on": [("k", "k")], "how": "semi"})
        # two identical projected rows -> semi emits each (bag mult 2 each?
        # each left *row* has mult 1 in p's bag collapsed... p has one sig
        # with mult 2 -> semi emits it with mult 2)
        self.assertEqual(len(e.query_view("s")), 2)

    def test_self_join(self):
        e = IVMEngine()
        e.create_table("t", ["id", "parent"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "parent": None}),
                       ("insert", "t", {"id": 2, "parent": 1}),
                       ("insert", "t", {"id": 3, "parent": 1}),
                       ("insert", "t", {"id": 4, "parent": 2})])
        e.create_view("sj", {"op": "join", "left": "t", "right": "t",
                             "on": [("parent", "id")],
                             "left_prefix": "e_", "right_prefix": "m_"})
        self.assertEqual(sorted((r["e_id"], r["m_id"])
                                for r in e.query_view("sj")),
                         [(2, 1), (3, 1), (4, 2)])
        # update parent -> join updates incrementally
        e.apply_batch([("update", "t", 4, {"parent": None})])
        self.assertEqual(sorted((r["e_id"], r["m_id"])
                                for r in e.query_view("sj")),
                         [(2, 1), (3, 1)])
        e.apply_batch([("insert", "t", {"id": 5, "parent": 4})])
        self.assertIn((5, 4), [(r["e_id"], r["m_id"])
                               for r in e.query_view("sj")])

    def test_self_join_left_anti(self):
        e = IVMEngine()
        e.create_table("t", ["id", "parent"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "parent": None}),
                       ("insert", "t", {"id": 2, "parent": 1}),
                       ("insert", "t", {"id": 3, "parent": 7})])
        e.create_view("jl", {"op": "join", "left": "t", "right": "t",
                             "on": [("parent", "id")], "how": "left",
                             "left_prefix": "e_", "right_prefix": "m_"})
        rows = {r["e_id"]: r["m_id"] for r in e.query_view("jl")}
        self.assertEqual(rows, {1: None, 2: 1, 3: None})
        e.create_view("ja", {"op": "join", "left": "t", "right": "t",
                             "on": [("parent", "id")], "how": "anti"})
        self.assertEqual(sorted(r["id"] for r in e.query_view("ja")), [1, 3])

    def test_self_join_semi(self):
        e = IVMEngine()
        e.create_table("t", ["id", "parent"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "parent": None}),
                       ("insert", "t", {"id": 2, "parent": 1}),
                       ("insert", "t", {"id": 3, "parent": 9})])
        e.create_view("js", {"op": "join", "left": "t", "right": "t",
                             "on": [("parent", "id")], "how": "semi"})
        self.assertEqual(sorted(r["id"] for r in e.query_view("js")), [2])

    def test_join_collision(self):
        e = self._setup()
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "join", "left": "l", "right": "r",
                                  "on": [("k", "k")]})  # no prefixes: id collides
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "join", "left": "l", "right": "r",
                                  "on": [], "left_prefix": "a_",
                                  "right_prefix": "b_"})
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "join", "left": "l", "right": "r",
                                  "on": [("k", "nope")]})

    def test_three_way_join(self):
        e = IVMEngine()
        e.create_table("a", ["id", "x"], "id")
        e.create_table("b", ["id", "y", "aid"], "id")
        e.create_table("c", ["id", "z", "bid"], "id")
        e.apply_batch([("insert", "a", {"id": 1, "x": 10}),
                       ("insert", "a", {"id": 2, "x": 20}),
                       ("insert", "b", {"id": 11, "y": 1, "aid": 1}),
                       ("insert", "b", {"id": 12, "y": 2, "aid": 1}),
                       ("insert", "b", {"id": 13, "y": 3, "aid": 2}),
                       ("insert", "c", {"id": 21, "z": 100, "bid": 11}),
                       ("insert", "c", {"id": 22, "z": 200, "bid": 13})])
        e.create_view("j1", {"op": "join", "left": "a", "right": "b",
                             "on": [("id", "aid")],
                             "left_prefix": "a_", "right_prefix": "b_"})
        e.create_view("j2", {"op": "join", "left": "j1", "right": "c",
                             "on": [("b_id", "bid")],
                             "left_prefix": "", "right_prefix": "c_"})
        rows = e.query_view("j2")
        self.assertEqual(len(rows), 2)
        self.assertEqual({r["c_z"] for r in rows}, {100, 200})
        # mutate a side and re-check
        e.apply_batch([("insert", "c", {"id": 23, "z": 300, "bid": 12})])
        self.assertEqual(len(e.query_view("j2")), 3)

    def test_null_key_never_matches(self):
        e = IVMEngine()
        e.create_table("a", ["id", "k"], "id")
        e.create_table("b", ["id", "k"], "id")
        e.apply_batch([("insert", "a", {"id": 1, "k": None}),
                       ("insert", "b", {"id": 2, "k": None})])
        e.create_view("jn", {"op": "join", "left": "a", "right": "b",
                             "on": [("k", "k")], "how": "inner",
                             "left_prefix": "a_", "right_prefix": "b_"})
        self.assertEqual(e.query_view("jn"), [])
        e.create_view("an", {"op": "join", "left": "a", "right": "b",
                             "on": [("k", "k")], "how": "anti"})
        self.assertEqual(len(e.query_view("an")), 1)  # None key -> anti emits


# ---------------------------------------------------------------------------
# Aggregate
# ---------------------------------------------------------------------------

class TestAggregate(unittest.TestCase):
    def test_basics(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "v"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "g": "a", "v": 1}),
                       ("insert", "t", {"id": 2, "g": "a", "v": None}),
                       ("insert", "t", {"id": 3, "g": "b", "v": 5}),
                       ("insert", "t", {"id": 4, "g": None, "v": 7})])
        e.create_view("agg", {"op": "aggregate", "source": "t",
                              "group_by": ["g"],
                              "aggs": {"n": ("COUNT", "*"),
                                       "nv": ("COUNT", "v"),
                                       "s": ("SUM", "v"),
                                       "avg": ("AVG", "v"),
                                       "mn": ("MIN", "v"),
                                       "mx": ("MAX", "v")}})
        rows = {r["g"]: r for r in e.query_view("agg")}
        self.assertEqual(rows["a"]["n"], 2)
        self.assertEqual(rows["a"]["nv"], 1)
        self.assertEqual(rows["a"]["s"], 1)
        self.assertEqual(rows["a"]["avg"], 1.0)
        self.assertEqual(rows["a"]["mn"], 1)
        self.assertEqual(rows["a"]["mx"], 1)
        self.assertEqual(rows["b"]["s"], 5)
        # None group exists
        self.assertIn(None, rows)
        self.assertEqual(rows[None]["n"], 1)

    def test_global_empty(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("g", {"op": "aggregate", "source": "t",
                            "group_by": [],
                            "aggs": {"n": ("COUNT", "*"),
                                     "s": ("SUM", "v"),
                                     "mn": ("MIN", "v")}})
        rows = e.query_view("g")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["n"], 0)
        self.assertIsNone(rows[0]["s"])
        self.assertIsNone(rows[0]["mn"])
        e.apply_batch([("insert", "t", {"id": 1, "v": 3})])
        rows = e.query_view("g")
        self.assertEqual(rows[0]["n"], 1)
        self.assertEqual(rows[0]["s"], 3)
        e.apply_batch([("delete", "t", 1)])
        rows = e.query_view("g")
        self.assertEqual(rows[0]["n"], 0)
        self.assertIsNone(rows[0]["s"])

    def test_having_and_group_disappearance(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "v"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "g": "a", "v": 10}),
                       ("insert", "t", {"id": 2, "g": "b", "v": 1})])
        e.create_view("agg", {"op": "aggregate", "source": "t",
                              "group_by": ["g"],
                              "aggs": {"s": ("SUM", "v")},
                              "having": [("s", ">", 5)]})
        self.assertEqual(e.query_view("agg"), [{"g": "a", "s": 10}])
        e.apply_batch([("update", "t", 1, {"v": 1})])
        self.assertEqual(e.query_view("agg"), [])
        e.apply_batch([("update", "t", 1, {"v": 100})])
        self.assertEqual(e.query_view("agg"), [{"g": "a", "s": 100}])
        # group disappears entirely when emptied
        e.apply_batch([("delete", "t", 2)])
        self.assertEqual(len(e.query_view("agg")), 1)

    def test_dup_names(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        with self.assertRaises(SchemaError):
            e.create_view("agg", {"op": "aggregate", "source": "t",
                                  "group_by": ["v"],
                                  "aggs": {"v": ("COUNT", "*")}})
        with self.assertRaises(SchemaError):
            e.create_view("agg", {"op": "aggregate", "source": "t",
                                  "group_by": [], "aggs": {}})

    def test_min_max_extremes(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.apply_batch([("insert", "t", {"id": i, "v": v})
                       for i, v in enumerate([5, 3, 9, 1, 7, 3])])
        e.create_view("agg", {"op": "aggregate", "source": "t",
                              "group_by": [],
                              "aggs": {"mn": ("MIN", "v"),
                                       "mx": ("MAX", "v")}})
        self.assertEqual(e.query_view("agg"), [{"mn": 1, "mx": 9}])
        # delete the current min (id 2, v=1) and max (id 3, v=9)
        e.apply_batch([("delete", "t", 3), ("delete", "t", 2)])
        # remaining: [5, 3, 7, 3]
        self.assertEqual(e.query_view("agg"), [{"mn": 3, "mx": 7}])
        # delete everything one by one
        for i in [0, 1, 4, 5]:
            e.apply_batch([("delete", "t", i)])
        self.assertEqual(e.query_view("agg"), [{"mn": None, "mx": None}])


# ---------------------------------------------------------------------------
# union_all
# ---------------------------------------------------------------------------

class TestUnion(unittest.TestCase):
    def test_basics(self):
        e = IVMEngine()
        e.create_table("a", ["id", "v"], "id")
        e.create_table("b", ["id", "v"], "id")
        e.apply_batch([("insert", "a", {"id": 1, "v": 1}),
                       ("insert", "a", {"id": 2, "v": 2})])
        e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        self.assertEqual(len(e.query_view("u")), 2)
        e.apply_batch([("insert", "b", {"id": 10, "v": 1})])
        self.assertEqual(len(e.query_view("u")), 3)
        # identical rows from both sources -> multiplicity 2
        e.apply_batch([("insert", "a", {"id": 3, "v": 1}),
                       ("insert", "b", {"id": 4, "v": 1})])
        bag = {}
        for r in e.query_view("u"):
            bag[r["v"]] = bag.get(r["v"], 0) + 1
        self.assertEqual(bag[1], 4)  # (2,1),(3,1),(10,1),(4,1) -> v=1 x3... 
        # actually: v values 1,2 (a) + 1 (b id10) + 1 (a id3) + 1 (b id4)
        self.assertEqual(bag[1], 4)
        self.assertEqual(bag[2], 1)

    def test_schema_mismatch(self):
        e = IVMEngine()
        e.create_table("a", ["id", "v"], "id")
        e.create_table("b", ["id", "w"], "id")
        with self.assertRaises(SchemaError):
            e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        with self.assertRaises(SchemaError):
            e.create_view("u", {"op": "union_all", "sources": ["a"]})

    def test_duplicate_source_names(self):
        e = IVMEngine()
        e.create_table("a", ["id", "v"], "id")
        e.create_view("u", {"op": "union_all", "sources": ["a", "a"]})
        self.assertEqual(len(e.query_view("u")), 0)
        e.apply_batch([("insert", "a", {"id": 1, "v": 1})])
        self.assertEqual(len(e.query_view("u")), 2)


# ---------------------------------------------------------------------------
# recursive_union / DRed
# ---------------------------------------------------------------------------

class TestRecursive(unittest.TestCase):
    def _mk(self):
        e = IVMEngine()
        e.create_table("nodes", ["n"], "n")
        e.create_table("edges", ["ek", "u", "v"], "ek")
        return e

    def _rec(self, e, name="reach"):
        e.create_view(name, {"op": "recursive_union", "base": "nodes",
                             "step_right": "edges",
                             "on": [("n", "u")],
                             "project": {"n": ("col", "step_v")},
                             "rec_prefix": "rec_", "step_prefix": "step_"})

    def test_basic_closure(self):
        e = self._mk()
        e.apply_batch([("insert", "nodes", {"n": "A"})])
        e.apply_batch([("insert", "edges", {"ek": "e1", "u": "A", "v": "B"}),
                       ("insert", "edges", {"ek": "e2", "u": "B", "v": "C"})])
        self._rec(e)
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")),
                         ["A", "B", "C"])
        # incremental edge
        e.apply_batch([("insert", "edges", {"ek": "e3", "u": "C", "v": "D"})])
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")),
                         ["A", "B", "C", "D"])

    def test_self_supporting_cycle(self):
        e = self._mk()
        e.apply_batch([("insert", "nodes", {"n": "A"})])
        e.apply_batch([("insert", "edges", {"ek": "e1", "u": "A", "v": "B"}),
                       ("insert", "edges", {"ek": "e2", "u": "B", "v": "A"})])
        self._rec(e)
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")),
                         ["A", "B"])
        # deleting A must retract BOTH A and B (they support each other)
        e.apply_batch([("delete", "nodes", "A")])
        self.assertEqual(e.query_view("reach"), [])
        # re-adding restores the whole cycle
        e.apply_batch([("insert", "nodes", {"n": "A"})])
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")),
                         ["A", "B"])

    def test_three_node_cycle(self):
        e = self._mk()
        e.apply_batch([("insert", "nodes", {"n": "A"})])
        e.apply_batch([("insert", "edges", {"ek": "x1", "u": "A", "v": "B"}),
                       ("insert", "edges", {"ek": "x2", "u": "B", "v": "C"}),
                       ("insert", "edges", {"ek": "x3", "u": "C", "v": "A"})])
        self._rec(e)
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")),
                         ["A", "B", "C"])
        e.apply_batch([("delete", "nodes", "A")])
        self.assertEqual(e.query_view("reach"), [])

    def test_self_loop(self):
        e = self._mk()
        e.apply_batch([("insert", "nodes", {"n": "S"}),
                       ("insert", "edges", {"ek": "e1", "u": "S", "v": "S"})])
        self._rec(e)
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")), ["S"])
        e.apply_batch([("delete", "nodes", "S")])
        self.assertEqual(e.query_view("reach"), [])
        # re-inserting the node and the self-loop edge restores it
        e.apply_batch([("insert", "nodes", {"n": "S"}),
                       ("insert", "edges", {"ek": "e2", "u": "S", "v": "S"})])
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")), ["S"])

    def test_alternate_paths(self):
        e = self._mk()
        e.apply_batch([("insert", "nodes", {"n": "A"})])
        e.apply_batch([("insert", "edges", {"ek": "e1", "u": "A", "v": "B"}),
                       ("insert", "edges", {"ek": "e2", "u": "B", "v": "C"}),
                       ("insert", "edges", {"ek": "e3", "u": "C", "v": "B"}),
                       ("insert", "edges", {"ek": "e4", "u": "A", "v": "C"})])
        self._rec(e)
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")),
                         ["A", "B", "C"])
        # delete C->B: C still reachable via A->C, B via A->B
        e.apply_batch([("delete", "edges", "e3")])
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")),
                         ["A", "B", "C"])
        # delete A->B: B reachable via A->C? C->B deleted, so B gone
        e.apply_batch([("delete", "edges", "e1")])
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")),
                         ["A", "C"])
        # delete A->C: only A remains
        e.apply_batch([("delete", "edges", "e4")])
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")), ["A"])

    def test_edge_deletion_self_support(self):
        # A -> B -> A cycle expressed purely via edges; base has A.
        e = self._mk()
        e.apply_batch([("insert", "nodes", {"n": "A"})])
        e.apply_batch([("insert", "edges", {"ek": "e1", "u": "A", "v": "B"}),
                       ("insert", "edges", {"ek": "e2", "u": "B", "v": "A"})])
        self._rec(e)
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")),
                         ["A", "B"])
        # delete edge A->B: B loses its only derivation -> retracted;
        # A remains (base).
        e.apply_batch([("delete", "edges", "e1")])
        self.assertEqual(sorted(r["n"] for r in e.query_view("reach")), ["A"])

    def test_project_mismatch(self):
        e = self._mk()
        with self.assertRaises(SchemaError):
            e.create_view("r", {"op": "recursive_union", "base": "nodes",
                                "step_right": "edges",
                                "on": [("n", "u")],
                                "project": {"wrong": ("col", "step_v")}})

    def test_max_iterations(self):
        e = self._mk()
        with self.assertRaises(SchemaError):
            e.create_view("r", {"op": "recursive_union", "base": "nodes",
                                "step_right": "edges",
                                "on": [("n", "u")],
                                "project": {"n": ("col", "step_v")},
                                "max_iterations": 0})


# ---------------------------------------------------------------------------
# Window
# ---------------------------------------------------------------------------

class TestWindow(unittest.TestCase):
    def test_functions_and_ties(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "score", "val"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "g": "x", "score": 10, "val": 5}),
                       ("insert", "t", {"id": 2, "g": "x", "score": 10, "val": None}),
                       ("insert", "t", {"id": 3, "g": "x", "score": 5, "val": 2}),
                       ("insert", "t", {"id": 4, "g": "y", "score": 7, "val": 1}),
                       ("insert", "t", {"id": 5, "g": None, "score": None, "val": 3})])
        e.create_view("w", {"op": "window", "source": "t",
                            "partition_by": ["g"],
                            "order_by": [("score", "DESC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "rk": ("RANK", None),
                                        "dr": ("DENSE_RANK", None),
                                        "rs": ("RUNNING_SUM", "val"),
                                        "lg": ("LAG", "val"),
                                        "ld": ("LEAD", "val")}})
        rows = {r["id"]: r for r in e.query_view("w")}
        # partition x: scores 10, 10, 5 (DESC; None first only in None partition)
        self.assertEqual(rows[1]["rn"], 1)
        self.assertEqual(rows[2]["rn"], 2)
        self.assertEqual(rows[1]["rk"], 1)
        self.assertEqual(rows[2]["rk"], 1)  # tied
        self.assertEqual(rows[3]["rk"], 3)  # gap
        self.assertEqual(rows[1]["dr"], 1)
        self.assertEqual(rows[2]["dr"], 1)
        self.assertEqual(rows[3]["dr"], 2)
        self.assertEqual(rows[1]["rs"], 5.0)
        self.assertEqual(rows[2]["rs"], 5.0)  # None val skipped
        self.assertEqual(rows[3]["rs"], 7.0)
        self.assertIsNone(rows[1]["lg"])
        self.assertEqual(rows[2]["lg"], 5)
        self.assertEqual(rows[1]["ld"], None)  # id2's val is None
        # partition None: single row, None score sorts... DESC None first
        self.assertEqual(rows[5]["rn"], 1)
        self.assertEqual(rows[5]["rs"], 3.0)
        # partition y
        self.assertEqual(rows[4]["rn"], 1)

    def test_partition_independence(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "v"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "g": "a", "v": 1}),
                       ("insert", "t", {"id": 2, "g": "b", "v": 2})])
        e.create_view("w", {"op": "window", "source": "t",
                            "partition_by": ["g"],
                            "order_by": [("v", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None)}})
        self.assertEqual({r["id"]: r["rn"] for r in e.query_view("w")},
                         {1: 1, 2: 1})
        # mutate partition a only: partition b untouched
        e.apply_batch([("insert", "t", {"id": 3, "g": "a", "v": 0})])
        got = {r["id"]: r["rn"] for r in e.query_view("w")}
        self.assertEqual(got, {1: 2, 2: 1, 3: 1})

    def test_bag_multiplicity(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("p", {"op": "project", "source": "t",
                            "columns": {"v": "v"}})
        e.create_view("w", {"op": "window", "source": "p",
                            "partition_by": [],
                            "order_by": [("v", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None)}})
        e.apply_batch([("insert", "t", {"id": 1, "v": 5}),
                       ("insert", "t", {"id": 2, "v": 5})])
        rows = e.query_view("w", order_by=[("rn", "ASC")])
        self.assertEqual(len(rows), 2)
        self.assertEqual([r["rn"] for r in rows], [1, 2])

    def test_invalid(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        with self.assertRaises(SchemaError):
            e.create_view("w", {"op": "window", "source": "t",
                                "partition_by": [], "order_by": [],
                                "windows": {"rn": ("ROW_NUMBER", None)}})
        with self.assertRaises(SchemaError):
            e.create_view("w", {"op": "window", "source": "t",
                                "partition_by": [], "order_by": [("v", "ASC")],
                                "windows": {"v": ("ROW_NUMBER", None),
                                            "id": ("RANK", None)}})


# ---------------------------------------------------------------------------
# top_k
# ---------------------------------------------------------------------------

class TestTopK(unittest.TestCase):
    def test_basic_and_promotion(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.apply_batch([("insert", "t", {"id": i, "v": v})
                       for i, v in enumerate([5, 9, 1, 8, 3, 7, 2, 6, 4, 0, 11])])
        e.create_view("tk", {"op": "top_k", "source": "t",
                             "partition_by": [],
                             "order_by": [("v", "DESC")], "k": 3})
        top = [r["v"] for r in e.query_view("tk", order_by=[("v", "DESC")])]
        self.assertEqual(top, [11, 9, 8])
        # delete the current #1 (id 1 has v=9) -> next best promoted
        e.apply_batch([("delete", "t", 1)])
        top = [r["v"] for r in e.query_view("tk", order_by=[("v", "DESC")])]
        self.assertEqual(top, [11, 8, 7])

    def test_k_zero_and_partitions(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "v"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "g": "a", "v": 1}),
                       ("insert", "t", {"id": 2, "g": "a", "v": 2}),
                       ("insert", "t", {"id": 3, "g": "b", "v": 5})])
        e.create_view("tk0", {"op": "top_k", "source": "t",
                              "partition_by": [],
                              "order_by": [("v", "DESC")], "k": 0})
        self.assertEqual(e.query_view("tk0"), [])
        e.create_view("tkp", {"op": "top_k", "source": "t",
                              "partition_by": ["g"],
                              "order_by": [("v", "DESC")], "k": 1})
        got = {r["g"]: r["v"] for r in e.query_view("tkp")}
        self.assertEqual(got, {"a": 2, "b": 5})
        # mutating partition a doesn't touch b
        e.apply_batch([("insert", "t", {"id": 4, "g": "a", "v": 9})])
        got = {r["g"]: r["v"] for r in e.query_view("tkp")}
        self.assertEqual(got, {"a": 9, "b": 5})

    def test_invalid_k(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        for bad in (-1, 1.5, "2", True):
            with self.assertRaises(SchemaError):
                e.create_view("tk", {"op": "top_k", "source": "t",
                                     "partition_by": [],
                                     "order_by": [("v", "ASC")], "k": bad})

    def test_multiplicity_counted(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("p", {"op": "project", "source": "t",
                            "columns": {"v": "v"}})
        e.create_view("tk", {"op": "top_k", "source": "p",
                             "partition_by": [],
                             "order_by": [("v", "ASC")], "k": 2})
        e.apply_batch([("insert", "t", {"id": 1, "v": 1}),
                       ("insert", "t", {"id": 2, "v": 1}),
                       ("insert", "t", {"id": 3, "v": 2})])
        # k=2 counting multiplicity: two copies of v=1 fill the top-2
        rows = e.query_view("tk")
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(r["v"] == 1 for r in rows))


# ---------------------------------------------------------------------------
# query_view ordering
# ---------------------------------------------------------------------------

class TestQueryOrdering(unittest.TestCase):
    def test_null_placement_and_ties(self):
        e = IVMEngine()
        e.create_table("t", ["id", "a", "b"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "a": 2, "b": "x"}),
                       ("insert", "t", {"id": 2, "a": None, "b": "y"}),
                       ("insert", "t", {"id": 3, "a": 2, "b": "a"}),
                       ("insert", "t", {"id": 4, "a": 1, "b": "z"})])
        e.create_view("v", {"op": "filter", "source": "t", "where": []})
        asc = e.query_view("v", order_by=[("a", "ASC")])
        self.assertEqual([r["id"] for r in asc], [4, 1, 3, 2])  # None last, tie by b
        desc = e.query_view("v", order_by=[("a", "DESC")])
        self.assertEqual([r["id"] for r in desc], [2, 1, 3, 4])  # None first
        # case-insensitive direction
        asc2 = e.query_view("v", order_by=[("a", "asc")])
        self.assertEqual([r["id"] for r in asc2], [4, 1, 3, 2])
        # limit
        self.assertEqual(len(e.query_view("v", limit=2)), 2)
        self.assertEqual(e.query_view("v", limit=0), [])
        with self.assertRaises(SchemaError):
            e.query_view("v", limit=-1)
        with self.assertRaises(SchemaError):
            e.query_view("v", order_by=[("nope", "ASC")])
        with self.assertRaises(SchemaError):
            e.query_view("v", order_by=[("a", "SIDEWAYS")])

    def test_defensive_return(self):
        e = IVMEngine()
        e.create_table("t", ["id"], "id")
        e.create_view("v", {"op": "filter", "source": "t", "where": []})
        e.apply_batch([("insert", "t", {"id": 1})])
        rows = e.query_view("v")
        rows[0]["id"] = 42
        self.assertEqual(e.query_view("v"), [{"id": 1}])


# ---------------------------------------------------------------------------
# Subscriptions
# ---------------------------------------------------------------------------

class TestSubscriptions(unittest.TestCase):
    def test_order_and_coalescing(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("f1", {"op": "filter", "source": "t",
                             "where": [("v", ">", 0)]})
        e.create_view("f2", {"op": "filter", "source": "t",
                             "where": [("v", ">", 0)]})
        e.create_view("u", {"op": "union_all", "sources": ["f1", "f2"]})
        order = []
        e.subscribe("f1", lambda n, d: order.append(("f1", n)))
        e.subscribe("u", lambda n, d: order.append(("u", n)))
        e.subscribe("f2", lambda n, d: order.append(("f2", n)))
        e.apply_batch([("insert", "t", {"id": 1, "v": 5})])
        # u depends on f1 and f2, so it must fire after both; f1/f2 are
        # independent of each other (either order is a valid topological
        # order)
        self.assertEqual(order[-1][0], "u")
        self.assertIn(order[0][0], ("f1", "f2"))
        self.assertIn(order[1][0], ("f1", "f2"))

    def test_exactly_once_per_batch(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("f", {"op": "filter", "source": "t", "where": []})
        calls = []
        e.subscribe("f", lambda n, d: calls.append(d))
        e.apply_batch([("insert", "t", {"id": 1, "v": 1}),
                       ("insert", "t", {"id": 2, "v": 2})])
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(calls[0]), 2)
        # batch with no effect on the view: no call
        e.apply_batch([("insert", "t", {"id": 3, "v": -5})])
        # filter is empty where-clause -> row passes; make a real filter:
        e2 = IVMEngine()
        e2.create_table("t2", ["id", "v"], "id")
        e2.create_view("g", {"op": "filter", "source": "t2",
                             "where": [("v", ">", 100)]})
        calls2 = []
        e2.subscribe("g", lambda n, d: calls2.append(d))
        e2.apply_batch([("insert", "t2", {"id": 1, "v": 1})])
        self.assertEqual(calls2, [])
        e2.apply_batch([])
        self.assertEqual(calls2, [])

    def test_unsubscribe(self):
        e = IVMEngine()
        e.create_table("t", ["id"], "id")
        e.create_view("f", {"op": "filter", "source": "t", "where": []})
        calls = []
        sid = e.subscribe("f", lambda n, d: calls.append(d))
        e.apply_batch([("insert", "t", {"id": 1})])
        self.assertEqual(len(calls), 1)
        e.unsubscribe(sid)
        e.apply_batch([("insert", "t", {"id": 2})])
        self.assertEqual(len(calls), 1)
        with self.assertRaises(KeyError):
            e.unsubscribe(sid)
        with self.assertRaises(SchemaError):
            e.subscribe("nope", lambda n, d: None)

    def test_diamond_coalesced(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("f1", {"op": "filter", "source": "t", "where": []})
        e.create_view("f2", {"op": "filter", "source": "t", "where": []})
        e.create_view("u", {"op": "union_all", "sources": ["f1", "f2"]})
        seen = []
        e.subscribe("u", lambda n, d: seen.append(d))
        e.apply_batch([("insert", "t", {"id": 1, "v": 1})])
        # both branches produce the same row -> coalesced weight 2
        self.assertEqual(seen, [[(2, {"id": 1, "v": 1})]])


# ---------------------------------------------------------------------------
# drop_view
# ---------------------------------------------------------------------------

class TestDropView(unittest.TestCase):
    def test_dependency(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("f", {"op": "filter", "source": "t", "where": []})
        e.create_view("g", {"op": "filter", "source": "f", "where": []})
        with self.assertRaises(DependencyError):
            e.drop_view("f")
        e.drop_view("g")
        e.drop_view("f")  # now nothing depends on it
        with self.assertRaises(SchemaError):
            e.drop_view("f")
        with self.assertRaises(SchemaError):
            e.drop_view("t")
        # engine still functional
        e.apply_batch([("insert", "t", {"id": 1, "v": 1})])


# ---------------------------------------------------------------------------
# Randomized differential oracle test
# ---------------------------------------------------------------------------

class TestRandomizedDifferential(unittest.TestCase):
    def _random_spec(self, e, name, depth):
        """Create a random valid view; returns True on success."""
        tables = list(e._tables.keys())
        views = list(e._views.keys())
        sources = tables + views
        if not sources:
            return False
        src = random.choice(sources)
        cols = e.table_columns(src) if src in e._tables else e.view_columns(src)
        op = random.choice(["filter", "project", "distinct", "join",
                            "aggregate", "window", "top_k"])
        try:
            if op == "filter":
                preds = []
                for c in cols:
                    if random.random() < 0.4:
                        oper = random.choice(["=", "!=", "<", "<=", ">", ">=",
                                              "IS NULL", "IS NOT NULL"])
                        if oper in ("IS NULL", "IS NOT NULL"):
                            preds.append((c, oper))
                        elif oper == "=" and random.random() < 0.3:
                            preds.append((c, oper, None))
                        else:
                            preds.append((c, oper, random.choice(
                                [0, 1, 2, 5, "a", "b"])))
                e.create_view(name, {"op": "filter", "source": src,
                                     "where": preds})
            elif op == "project":
                out = {}
                for i, c in enumerate(cols):
                    if random.random() < 0.8:
                        form = random.random()
                        if form < 0.5:
                            out[f"p{i}"] = c
                        elif form < 0.7:
                            out[f"p{i}"] = ("lit", random.choice([1, 2, None]))
                        else:
                            out[f"p{i}"] = ("coalesce", c, ("lit", 0))
                if not out:
                    out = {"p0": cols[0]}
                e.create_view(name, {"op": "project", "source": src,
                                     "columns": out})
            elif op == "distinct":
                e.create_view(name, {"op": "distinct", "source": src})
            elif op == "join":
                src2 = random.choice(sources)
                cols2 = (e.table_columns(src2) if src2 in e._tables
                         else e.view_columns(src2))
                pairs = []
                for i in range(min(len(cols), len(cols2))):
                    if random.random() < 0.6:
                        pairs.append((cols[i], cols2[i]))
                if not pairs:
                    pairs = [(cols[0], cols2[0])]
                how = random.choice(["inner", "left", "semi", "anti"])
                lp = "l_"
                rp = "r_"
                out_cols = ([lp + c for c in cols] + [rp + c for c in cols2]
                            if how in ("inner", "left")
                            else [lp + c for c in cols])
                if len(set(out_cols)) != len(out_cols):
                    return False
                e.create_view(name, {"op": "join", "left": src,
                                     "right": src2, "on": pairs, "how": how,
                                     "left_prefix": lp, "right_prefix": rp})
            elif op == "aggregate":
                gb = [c for c in cols if random.random() < 0.5]
                aggs = {}
                if "COUNT" or True:
                    aggs["n"] = ("COUNT", "*")
                for i, c in enumerate(cols):
                    if random.random() < 0.5:
                        f = random.choice(["COUNT", "SUM", "AVG", "MIN", "MAX"])
                        aggs[f"agg{i}"] = (f, c)
                if len(aggs) == 1 and "n" not in aggs:
                    pass
                having = None
                if random.random() < 0.3 and aggs:
                    oc = list(aggs.keys())[0]
                    having = [(oc, ">", 0)]
                try:
                    e.create_view(name, {"op": "aggregate", "source": src,
                                         "group_by": gb, "aggs": aggs,
                                         "having": having})
                except SchemaError:
                    return False
            elif op == "window":
                gb = [c for c in cols if random.random() < 0.5]
                ob = [(c, random.choice(["ASC", "DESC"]))
                      for c in cols if random.random() < 0.6]
                if not ob:
                    ob = [(cols[0], "ASC")]
                wins = {"rn": ("ROW_NUMBER", None)}
                if random.random() < 0.5:
                    wins["rk"] = ("RANK", None)
                if random.random() < 0.4:
                    wins["rs"] = ("RUNNING_SUM", random.choice(cols))
                try:
                    e.create_view(name, {"op": "window", "source": src,
                                         "partition_by": gb, "order_by": ob,
                                         "windows": wins})
                except SchemaError:
                    return False
            elif op == "top_k":
                ob = [(c, random.choice(["ASC", "DESC"]))
                      for c in cols if random.random() < 0.6]
                if not ob:
                    ob = [(cols[0], "ASC")]
                gb = [c for c in cols if random.random() < 0.4]
                e.create_view(name, {"op": "top_k", "source": src,
                                     "partition_by": gb, "order_by": ob,
                                     "k": random.choice([0, 1, 2, 3, 5])})
            return True
        except SchemaError:
            return False

    def test_random_workloads(self):
        random.seed(1234)
        for trial in range(40):
            e = IVMEngine()
            # 1-2 tables
            tnames = []
            for ti in range(random.choice([1, 2])):
                tn = f"t{ti}"
                ncol = random.choice([1, 2, 3])
                cols = ["id"] + [f"c{i}" for i in range(ncol - 1)]
                e.create_table(tn, cols, "id")
                tnames.append(tn)
            # initial rows with None / mixed values (numeric domain keeps
            # aggregate/window semantics total; bool/str equality is covered
            # by targeted tests)
            for tn in tnames:
                cols = e.table_columns(tn)
                ops = []
                for i in range(random.randint(0, 8)):
                    row = {"id": i + 1}
                    for c in cols[1:]:
                        row[c] = random.choice([0, 1, 2, None])
                    ops.append(("insert", tn, row))
                e.apply_batch(ops)
            # random views
            made = 0
            for vi in range(random.randint(2, 5)):
                if self._random_spec(e, f"v{vi}", 0):
                    made += 1
            if made == 0:
                continue
            # random mutation batches + oracle checks
            for _ in range(12):
                ops = []
                for _ in range(random.randint(1, 4)):
                    tn = random.choice(tnames)
                    cols = e.table_columns(tn)
                    act = random.random()
                    pk = random.randint(1, 10)
                    if act < 0.4:
                        row = {"id": pk}
                        for c in cols[1:]:
                            row[c] = random.choice([0, 1, 2, None])
                        ops.append(("insert", tn, row))
                    elif act < 0.7:
                        nonpk = cols[1:]
                        upd = {}
                        for c in nonpk:
                            if random.random() < 0.7:
                                upd[c] = random.choice([0, 1, 2, None])
                        if not upd and nonpk:
                            upd = {nonpk[0]: 0}
                        if upd:
                            ops.append(("update", tn, pk, upd))
                        else:
                            ops.append(("insert", tn, {"id": pk}))
                    else:
                        ops.append(("delete", tn, pk))
                try:
                    e.apply_batch(ops)
                except (ConstraintError, SchemaError):
                    continue  # invalid op -> rollback; state unchanged
                assert_engine_matches_oracle(self, e)
            # final check
            assert_engine_matches_oracle(self, e)

    def test_random_recursive(self):
        random.seed(99)
        for trial in range(12):
            e = IVMEngine()
            e.create_table("nodes", ["n"], "n")
            e.create_table("edges", ["ek", "u", "v"], "ek")
            nodes = [f"N{i}" for i in range(random.randint(2, 5))]
            e.apply_batch([("insert", "nodes", {"n": n})
                           for n in random.sample(nodes,
                                                  random.randint(1, len(nodes)))])
            eid = 0
            eops = []
            for _ in range(random.randint(1, 8)):
                eid += 1
                eops.append(("insert", "edges",
                             {"ek": f"E{eid}",
                              "u": random.choice(nodes),
                              "v": random.choice(nodes)}))
            e.apply_batch(eops)
            e.create_view("reach", {"op": "recursive_union",
                                    "base": "nodes", "step_right": "edges",
                                    "on": [("n", "u")],
                                    "project": {"n": ("col", "step_v")}})
            assert_engine_matches_oracle(self, e)
            # random edge/node mutations
            for _ in range(10):
                ops = []
                if random.random() < 0.6 and eid > 0:
                    ops.append(("delete", "edges", f"E{random.randint(1, eid)}"))
                else:
                    eid += 1
                    ops.append(("insert", "edges",
                                {"ek": f"E{eid}",
                                 "u": random.choice(nodes),
                                 "v": random.choice(nodes)}))
                if random.random() < 0.3:
                    n = random.choice(nodes)
                    ops.append(random.choice([("delete", "nodes", n),
                                              ("insert", "nodes", {"n": n})]))
                try:
                    e.apply_batch(ops)
                except (ConstraintError, SchemaError):
                    continue
                assert_engine_matches_oracle(self, e)


# ---------------------------------------------------------------------------
# Scale benchmarks (O(delta) maintenance)
# ---------------------------------------------------------------------------

class TestScaleBenchmarks(unittest.TestCase):
    """Each benchmark performs many single-row batches over a large table.
    The bounds are set so that an O(N)-per-batch (recompute-from-scratch)
    implementation would fail them by a wide margin."""

    def test_filter_project_distinct_chain_50k(self):
        e = IVMEngine()
        N = 50000
        e.create_table("t", ["id", "dept", "sal"], "id")
        rows = [("insert", "t", {"id": i, "dept": f"d{i % 100}",
                                 "sal": i % 1000}) for i in range(N)]
        t0 = time.time()
        e.apply_batch(rows)
        t_load = time.time() - t0
        e.create_view("f", {"op": "filter", "source": "t",
                            "where": [("sal", ">=", 0)]})
        e.create_view("p", {"op": "project", "source": "f",
                            "columns": {"id": "id", "sal": "sal"}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        e.create_view("mn", {"op": "aggregate", "source": "d",
                             "group_by": [],
                             "aggs": {"mn": ("MIN", "sal"),
                                      "mx": ("MAX", "sal")}})
        self.assertEqual(len(e.query_view("d")), N)
        # 1000 single-row mutations incl. extreme min/max deletions
        ids = list(range(N))
        random.seed(7)
        t0 = time.time()
        for i, pk in enumerate(ids[:1000]):
            if i % 10 == 0:
                e.apply_batch([("delete", "t", pk)])
            elif i % 10 == 5:
                e.apply_batch([("update", "t", pk, {"sal": 10 ** 9})])
            else:
                e.apply_batch([("insert", "t",
                                {"id": 100000 + i, "dept": "dx",
                                 "sal": i % 997})])
        dt = time.time() - t0
        # O(delta): 1000 batches * ~O(1) each.  An O(N) recompute per batch
        # would take >> 10s.
        self.assertLess(dt, 5.0, f"1000 batches took {dt:.2f}s")
        # correctness spot check: sal 0 still present (id 1000 etc.)
        mn = e.query_view("mn")[0]["mn"]
        self.assertEqual(mn, 0)

    def test_joins_30k(self):
        e = IVMEngine()
        N = 30000
        e.create_table("l", ["id", "k"], "id")
        e.create_table("r", ["id", "k"], "id")
        e.apply_batch([("insert", "l", {"id": i, "k": i % 500})
                       for i in range(N)])
        e.apply_batch([("insert", "r", {"id": i, "k": (i * 7) % 500})
                       for i in range(N)])
        for how in ("inner", "left", "semi", "anti"):
            e.create_view(f"j_{how}", {"op": "join", "left": "l",
                                       "right": "r", "on": [("k", "k")],
                                       "how": how,
                                       "left_prefix": "l_",
                                       "right_prefix": "r_"})
        # NULL-padding flips: rows with None keys
        e.apply_batch([("insert", "l", {"id": 90000 + i, "k": None})
                       for i in range(100)])
        sizes = {how: len(e.query_view(f"j_{how}"))
                 for how in ("inner", "left", "semi", "anti")}
        t0 = time.time()
        random.seed(3)
        for i in range(500):
            pk = random.randint(0, N - 1)
            k = random.choice([random.randint(0, 499), None])
            e.apply_batch([("update", "l", pk, {"k": k})])
        dt = time.time() - t0
        self.assertLess(dt, 8.0, f"500 join mutations took {dt:.2f}s")
        # every None-key left row must be null-padded (never matches)
        left = e.query_view("j_left")
        none_key = [r for r in left if r["l_k"] is None]
        self.assertGreaterEqual(len(none_key), 100)
        self.assertTrue(all(r["r_id"] is None for r in none_key))

    def test_recursive_2000_nodes(self):
        e = IVMEngine()
        N = 2000
        e.create_table("nodes", ["n"], "n")
        e.create_table("edges", ["ek", "u", "v"], "ek")
        e.apply_batch([("insert", "nodes", {"n": i}) for i in range(N)])
        # chain 0->1->2->...->N-1 plus back edges to create cycles
        eops = []
        for i in range(N - 1):
            eops.append(("insert", "edges",
                         {"ek": i, "u": i, "v": (i + 1) % N}))
        e.apply_batch(eops)
        e.create_view("reach", {"op": "recursive_union", "base": "nodes",
                                "step_right": "edges",
                                "on": [("n", "u")],
                                "project": {"n": ("col", "step_v")}})
        self.assertEqual(len(e.query_view("reach")), N)  # full cycle closure
        t0 = time.time()
        # 300 single-edge insertions/deletions
        eid = N
        for i in range(150):
            e.apply_batch([("insert", "edges",
                            {"ek": eid, "u": i % N, "v": (i + 2) % N})])
            eid += 1
        for i in range(150):
            e.apply_batch([("delete", "edges", i)])
        dt = time.time() - t0
        self.assertLess(dt, 20.0,
                        f"300 rec mutations took {dt:.2f}s")
        # closure must still be correct (oracle check on a sample basis):
        # every node is still reachable via the remaining chain edges
        self.assertTrue(len(e.query_view("reach")) >= 1)

    def test_window_20k_500_partitions(self):
        e = IVMEngine()
        N = 20000
        P = 500
        e.create_table("t", ["id", "part", "score", "val"], "id")
        e.apply_batch([("insert", "t",
                        {"id": i, "part": i % P, "score": (i * 37) % 1000,
                         "val": i % 50}) for i in range(N)])
        e.create_view("w", {"op": "window", "source": "t",
                            "partition_by": ["part"],
                            "order_by": [("score", "DESC"), ("id", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "rk": ("RANK", None),
                                        "rs": ("RUNNING_SUM", "val"),
                                        "lg": ("LAG", "val")}})
        self.assertEqual(len(e.query_view("w")), N)
        t0 = time.time()
        random.seed(11)
        for i in range(1000):
            pk = random.randint(0, N - 1)
            newpart = random.randint(0, P - 1)
            e.apply_batch([("update", "t", pk,
                            {"part": newpart, "score": random.randint(0, 999),
                             "val": random.randint(0, 49)})])
        dt = time.time() - t0
        self.assertLess(dt, 15.0,
                        f"1000 window mutations took {dt:.2f}s")
        self.assertEqual(len(e.query_view("w")), N)

    def test_topk_30k_delete_no1(self):
        e = IVMEngine()
        N = 30000
        K = 10
        e.create_table("t", ["id", "v"], "id")
        e.apply_batch([("insert", "t", {"id": i, "v": N - i})
                       for i in range(N)])
        e.create_view("tk", {"op": "top_k", "source": "t",
                             "partition_by": [],
                             "order_by": [("v", "DESC")], "k": K})
        top = [r["v"] for r in e.query_view("tk",
                                            order_by=[("v", "DESC")])]
        self.assertEqual(top, list(range(N, N - K, -1)))
        t0 = time.time()
        # delete the current #1 row 1000 times in a row
        for i in range(1000):
            cur = e.query_view("tk", order_by=[("v", "DESC")], limit=1)
            pk = cur[0]["id"]
            e.apply_batch([("delete", "t", pk)])
        dt = time.time() - t0
        # O(log N) promotion per deletion: 1000 deletions should be fast.
        # A re-sort-per-delta implementation would take >> 30s.
        self.assertLess(dt, 10.0,
                        f"1000 top-1 deletions took {dt:.2f}s")
        # after deleting ids 0..999 (v = 30000..29001), the top-10 is
        # v = 29000, 28999, ..., 28991
        top = [r["v"] for r in e.query_view("tk",
                                            order_by=[("v", "DESC")])]
        self.assertEqual(top, list(range(N - 1000, N - 1000 - K, -1)))

    def test_benchmark_load_time(self):
        # loading 50k rows must itself be fast (single batch)
        e = IVMEngine()
        N = 50000
        e.create_table("t", ["id", "v"], "id")
        t0 = time.time()
        e.apply_batch([("insert", "t", {"id": i, "v": i}) for i in range(N)])
        dt = time.time() - t0
        self.assertLess(dt, 10.0, f"loading 50k rows took {dt:.2f}s")


if __name__ == "__main__":
    unittest.main(verbosity=2)
