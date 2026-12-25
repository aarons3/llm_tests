"""
Comprehensive self-verification suite for ivm_engine.py.

Covers:
  * all 9 operators + schema/constraint/dependency error semantics
  * intra-batch net semantics and atomic rollbacks
  * subscriber semantics (coalescing, topological order, once per batch)
  * cyclic recursive_union DRed deletions (self-supporting cycles + alt paths)
  * semi/anti joins, NULL semantics, type-safe equality
  * diamond DAG coalesced notifications
  * randomized differential oracle test across all 9 operators
  * scale benchmarks proving O(delta) maintenance

stdlib only.
"""

import random
import time
import unittest
from collections import Counter

from ivm_engine import (
    IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError,
    vkey, skey, _eval_expr, _compile_pred, _pred_ok, _order_key, _col_asc_key,
)


def canon(row_dict, cols):
    """Canonical multiset key for a row dict."""
    return tuple((c, vkey(row_dict[c])) for c in cols)


def bag_of(rows, cols):
    return Counter(canon(r, cols) for r in rows)


# ===========================================================================
# Reference oracle: recomputes every view from scratch (naive interpreter).
# ===========================================================================

class Oracle:
    @staticmethod
    def _norm_expr(e):
        if isinstance(e, str):
            return ("col", e)
        tag = e[0]
        if tag in ("col", "lit"):
            return e
        if tag == "coalesce":
            return (tag,) + tuple(Oracle._norm_expr(x) for x in e[1:])
        return (tag, Oracle._norm_expr(e[1]), Oracle._norm_expr(e[2]))
    def __init__(self):
        self.tables = {}          # name -> {pk_key: row tuple}
        self.schemas = {}         # name -> (cols, is_view, spec_or_pk)
        self.view_order = []

    def create_table(self, name, cols, pk):
        self.tables[name] = {}
        self.schemas[name] = (list(cols), False, pk)

    def apply_ops(self, ops):
        for op in ops:
            tag = op[0]
            t, pk = self.schemas[op[1]][0], self.tables[op[1]]
            cols = self.schemas[op[1]][0]
            pki = cols.index(self.schemas[op[1]][2])
            if tag == "insert":
                pk_key = vkey(op[2][cols[pki]])
                pk[pk_key] = tuple(op[2].get(c) for c in cols)
            elif tag == "update":
                k = vkey(op[2])
                old = pk[k]
                pk[k] = tuple(op[3][c] if c in op[3] else old[i]
                              for i, c in enumerate(cols))
            elif tag == "delete":
                pk.pop(vkey(op[2]))

    def bag(self, name):
        cols, is_view, _ = self.schemas[name]
        if not is_view:
            return Counter(self.tables[name].values())
        return self.view_bag(name, self.schemas[name][2])

    def _rows_of(self, name):
        """list of row tuples with multiplicity flattened (for ordered ops)"""
        b = self.bag(name)
        out = []
        for r, c in b.items():
            out.extend([r] * c)
        return out

    def _cols(self, name):
        return self.schemas[name][0]

    def _skeyrow(self, cols, order_by, row):
        idx_dirs = [(cols.index(c), d.upper() == "DESC") for c, d in order_by]
        seen = {cols.index(c) for c, _ in order_by}
        tie = [i for i in range(len(cols)) if i not in seen]
        return _order_key(row, idx_dirs, tie)

    def view_bag(self, name, spec):
        op = spec["op"]
        if op == "filter":
            src = spec["source"]
            cols = self._cols(src)
            preds = [(cols.index(c), _compile_pred(o, val))
                     for c, o, val in spec["where"]]
            out = Counter()
            for r, c in self.bag(src).items():
                if all(f(r[i]) for i, f in preds):
                    out[r] += c
            return out
        if op == "project":
            src = spec["source"]
            scols = self._cols(src)
            exprs = [Oracle._norm_expr(e) for e in spec["columns"].values()]
            out = Counter()
            for r, c in self.bag(src).items():
                lk = lambda n: r[scols.index(n)]
                p = tuple(_eval_expr(e, lk) for e in exprs)
                out[p] += c
            return out
        if op == "distinct":
            return Counter({r: 1 for r in self.bag(spec["source"])})
        if op == "join":
            L, R = spec["left"], spec["right"]
            how = spec.get("how", "inner")
            lp = spec.get("left_prefix", "")
            rp = spec.get("right_prefix", "")
            lcols, rcols = self._cols(L), self._cols(R)
            pairs = [(lcols.index(lc), rcols.index(rc)) for lc, rc in spec["on"]]
            lb, rb = self.bag(L), self.bag(R)
            out = Counter()
            for lr, ml in lb.items():
                matched = False
                for rr, mr in rb.items():
                    if all(lr[li] is not None and rr[ri] is not None
                           and vkey(lr[li]) == vkey(rr[ri]) for li, ri in pairs):
                        matched = True
                        if how in ("inner", "left"):
                            out[lr + rr] += ml * mr
                if not matched:
                    if how == "left":
                        out[lr + (None,) * len(rcols)] += ml
                    elif how == "anti":
                        out[lr] += ml
            if how == "semi":
                out = Counter()
                for lr, ml in lb.items():
                    if any(lr[li] is not None and rr[ri] is not None
                           and vkey(lr[li]) == vkey(rr[ri])
                           for rr in rb for li, ri in pairs):
                        out[lr] += ml
            return out
        if op == "aggregate":
            src = spec["source"]
            scols = self._cols(src)
            gb = [scols.index(c) for c in spec.get("group_by", [])]
            aggs = list(spec["aggs"].values())
            rows = self._rows_of(src)
            groups = {}
            if not gb:
                groups[()] = []
            for r in rows:
                g = tuple(vkey(r[i]) for i in gb)
                groups.setdefault(g, []).append(r)
            out = Counter()
            for g, rowsg in groups.items():
                vals = []
                for func, col in aggs:
                    func = func.upper()
                    if func == "COUNT" and col == "*":
                        vals.append(len(rowsg))
                        continue
                    j = None if col == "*" else scols.index(col)
                    vs = [r[j] for r in rowsg if r[j] is not None]
                    if func == "COUNT":
                        vals.append(len(vs))
                    elif not vs:
                        vals.append(None)
                    elif func == "SUM":
                        vals.append(sum(vs))
                    elif func == "AVG":
                        vals.append(sum(vs) / len(vs))
                    elif func == "MIN":
                        vals.append(min(vs, key=skey))
                    else:
                        vals.append(max(vs, key=skey))
                grow = tuple(rowsg[0][i] for i in gb) + tuple(vals) if gb else tuple(vals)
                ok = True
                for (c, o, val) in (spec.get("having") or []):
                    idx = len(gb) + list(spec["aggs"].keys()).index(c)
                    if not _compile_pred(o, val)(grow[idx]):
                        ok = False
                        break
                if ok:
                    out[grow] += 1
            return out
        if op == "union_all":
            out = Counter()
            for s in spec["sources"]:
                out += self.bag(s)
            return out
        if op == "recursive_union":
            base_cols = self._cols(spec["base"])
            step_cols = self._cols(spec["step_right"])
            rp = spec.get("rec_prefix", "rec_")
            sp = spec.get("step_prefix", "step_")
            on = [(base_cols.index(rc), step_cols.index(sc)) for rc, sc in spec["on"]]
            exprs = [Oracle._norm_expr(e)
                     for e in spec["project"].values()]
            R = set(r for r in self.bag(spec["base"]))
            step = set(self.bag(spec["step_right"]))
            changed = True
            while changed:
                changed = False
                for r in list(R):
                    for s in step:
                        if all(r[ri] is not None and s[si] is not None
                               and vkey(r[ri]) == vkey(s[si]) for ri, si in on):
                            lk = lambda n: (r[base_cols.index(n[len(rp):])]
                                            if n.startswith(rp)
                                            else s[step_cols.index(n[len(sp):])])
                            c = tuple(_eval_expr(e, lk) for e in exprs)
                            if c not in R:
                                R.add(c)
                                changed = True
            return Counter({r: 1 for r in R})
        if op == "window":
            src = spec["source"]
            scols = self._cols(src)
            pb = [scols.index(c) for c in spec.get("partition_by", [])]
            ob = spec["order_by"]
            wins = list(spec["windows"].items())
            parts = {}
            for r, c in self.bag(src).items():
                pk = tuple(vkey(r[i]) for i in pb)
                parts.setdefault(pk, []).extend([r] * c)
            out = Counter()
            for pk, rows in parts.items():
                rows.sort(key=lambda r: self._skeyrow(scols, ob, r))
                n = len(rows)
                for idx, r in enumerate(rows):
                    vals = []
                    for _key, (func, col) in wins:
                        func = func.upper()
                        j = None if col is None else scols.index(col)
                        if func == "ROW_NUMBER":
                            vals.append(idx + 1)
                        elif func == "RANK":
                            def okey(x):
                                dirs = [(scols.index(c), d.upper() == "DESC")
                                        for c, d in ob]
                                return _order_key(x, dirs, [])
                            start = idx
                            while start > 0 and okey(rows[start - 1]) == okey(rows[idx]):
                                start -= 1
                            vals.append(start + 1)
                        elif func == "DENSE_RANK":
                            def okey2(x):
                                dirs = [(scols.index(c), d.upper() == "DESC")
                                        for c, d in ob]
                                return _order_key(x, dirs, [])
                            seen_keys = []
                            for k in range(idx + 1):
                                k2 = okey2(rows[k])
                                if k2 not in seen_keys:
                                    seen_keys.append(k2)
                            vals.append(len(seen_keys))
                        elif func == "RUNNING_SUM":
                            vs = [rows[k][j] for k in range(idx + 1) if rows[k][j] is not None]
                            vals.append(sum(vs) if vs else None)
                        elif func == "LAG":
                            vals.append(None if idx == 0 else rows[idx - 1][j])
                        else:
                            vals.append(None if idx == n - 1 else rows[idx + 1][j])
                    out[r + tuple(vals)] += 1
            return out
        if op == "top_k":
            src = spec["source"]
            scols = self._cols(src)
            pb = [scols.index(c) for c in spec.get("partition_by", [])]
            parts = {}
            for r, c in self.bag(src).items():
                pk = tuple(vkey(r[i]) for i in pb)
                parts.setdefault(pk, []).extend([r] * c)
            out = Counter()
            k = spec["k"]
            for pk, rows in parts.items():
                rows.sort(key=lambda r: self._skeyrow(scols, spec["order_by"], r))
                for r in rows[:k]:
                    out[r] += 1
            return out
        raise AssertionError("unknown op " + op)


def random_view_specs(eng_oracle_cols):
    pass


# ===========================================================================
# Targeted correctness tests
# ===========================================================================

class TestSchema(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["a", "b", "c"], "a")

    def test_bad_tables(self):
        with self.assertRaises(SchemaError):
            self.e.create_table("", ["x"], "x")
        with self.assertRaises(SchemaError):
            self.e.create_table("t", ["x"], "x")            # dup
        with self.assertRaises(SchemaError):
            self.e.create_table("u", [], "x")
        with self.assertRaises(SchemaError):
            self.e.create_table("u", ["x", "x"], "x")
        with self.assertRaises(SchemaError):
            self.e.create_table("u", ["x"], "y")

    def test_columns(self):
        self.assertEqual(self.e.table_columns("t"), ["a", "b", "c"])
        with self.assertRaises(SchemaError):
            self.e.table_columns("nope")
        with self.assertRaises(SchemaError):
            self.e.view_columns("t")
        with self.assertRaises(SchemaError):
            self.e.create_view("", {"op": "distinct", "source": "t"})
        self.e.create_view("v", {"op": "distinct", "source": "t"})
        with self.assertRaises(SchemaError):
            self.e.create_view("v", {"op": "distinct", "source": "t"})
        with self.assertRaises(SchemaError):
            self.e.create_view("w", {"op": "bogus", "source": "t"})
        with self.assertRaises(SchemaError):
            self.e.create_view("w", {"op": "distinct", "source": "nope"})

    def test_dependencies(self):
        self.e.create_view("v1", {"op": "distinct", "source": "t"})
        self.e.create_view("v2", {"op": "distinct", "source": "v1"})
        with self.assertRaises(DependencyError):
            self.e.drop_view("v1")
        self.e.drop_view("v2")
        self.e.drop_view("v1")
        with self.assertRaises(SchemaError):
            self.e.drop_view("v1")
        self.assertEqual(self.e.apply_batch([]), 1)


class TestOps(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["a", "b"], "a")

    def test_versions_and_constraints(self):
        self.assertEqual(self.e.apply_batch([]), 1)
        self.assertEqual(self.e.apply_batch([]), 2)
        self.assertEqual(self.e.apply_batch([("insert", "t", {"a": 1, "b": 2})]), 3)
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"a": 1})])          # dup pk
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"b": 5})])          # missing pk
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"a": None})])       # None pk
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("insert", "t", {"zz": 1})])         # unknown col
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("update", "t", 9, {})])             # missing pk
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("delete", "t", 9)])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("update", "t", 1, {"a": 2})])       # pk change
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("frobnicate", "t", 1)])
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("insert", "nope", {"a": 1})])
        # True vs 1 pk distinctness (type-safe equality applies to PKs)
        self.e.apply_batch([("insert", "t", {"a": True, "b": 3})])
        self.e.create_view("v", {"op": "distinct", "source": "t"})
        self.assertEqual(len(self.e.query_view("v")), 2)
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"a": 1.0, "b": 4})])  # 1.0 == 1

    def test_net_batch(self):
        self.e.apply_batch([("insert", "t", {"a": 1, "b": 2})])
        e2 = IVMEngine()
        e2.create_table("t", ["a", "b"], "a")
        e2.apply_batch([("insert", "t", {"a": 1, "b": 9}),
                        ("update", "t", 1, {"b": 5}),
                        ("delete", "t", 1)])
        # net-zero for a fresh view must produce no delta
        e2.create_view("v", {"op": "distinct", "source": "t"})
        seen = []
        e2.subscribe("v", lambda n, p: seen.append(p))
        e2.apply_batch([("insert", "t", {"a": 1, "b": 2}),
                        ("update", "t", 1, {"b": 3}),
                        ("delete", "t", 1)])
        self.assertEqual(seen, [])
        e2.apply_batch([("insert", "t", {"a": 1, "b": 2})])
        self.assertEqual(len(seen), 1)


class TestAtomicity(unittest.TestCase):
    def test_rollback(self):
        e = IVMEngine()
        e.create_table("t", ["a", "b"], "a")
        e.apply_batch([("insert", "t", {"a": 1, "b": 1}),
                       ("insert", "t", {"a": 2, "b": 2})])
        e.create_view("v", {"op": "distinct", "source": "t"})
        e.create_view("v2", {"op": "distinct", "source": "v"})
        seen = []
        e.subscribe("v", lambda n, p: seen.append(("v", p)))
        e.subscribe("v2", lambda n, p: seen.append(("v2", p)))
        before = e.query_view("v", order_by=[("a", "ASC")])
        v_before = e.version
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"a": 3, "b": 3}),
                           ("delete", "t", 1),
                           ("insert", "t", {"a": 2})])   # dup pk 2 -> boom
        self.assertEqual(e.query_view("v", order_by=[("a", "ASC")]), before)
        self.assertEqual(e.version, v_before)
        self.assertEqual(seen, [])
        # state usable afterwards
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(len(seen), 2)
        rows = e.query_view("v", order_by=[("a", "ASC")])
        self.assertEqual([r["a"] for r in rows], [2])   # insert-3 was rolled back

    def test_defensive_copy(self):
        e = IVMEngine()
        e.create_table("t", ["a", "b"], "a")
        row = {"a": 1, "b": 7}
        e.apply_batch([("insert", "t", row)])
        row["b"] = "mutated"
        row["a"] = 99
        e.create_view("v", {"op": "distinct", "source": "t"})
        r0 = e.query_view("v")[0]
        r0["a"] = 999
        self.assertEqual(e.query_view("v")[0]["a"], 1)
        seen = []
        e.subscribe("v", lambda n, p: seen.append(p))
        e.apply_batch([("insert", "t", {"a": 2, "b": 2})])
        d = seen[0][0][1]
        d["a"] = -1
        self.assertEqual([r["a"] for r in e.query_view("v", order_by=[("a", "ASC")])], [1, 2])


# ---------------------------------------------------------------------------
# filter
# ---------------------------------------------------------------------------

class TestFilter(unittest.TestCase):
    def test_null_semantics_ops(self):
        e = IVMEngine()
        e.create_table("t", ["a", "b"], "a")
        e.apply_batch([
            ("insert", "t", {"a": 1, "b": 5}),
            ("insert", "t", {"a": 2, "b": None}),
            ("insert", "t", {"a": 3, "b": 5}),
        ])
        for op in ("=", "!=", "<", "<=", ">", ">="):
            nm = "n_" + op.replace("=", "e")
            e.create_view(nm, {"op": "filter", "source": "t",
                               "where": [("b", op, 5)]})
            want = {"=": [1, 3], "!=": [], "<": [], "<=": [1, 3],
                    ">": [], ">=": [1, 3]}[op]
            self.assertEqual(sorted(r["a"] for r in e.query_view(nm)),
                             want, op)

    def test_all_preds(self):
        e = IVMEngine()
        e.create_table("t", ["a", "b"], "a")
        e.apply_batch([
            ("insert", "t", {"a": 1, "b": 5}),
            ("insert", "t", {"a": 2, "b": None}),
            ("insert", "t", {"a": 3, "b": 9}),
        ])
        for op, want in [("=", [1]), ("!=", [3]), ("<", []), ("<=", [1]),
                         (">", [3]), (">=", [1, 3])]:
            name = "f_" + op.replace("=", "eq")
            e.create_view(name, {"op": "filter", "source": "t", "where": [("b", op, 5)]})
            self.assertEqual(sorted(r["a"] for r in e.query_view(name)), want, op)
        e.create_view("f_isnull", {"op": "filter", "source": "t", "where": [("b", "IS NULL", None)]})
        e.create_view("f_notnull", {"op": "filter", "source": "t", "where": [("b", "IS NOT NULL", None)]})
        e.create_view("f_in", {"op": "filter", "source": "t", "where": [("b", "IN", [1, 9])]})
        e.create_view("f_nul_eq", {"op": "filter", "source": "t", "where": [("b", "=", None)]})
        e.create_view("f_nul_ne", {"op": "filter", "source": "t", "where": [("b", "!=", None)]})
        self.assertEqual([r["a"] for r in e.query_view("f_isnull")], [2])
        self.assertEqual(sorted(r["a"] for r in e.query_view("f_notnull")), [1, 3])
        self.assertEqual([r["a"] for r in e.query_view("f_in")], [3])
        self.assertEqual(e.query_view("f_nul_eq"), [])
        self.assertEqual(e.query_view("f_nul_ne"), [])
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "filter", "source": "t", "where": [("b", "~", 1)]})
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "filter", "source": "t", "where": [("b", "IN", 5)]})
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "filter", "source": "t", "where": [("zz", "=", 5)]})

    def test_bool_int(self):
        e = IVMEngine()
        e.create_table("t", ["a", "b"], "a")
        e.apply_batch([
            ("insert", "t", {"a": 1, "b": True}),
            ("insert", "t", {"a": 2, "b": 1}),
        ])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("b", "=", 1)]})
        self.assertEqual([r["a"] for r in e.query_view("f")], [2])
        e.create_view("g", {"op": "filter", "source": "t", "where": [("b", "=", True)]})
        self.assertEqual([r["a"] for r in e.query_view("g")], [1])

    def test_incremental(self):
        e = IVMEngine()
        e.create_table("t", ["a", "b"], "a")
        e.create_view("f", {"op": "filter", "source": "t", "where": [("b", ">", 10)]})
        e.apply_batch([("insert", "t", {"a": 1, "b": 20}),
                       ("insert", "t", {"a": 2, "b": 5})])
        self.assertEqual([r["a"] for r in e.query_view("f")], [1])
        e.apply_batch([("update", "t", 2, {"b": 30})])
        self.assertEqual(sorted(r["a"] for r in e.query_view("f")), [1, 2])
        e.apply_batch([("update", "t", 1, {"b": 1})])
        self.assertEqual([r["a"] for r in e.query_view("f")], [2])


# ---------------------------------------------------------------------------
# project
# ---------------------------------------------------------------------------

class TestProject(unittest.TestCase):
    def test_exprs(self):
        e = IVMEngine()
        e.create_table("t", ["id", "a", "b"], "id")
        e.apply_batch([
            ("insert", "t", {"id": 1, "a": 6, "b": 3}),
            ("insert", "t", {"id": 2, "a": None, "b": 3}),
            ("insert", "t", {"id": 3, "a": 5, "b": 0}),
        ])
        e.create_view("p", {"op": "project", "source": "t", "columns": {
            "s": ("add", "a", "b"),
            "d": ("div", ("col", "a"), ("col", "b")),
            "d0": ("div", "a", ("lit", 0)),
            "m": ("mul", ("lit", 2), "a"),
            "c": ("coalesce", "a", ("lit", -1)),
            "shorthand": "b",
            "sub": ("sub", ("col", "a"), ("lit", 1)),
        }})
        rows = e.query_view("p", order_by=[("shorthand", "ASC"), ("s", "ASC")])
        # order: b=0 (id3), then b=3 rows with s asc (9 then None last)
        self.assertEqual(rows[0]["shorthand"], 0)
        self.assertEqual(rows[0]["s"], 5)
        self.assertIsNone(rows[0]["d"])       # div by 0 -> None (b=0)
        self.assertIsNone(rows[0]["d0"])      # div by 0 -> None
        self.assertEqual(rows[0]["m"], 10)
        self.assertEqual(rows[0]["c"], 5)
        self.assertEqual(rows[0]["sub"], 4)
        self.assertEqual(rows[1]["s"], 9)
        self.assertEqual(rows[1]["d"], 2.0)
        self.assertEqual(rows[1]["c"], 6)
        self.assertIsNone(rows[2]["s"])       # None operand -> None
        self.assertIsNone(rows[2]["d"])
        self.assertEqual(rows[2]["c"], -1)
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(len(e.query_view("p")), 2)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "project", "source": "t", "columns": {}})
        with self.assertRaises(SchemaError):
            e.create_view("bad2", {"op": "project", "source": "t",
                                   "columns": {"x": ("col", "zz")}})
        with self.assertRaises(SchemaError):
            e.create_view("bad3", {"op": "project", "source": "t",
                                   "columns": {"x": ("bogus", 1)}})

    def test_dup_collapse(self):
        e = IVMEngine()
        e.create_table("t", ["a", "b"], "a")
        e.apply_batch([("insert", "t", {"a": 1, "b": 2}),
                       ("insert", "t", {"a": 2, "b": 1})])
        e.create_view("p", {"op": "project", "source": "t",
                            "columns": {"z": ("add", "a", "b")}})
        self.assertEqual(len(e.query_view("p")), 2)   # bag multiplicity kept


# ---------------------------------------------------------------------------
# distinct
# ---------------------------------------------------------------------------

class TestDistinct(unittest.TestCase):
    def test_bag_counts(self):
        e = IVMEngine()
        e.create_table("t", ["a", "b"], "a")
        e.create_view("d", {"op": "distinct", "source": "t"})
        e.apply_batch([("insert", "t", {"a": 1, "b": 5}),
                       ("insert", "t", {"a": 2, "b": 5})])
        self.assertEqual(len(e.query_view("d")), 2)     # distinct on whole row
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(len(e.query_view("d")), 1)
        e.apply_batch([("update", "t", 2, {"b": 7})])
        self.assertEqual(len(e.query_view("d")), 1)
        e.apply_batch([("delete", "t", 2)])
        self.assertEqual(e.query_view("d"), [])
        e.apply_batch([("insert", "t", {"a": 3, "b": None}),
                       ("insert", "t", {"a": 4, "b": None})])
        self.assertEqual(len(e.query_view("d")), 2)
        e.create_view("dp", {"op": "project", "source": "t",
                             "columns": {"z": "b"}})
        e.create_view("dpd", {"op": "distinct", "source": "dp"})
        self.assertEqual(len(e.query_view("dpd")), 1)   # both None collapse


# ---------------------------------------------------------------------------
# joins
# ---------------------------------------------------------------------------

class TestJoin(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("L", ["lid", "k", "x"], "lid")
        self.e.create_table("R", ["rid", "k", "y"], "rid")
        self.e.apply_batch([
            ("insert", "L", {"lid": 1, "k": 10, "x": "a"}),
            ("insert", "L", {"lid": 2, "k": 10, "x": "b"}),
            ("insert", "L", {"lid": 3, "k": None, "x": "c"}),
            ("insert", "L", {"lid": 4, "k": 20, "x": "d"}),
            ("insert", "R", {"rid": 101, "k": 10, "y": "p"}),
            ("insert", "R", {"rid": 102, "k": 10, "y": "q"}),
            ("insert", "R", {"rid": 103, "k": 30, "y": "r"}),
            ("insert", "R", {"rid": 104, "k": None, "y": "s"}),
        ])

    def cols(self, v):
        return self.e.view_columns(v)

    def test_inner(self):
        e = self.e
        e.create_view("j", {"op": "join", "left": "L", "right": "R",
                            "on": [("k", "k")],
                            "left_prefix": "l_", "right_prefix": "r_"})
        self.assertEqual(self.cols("j"),
                         ["l_lid", "l_k", "l_x", "r_rid", "r_k", "r_y"])
        rows = e.query_view("j", order_by=[("l_lid", "ASC"), ("r_rid", "ASC")])
        self.assertEqual([(r["l_lid"], r["r_rid"]) for r in rows],
                         [(1, 101), (1, 102), (2, 101), (2, 102)])
        # multiplicity m_L * m_R
        e.apply_batch([("insert", "R", {"rid": 105, "k": 10, "y": "t"})])
        self.assertEqual(len(e.query_view("j")), 3 * 2)

    def test_left(self):
        e = self.e
        e.create_view("j", {"op": "join", "left": "L", "right": "R",
                            "on": [("k", "k")], "how": "left",
                            "left_prefix": "l_", "right_prefix": "r_"})
        self.assertEqual(self.cols("j"),
                         ["l_lid", "l_k", "l_x", "r_rid", "r_k", "r_y"])
        rows = e.query_view("j", order_by=[("l_lid", "ASC"), ("r_rid", "ASC")])
        self.assertEqual(
            [(r["l_lid"], r["r_rid"]) for r in rows],
            [(1, 101), (1, 102), (2, 101), (2, 102),
             (3, None), (4, None)])
        self.assertIsNone(rows[4]["r_y"])
        # NULL flip: give lid=4 a partner
        e.apply_batch([("insert", "R", {"rid": 106, "k": 20, "y": "u"})])
        rows = e.query_view("j", order_by=[("l_lid", "ASC"), ("r_rid", "ASC")])
        self.assertEqual([(r["l_lid"], r["r_rid"]) for r in rows],
                         [(1, 101), (1, 102), (2, 101), (2, 102),
                          (3, None), (4, 106)])
        # remove the only partner -> flips back to NULL padded
        e.apply_batch([("delete", "R", 106)])
        rows = e.query_view("j", order_by=[("l_lid", "ASC")])
        self.assertEqual([r["r_rid"] for r in rows if r["l_lid"] == 4], [None])

    def test_semi_anti(self):
        e = self.e
        e.create_view("semi", {"op": "join", "left": "L", "right": "R",
                               "on": [("k", "k")], "how": "semi"})
        e.create_view("anti", {"op": "join", "left": "L", "right": "R",
                               "on": [("k", "k")], "how": "anti"})
        self.assertEqual(self.cols("semi"), ["lid", "k", "x"])
        self.assertEqual(sorted(r["lid"] for r in e.query_view("semi")), [1, 2])
        self.assertEqual(sorted(r["lid"] for r in e.query_view("anti")), [3, 4])
        # bag multiplicity of left preserved, regardless of #right matches
        e.apply_batch([("insert", "R", {"rid": 107, "k": 10, "y": "z"})])
        self.assertEqual(sorted(r["lid"] for r in e.query_view("semi")), [1, 2])
        # all right matches for k=10 gone -> semi empties k=10, anti gains
        e.apply_batch([("delete", "R", 101), ("delete", "R", 102),
                       ("delete", "R", 107)])
        self.assertEqual(sorted(r["lid"] for r in e.query_view("semi")), [])
        self.assertEqual(sorted(r["lid"] for r in e.query_view("anti")),
                         [1, 2, 3, 4])
        # multi-column on
        e.create_view("mj", {"op": "join", "left": "L", "right": "R",
                             "on": [("k", "k"), ("x", "y")], "how": "semi"})
        self.assertEqual(e.query_view("mj"), [])

    def test_self_join_and_errors(self):
        e = self.e
        e.create_view("sj", {"op": "join", "left": "L", "right": "L",
                             "on": [("k", "k")],
                             "left_prefix": "a_", "right_prefix": "b_"})
        rows = e.query_view("sj")
        self.assertEqual(len(rows), 5)   # k=10: 2x2, k=20: 1x1, None never matches
        with self.assertRaises(SchemaError):
            e.create_view("x", {"op": "join", "left": "L", "right": "R",
                                "on": [("k", "k")]})   # k/k column collision
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "join", "left": "L", "right": "R",
                                  "on": [("k", "zz")]})
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "join", "left": "L", "right": "R", "on": []})

    def test_self_join_incremental(self):
        e = self.e
        e.create_view("sj", {"op": "join", "left": "L", "right": "L",
                             "on": [("k", "k")],
                             "left_prefix": "a_", "right_prefix": "b_"})
        self.assertEqual(len(e.query_view("sj")), 5)
        # updating one side = updating both (self join): k=20 row gains partner
        e.apply_batch([("insert", "L", {"lid": 5, "k": 20, "x": "e"})])
        # k=20 now has 2 left rows -> 4 pairs; k=10: 4 pairs; total 8
        self.assertEqual(len(e.query_view("sj")), 8)
        e.apply_batch([("delete", "L", 5)])
        self.assertEqual(len(e.query_view("sj")), 5)

    def test_three_way(self):
        e = self.e
        e.create_table("M", ["mid", "lk", "rk"], "mid")
        e.apply_batch([("insert", "M", {"mid": 1, "lk": 1, "rk": 101}),
                       ("insert", "M", {"mid": 2, "lk": 1, "rk": 101})])
        e.create_view("j1", {"op": "join", "left": "M", "right": "L",
                             "on": [("lk", "lid")]})
        e.create_view("j2", {"op": "join", "left": "j1", "right": "R",
                             "on": [("rk", "rid")], "right_prefix": "Q_"})
        self.assertEqual(len(e.query_view("j2")), 2)
        e.apply_batch([("delete", "L", 1)])
        self.assertEqual(e.query_view("j2"), [])

    def test_numeric_eq(self):
        e = self.e
        e.create_table("N", ["n", "k"], "n")
        e.apply_batch([("insert", "N", {"n": 1, "k": 1.0}),
                       ("insert", "N", {"n": 2, "k": True})])
        e.create_view("j", {"op": "join", "left": "N", "right": "R",
                            "on": [("k", "k")], "how": "inner",
                            "left_prefix": "n_", "right_prefix": "r_"})
        # 1.0 matches right k=10? no. add matching right rows
        e.apply_batch([("insert", "R", {"rid": 110, "k": 1, "y": "m"})])
        rows = e.query_view("j")
        self.assertEqual([r["n_n"] for r in rows], [1])   # 1.0 == 1 but not True


# ---------------------------------------------------------------------------
# aggregate
# ---------------------------------------------------------------------------

class TestAggregate(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "g", "v"], "id")
        self.e.apply_batch([
            ("insert", "t", {"id": 1, "g": "x", "v": 10}),
            ("insert", "t", {"id": 2, "g": "x", "v": None}),
            ("insert", "t", {"id": 3, "g": "y", "v": 5}),
            ("insert", "t", {"id": 4, "g": None, "v": 7}),
            ("insert", "t", {"id": 5, "g": None, "v": 2}),
        ])

    def test_grouped(self):
        e = self.e
        e.create_view("a", {"op": "aggregate", "source": "t",
                            "group_by": ["g"],
                            "aggs": {"c": ("COUNT", "*"), "cv": ("COUNT", "v"),
                                     "s": ("sum", "v"), "av": ("AVG", "v"),
                                     "mn": ("MIN", "v"), "mx": ("MAX", "v")}})
        self.assertEqual(e.view_columns("a"), ["g", "c", "cv", "s", "av", "mn", "mx"])
        rows = e.query_view("a", order_by=[("g", "ASC")])
        self.assertEqual([r["g"] for r in rows], ["x", "y", None])
        self.assertEqual(rows[0]["c"], 2)
        self.assertEqual(rows[0]["cv"], 1)
        self.assertEqual(rows[0]["s"], 10)
        self.assertEqual(rows[0]["av"], 10.0)
        self.assertEqual(rows[0]["mn"], 10)
        self.assertEqual(rows[0]["mx"], 10)
        self.assertEqual(rows[2]["s"], 9)
        # incremental: drop last non-None of group x
        e.apply_batch([("delete", "t", 1)])
        rows = e.query_view("a", order_by=[("g", "ASC")])
        self.assertIsNone(rows[0]["s"])
        self.assertIsNone(rows[0]["mx"])
        self.assertEqual(rows[0]["cv"], 0)
        self.assertEqual(rows[0]["c"], 1)
        # delete all None rows -> group vanishes
        e.apply_batch([("delete", "t", 2)])
        rows = e.query_view("a", order_by=[("g", "ASC")])
        self.assertEqual([r["g"] for r in rows], ["y", None])

    def test_global(self):
        e = self.e
        e.create_view("g", {"op": "aggregate", "source": "t", "group_by": [],
                            "aggs": {"c": ("COUNT", "*"), "mn": ("MIN", "v"),
                                     "mx": ("MAX", "v"), "s": ("SUM", "v")}})
        rows = e.query_view("g")
        self.assertEqual(rows[0]["c"], 5)
        self.assertEqual(rows[0]["mn"], 2)
        self.assertEqual(rows[0]["mx"], 10)
        e.apply_batch([("delete", "t", 1), ("delete", "t", 4),
                       ("delete", "t", 5)])
        rows = e.query_view("g")
        self.assertEqual(rows[0]["mn"], 5)
        self.assertEqual(rows[0]["mx"], 5)
        e.apply_batch([("delete", "t", 3)])
        rows = e.query_view("g")      # global agg row always present
        self.assertEqual(rows[0]["c"], 1)   # id=2 (v=None) still present
        self.assertIsNone(rows[0]["mn"])
        self.assertIsNone(rows[0]["s"])
        e.apply_batch([("insert", "t", {"id": 9, "g": "z", "v": -100})])
        self.assertEqual(e.query_view("g")[0]["mn"], -100)

    def test_having(self):
        e = self.e
        e.create_view("h", {"op": "aggregate", "source": "t",
                            "group_by": ["g"],
                            "aggs": {"c": ("COUNT", "*")},
                            "having": [("c", ">=", 2)]})
        self.assertEqual(sorted(str(r["g"]) for r in e.query_view("h")),
                         ["None", "x"])
        e.apply_batch([("delete", "t", 1)])   # x now count 1
        self.assertEqual([r["g"] for r in e.query_view("h")], [None])
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "aggregate", "source": "t",
                                  "group_by": ["g"], "aggs": {}, })
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "aggregate", "source": "t",
                                  "group_by": ["g"],
                                  "aggs": {"g": ("COUNT", "*")}})   # dup name
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "aggregate", "source": "t",
                                  "group_by": ["g"],
                                  "aggs": {"c": ("BOGUS", "v")}})


# ---------------------------------------------------------------------------
# union_all
# ---------------------------------------------------------------------------

class TestUnion(unittest.TestCase):
    def test_union(self):
        e = IVMEngine()
        e.create_table("a", ["x", "y"], "x")
        e.create_table("b", ["x", "y"], "x")
        e.apply_batch([("insert", "a", {"x": 1, "y": 1}),
                       ("insert", "b", {"x": 1, "y": 1})])
        e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        self.assertEqual(len(e.query_view("u")), 2)
        e.apply_batch([("delete", "a", 1)])
        self.assertEqual(len(e.query_view("u")), 1)
        with self.assertRaises(SchemaError):
            e.create_view("u2", {"op": "union_all", "sources": ["a"]})
        e.create_table("c", ["x", "z"], "x")
        with self.assertRaises(SchemaError):
            e.create_view("u3", {"op": "union_all", "sources": ["a", "c"]})


# ---------------------------------------------------------------------------
# recursive_union
# ---------------------------------------------------------------------------

class TestRecursive(unittest.TestCase):
    def setup_graph(self, nodes, edges):
        e = IVMEngine()
        e.create_table("node", ["n"], "n")
        e.create_table("edge", ["eid", "src", "dst"], "eid")
        ops = [("insert", "node", {"n": n}) for n in nodes]
        ops += [("insert", "edge", {"eid": i, "src": s, "dst": d})
                for i, (s, d) in enumerate(edges)]
        e.apply_batch(ops)
        e.create_view("cl", {"op": "recursive_union", "base": "node",
                             "step_right": "edge", "on": [("n", "src")],
                             "project": {"n": ("col", "step_dst")}})
        return e

    def reach(self, e):
        return sorted(r["n"] for r in e.query_view("cl"))

    def test_basic_dag(self):
        e = self.setup_graph(["A"], [("A", "B"), ("B", "C"), ("B", "D")])
        self.assertEqual(self.reach(e), ["A", "B", "C", "D"])
        e.apply_batch([("delete", "edge", 1)])   # B->C gone
        self.assertEqual(self.reach(e), ["A", "B", "D"])

    def test_self_supporting_cycle(self):
        e = self.setup_graph(["A"], [("A", "B"), ("B", "A")])
        self.assertEqual(self.reach(e), ["A", "B"])
        e.apply_batch([("delete", "node", "A")])
        self.assertEqual(self.reach(e), [])       # both must be retracted

    def test_self_loop(self):
        e = self.setup_graph(["A"], [("A", "A")])
        self.assertEqual(self.reach(e), ["A"])
        e.apply_batch([("delete", "edge", 0)])
        self.assertEqual(self.reach(e), ["A"])    # base fact survives
        e.apply_batch([("delete", "node", "A")])
        self.assertEqual(self.reach(e), [])

    def test_cycle_with_alternate_path(self):
        e = self.setup_graph(["A", "D"],
                             [("A", "B"), ("B", "C"), ("C", "B"), ("D", "B")])
        self.assertEqual(self.reach(e), ["A", "B", "C", "D"])
        e.apply_batch([("delete", "node", "A")])
        # B,C still supported via D
        self.assertEqual(self.reach(e), ["B", "C", "D"])
        e.apply_batch([("delete", "node", "D")])
        self.assertEqual(self.reach(e), [])       # self-supporting B<->C dies

    def test_cycle_edge_deletion(self):
        e = self.setup_graph(["A"], [("A", "B"), ("B", "A"), ("B", "C")])
        self.assertEqual(self.reach(e), ["A", "B", "C"])
        e.apply_batch([("delete", "edge", 1)])   # B->A gone; A still base
        self.assertEqual(self.reach(e), ["A", "B", "C"])
        e.apply_batch([("delete", "edge", 0)])   # A->B gone: B, C retract
        self.assertEqual(self.reach(e), ["A"])
        e.apply_batch([("insert", "edge", {"eid": 9, "src": "C", "dst": "B"})])
        self.assertEqual(self.reach(e), ["A"])   # no path from A to C

    def test_incremental_insert_edge(self):
        e = self.setup_graph(["A"], [("A", "B")])
        self.assertEqual(self.reach(e), ["A", "B"])
        e.apply_batch([("insert", "edge", {"eid": 5, "src": "B", "dst": "C"})])
        self.assertEqual(self.reach(e), ["A", "B", "C"])
        e.apply_batch([("insert", "node", {"n": "Z"}),
                       ("insert", "edge", {"eid": 6, "src": "Z", "dst": "Q"})])
        self.assertEqual(self.reach(e), ["A", "B", "C", "Q", "Z"])

    def test_project_with_join_cols(self):
        e = IVMEngine()
        e.create_table("node", ["n", "d"], "n")
        e.create_table("edge", ["eid", "src", "dst", "w"], "eid")
        e.apply_batch([("insert", "node", {"n": "A", "d": 0}),
                       ("insert", "edge", {"eid": 1, "src": "A", "dst": "B", "w": 3}),
                       ("insert", "edge", {"eid": 2, "src": "B", "dst": "C", "w": 4})])
        e.create_view("p", {"op": "recursive_union", "base": "node",
                            "step_right": "edge", "on": [("n", "src")],
                            "project": {"n": ("col", "step_dst"),
                                        "d": ("add", ("col", "rec_d"),
                                             ("col", "step_w"))}})
        rows = e.query_view("p", order_by=[("n", "ASC")])
        self.assertEqual([(r["n"], r["d"]) for r in rows],
                         [("A", 0), ("B", 3), ("C", 7)])
        e.apply_batch([("insert", "edge", {"eid": 3, "src": "A", "dst": "C", "w": 1})])
        rows = e.query_view("p", order_by=[("n", "ASC"), ("d", "ASC")])
        self.assertEqual([(r["n"], r["d"]) for r in rows],
                         [("A", 0), ("B", 3), ("C", 1), ("C", 7)])  # distinct rows

    def test_runaway_growth_guard(self):
        e = IVMEngine()
        e.create_table("node", ["n", "d"], "n")
        e.create_table("edge", ["eid", "src", "dst"], "eid")
        e.apply_batch([("insert", "node", {"n": "A", "d": 0}),
                       ("insert", "edge", {"eid": 1, "src": "A", "dst": "A"})])
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "recursive_union", "base": "node",
                                  "step_right": "edge", "on": [("n", "src")],
                                  "max_iterations": 50,
                                  "project": {"n": ("col", "step_dst"),
                                              "d": ("add", ("col", "rec_d"),
                                                    ("lit", 1))}})
        # view not registered on failure: engine remains usable
        e.apply_batch([("insert", "node", {"n": "B", "d": 2})])
        e.create_view("ok", {"op": "recursive_union", "base": "node",
                             "step_right": "edge", "on": [("n", "src")],
                             "project": {"n": ("col", "step_dst"),
                                         "d": ("coalesce", ("col", "step_dst"),
                                               ("col", "rec_d"))}})
        # incremental runaway also guarded
        with self.assertRaises(SchemaError):
            e.create_view("bad2", {"op": "recursive_union", "base": "node",
                                   "step_right": "edge", "on": [("n", "src")],
                                   "max_iterations": 500,
                                   "project": {"n": ("col", "step_dst"),
                                               "d": ("add", ("col", "rec_d"),
                                                     ("lit", 1))}})

    def test_schema_errors(self):
        e = IVMEngine()
        e.create_table("node", ["n"], "n")
        e.create_table("edge", ["src", "dst"], "src")
        e.create_table("edge2", ["src", "n"], "src")   # 'n' collides with base col
        with self.assertRaises(SchemaError):
            e.create_view("x", {"op": "recursive_union", "base": "node",
                                "step_right": "edge", "on": [("n", "src")],
                                "project": {"WRONG": ("col", "step_dst")}})
        with self.assertRaises(SchemaError):
            e.create_view("x2", {"op": "recursive_union", "base": "node",
                                 "step_right": "edge2", "on": [("n", "src")],
                                 "rec_prefix": "", "step_prefix": "",
                                 "project": {"n": ("col", "n")}})  # merged 'n' collision
        with self.assertRaises(SchemaError):
            e.create_view("x3", {"op": "recursive_union", "base": "node",
                                 "step_right": "edge", "on": [("zz", "src")],
                                 "project": {"n": ("col", "dst")}})


# ---------------------------------------------------------------------------
# window
# ---------------------------------------------------------------------------

class TestWindow(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "p", "v"], "id")
        self.e.apply_batch([
            ("insert", "t", {"id": 1, "p": "a", "v": 10}),
            ("insert", "t", {"id": 2, "p": "a", "v": 10}),
            ("insert", "t", {"id": 3, "p": "a", "v": 20}),
            ("insert", "t", {"id": 4, "p": "b", "v": 5}),
        ])

    def test_all_funcs(self):
        e = self.e
        e.create_view("w", {"op": "window", "source": "t",
                            "partition_by": ["p"],
                            "order_by": [("v", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "rk": ("RANK", None),
                                        "dr": ("DENSE_RANK", None),
                                        "rs": ("RUNNING_SUM", "v"),
                                        "lag": ("LAG", "id"),
                                        "lead": ("LEAD", "id")}})
        self.assertEqual(e.view_columns("w"),
                         ["id", "p", "v", "rn", "rk", "dr", "rs", "lag", "lead"])
        rows = e.query_view("w", order_by=[("p", "ASC"), ("v", "ASC"), ("id", "ASC")])
        self.assertEqual([(r["id"], r["rn"], r["rk"], r["dr"], r["rs"],
                           r["lag"], r["lead"]) for r in rows],
                         [(1, 1, 1, 1, 10, None, 2),
                          (2, 2, 1, 1, 20, 1, 3),
                          (3, 3, 3, 2, 40, 2, None),
                          (4, 1, 1, 1, 5, None, None)])
        # incremental: insert new low row in partition a
        e.apply_batch([("insert", "t", {"id": 5, "p": "a", "v": 1})])
        rows = e.query_view("w", order_by=[("p", "ASC"), ("v", "ASC"), ("id", "ASC")])
        self.assertEqual([r["rn"] for r in rows if r["p"] == "a"], [1, 2, 3, 4])
        self.assertEqual([r["id"] for r in rows if r["p"] == "a"], [5, 1, 2, 3])
        # delete partition b entirely
        e.apply_batch([("delete", "t", 4)])
        self.assertEqual(sorted(set(r["p"] for r in e.query_view("w"))), ["a"])

    def test_null_ordering_and_running(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "v": None}),
                       ("insert", "t", {"id": 2, "v": 5}),
                       ("insert", "t", {"id": 3, "v": None})])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": [],
                            "order_by": [("v", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "rs": ("RUNNING_SUM", "v")}})
        rows = e.query_view("w", order_by=[("rn", "ASC")])
        self.assertEqual([r["id"] for r in rows], [2, 1, 3])  # None last ASC
        self.assertEqual([r["rs"] for r in rows], [5, 5, 5])
        e.apply_batch([("update", "t", 2, {"v": None})])
        rows = e.query_view("w", order_by=[("id", "ASC")])
        self.assertEqual([r["rs"] for r in rows], [None, None, None])

    def test_dup_rows(self):
        e = IVMEngine()
        e.create_table("t", ["p", "v"], "p")
        e.create_table("u", ["p", "v"], "p")
        e.apply_batch([("insert", "t", {"p": "x", "v": 1}),
                       ("insert", "u", {"p": "x", "v": 1}),
                       ("insert", "t", {"p": "y", "v": 1})])
        e.create_view("dup", {"op": "union_all", "sources": ["t", "u"]})
        e.apply_batch([("delete", "u", "x")])
        e.apply_batch([("insert", "u", {"p": "y", "v": 1})])
        # dup now contains (x,1)x1 and (y,1)x2 -> multiplicity through window
        e.create_view("w", {"op": "window", "source": "dup", "partition_by": [],
                            "order_by": [("v", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "rk": ("RANK", None),
                                        "dr": ("DENSE_RANK", None)}})
        rows = e.query_view("w", order_by=[("rn", "ASC")])
        self.assertEqual([r["rn"] for r in rows], [1, 2, 3])
        self.assertEqual([r["rk"] for r in rows], [1, 1, 1])
        self.assertEqual([r["dr"] for r in rows], [1, 1, 1])

    def test_desc(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "v": None}),
                       ("insert", "t", {"id": 2, "v": 5}),
                       ("insert", "t", {"id": 3, "v": 9})])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": [],
                            "order_by": [("v", "DESC")],
                            "windows": {"rn": ("ROW_NUMBER", None)}})
        rows = e.query_view("w", order_by=[("rn", "ASC")])
        self.assertEqual([r["id"] for r in rows], [1, 3, 2])  # None first in DESC


# ---------------------------------------------------------------------------
# top_k
# ---------------------------------------------------------------------------

class TestTopK(unittest.TestCase):
    def test_partitioned(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "s"], "id")
        for i in range(1, 6):
            e.apply_batch([("insert", "t", {"id": i, "p": "a", "s": i})])
            e.apply_batch([("insert", "t", {"id": 10 + i, "p": "b", "s": 100 - i})])
        e.create_view("tk", {"op": "top_k", "source": "t",
                             "partition_by": ["p"],
                             "order_by": [("s", "DESC")], "k": 2})
        rows = e.query_view("tk", order_by=[("p", "ASC"), ("s", "DESC")])
        self.assertEqual([(r["p"], r["id"]) for r in rows],
                         [("a", 5), ("a", 4), ("b", 11), ("b", 12)])
        # promote new #1 in partition a
        e.apply_batch([("insert", "t", {"id": 99, "p": "a", "s": 1000})])
        rows = e.query_view("tk", order_by=[("s", "DESC")])
        self.assertEqual([r["id"] for r in rows if r["p"] == "a"], [99, 5])
        # delete #1: #3 must move up
        e.apply_batch([("delete", "t", 99)])
        rows = e.query_view("tk", order_by=[("s", "DESC")])
        self.assertEqual([r["id"] for r in rows if r["p"] == "a"], [5, 4])

    def test_multiplicity_k0(self):
        e = IVMEngine()
        e.create_table("t", ["v"], "v")
        e.apply_batch([("insert", "t", {"v": 1})])
        e.create_view("tk", {"op": "top_k", "source": "t",
                             "partition_by": [], "order_by": [("v", "ASC")], "k": 0})
        self.assertEqual(e.query_view("tk"), [])
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "top_k", "source": "t",
                                  "partition_by": [], "order_by": [("v", "ASC")],
                                  "k": -1})
        with self.assertRaises(SchemaError):
            e.create_view("bad2", {"op": "top_k", "source": "t",
                                   "partition_by": [], "order_by": [], "k": 3})

    def test_promotion_chain(self):
        e = IVMEngine()
        e.create_table("t", ["id", "s"], "id")
        e.apply_batch([("insert", "t", {"id": i, "s": i}) for i in range(100)])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [],
                             "order_by": [("s", "ASC")], "k": 3})
        self.assertEqual(sorted(r["id"] for r in e.query_view("tk")), [0, 1, 2])
        for _ in range(3):
            top = min(e.query_view("tk"), key=lambda r: r["s"])["id"]
            e.apply_batch([("delete", "t", top)])
        self.assertEqual(sorted(r["id"] for r in e.query_view("tk")), [3, 4, 5])


# ---------------------------------------------------------------------------
# subscriptions
# ---------------------------------------------------------------------------

class TestSubscribe(unittest.TestCase):
    def test_diamond_coalesce_topo(self):
        e = IVMEngine()
        e.create_table("t", ["id", "a", "b"], "id")
        e.create_view("f1", {"op": "filter", "source": "t", "where": [("a", ">", 0)]})
        e.create_view("f2", {"op": "filter", "source": "t", "where": [("b", ">", 0)]})
        e.create_view("u", {"op": "union_all", "sources": ["f1", "f2"]})
        e.create_view("d", {"op": "distinct", "source": "u"})
        log = []
        e.subscribe("f1", lambda n, p: log.append((n, p)))
        e.subscribe("f2", lambda n, p: log.append((n, p)))
        e.subscribe("u", lambda n, p: log.append((n, p)))
        e.subscribe("d", lambda n, p: log.append((n, p)))
        e.apply_batch([
            ("insert", "t", {"id": 1, "a": 5, "b": -1}),
            ("insert", "t", {"id": 2, "a": 5, "b": 5}),
            ("insert", "t", {"id": 3, "a": -1, "b": -1}),
        ])
        names = [n for n, _ in log]
        self.assertEqual(names, ["f1", "f2", "u", "d"])   # topological, once each
        ucols = e.view_columns("u")
        _, upairs = log[2]
        got_u = {canon(p, ucols): w for w, p in upairs}
        self.assertEqual(got_u,
                         {canon({"id": 1, "a": 5, "b": -1}, ucols): 1,
                          canon({"id": 2, "a": 5, "b": 5}, ucols): 2})
        # d: distinct of u -> {1,2} each weight 1
        _, dpairs = log[3]
        self.assertEqual(sorted(p[0] for p in dpairs), [1, 1])
        # second batch with zero net delta -> no notifications
        log.clear()
        e.apply_batch([("delete", "t", 2), ("insert", "t", {"id": 2, "a": 5, "b": 5})])
        self.assertEqual(log, [])
        # unsubscribe
        sid = e.subscribe("d", lambda n, p: log.append(n))
        e.unsubscribe(sid)
        with self.assertRaises(KeyError):
            e.unsubscribe(sid)
        e.apply_batch([("delete", "t", 1)])
        # the earlier f1/u/d subscriptions still fire (f2 does not change)
        self.assertEqual([x[0] for x in log], ["f1", "u", "d"])

    def test_negative_weights(self):
        e = IVMEngine()
        e.create_table("t", ["id", "b"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "b": 1})])
        e.create_view("d", {"op": "distinct", "source": "t"})
        got = []
        e.subscribe("d", lambda n, p: got.append(p))
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual([w for w, _ in got[0]], [-1])


# ---------------------------------------------------------------------------
# query ordering
# ---------------------------------------------------------------------------

class TestQuery(unittest.TestCase):
    def test_ordering_rules(self):
        e = IVMEngine()
        e.create_table("t", ["id", "a", "b"], "id")
        e.apply_batch([
            ("insert", "t", {"id": 1, "a": 2, "b": "y"}),
            ("insert", "t", {"id": 2, "a": None, "b": "x"}),
            ("insert", "t", {"id": 3, "a": 1, "b": None}),
            ("insert", "t", {"id": 4, "a": 1, "b": "b"}),
        ])
        e.create_view("v", {"op": "distinct", "source": "t"})
        rows = e.query_view("v", order_by=[("a", "asc"), ("b", "DESC")])
        # a asc: 1,1,2,None; a=1 tie: b DESC -> None first
        self.assertEqual([r["id"] for r in rows], [3, 4, 1, 2])
        rows = e.query_view("v", order_by=[("a", "DESC")])
        # DESC: None first, then 2; a=1 ties broken by remaining cols (id asc)
        self.assertEqual([r["id"] for r in rows], [2, 1, 3, 4])
        self.assertEqual(len(e.query_view("v", limit=2)), 2)
        self.assertEqual(e.query_view("v", limit=0), [])
        with self.assertRaises(SchemaError):
            e.query_view("v", limit=-1)
        with self.assertRaises(SchemaError):
            e.query_view("v", order_by=[("zz", "ASC")])
        with self.assertRaises(SchemaError):
            e.query_view("v", order_by=[("a", "SIDEWAYS")])
        with self.assertRaises(SchemaError):
            e.query_view("nope")

    def test_drop_and_viewchain(self):
        e = IVMEngine()
        e.create_table("t", ["a"], "a")
        e.apply_batch([("insert", "t", {"a": 1})])
        e.create_view("v1", {"op": "distinct", "source": "t"})
        e.create_view("v2", {"op": "filter", "source": "v1", "where": []})
        self.assertEqual(e.view_columns("v2"), ["a"])
        e.drop_view("v2")
        e.apply_batch([("insert", "t", {"a": 2})])
        self.assertEqual(len(e.query_view("v1")), 2)


# ---------------------------------------------------------------------------
# randomized differential oracle test across all 9 operators
# ---------------------------------------------------------------------------

class TestRandomOracle(unittest.TestCase):
    def test_all_operators(self):
        for seed in (1234, 777):
          rng = random.Random(seed)
          for trial in range(5):
            eng, orc = IVMEngine(), Oracle()
            eng.create_table("base", ["id", "g", "v", "w"], "id")
            orc.create_table("base", ["id", "g", "v", "w"], "id")
            next_id = [1]

            def new_id():
                i = next_id[0]
                next_id[0] += 1
                return i

            # create a DAG of random views incrementally
            created = []

            def add(op, **kw):
                name = f"v{len(created)}"
                spec = {"op": op, **kw}
                eng.create_view(name, spec)
                orc.schemas[name] = (eng.view_columns(name), True, spec)
                created.append(name)
                return name

            # a few rows first (tests immediate materialization)
            init = []
            for _ in range(5):
                g = rng.choice(["x", "y", None])
                init.append(("insert", "base",
                             {"id": new_id(), "g": g,
                              "v": rng.choice([1, 2, 3, None]),
                              "w": rng.randint(0, 5)}))
            eng.apply_batch(init)
            orc.apply_ops(init)

            # shadow views to inspect base tables (query_view is views-only)
            for tbl, vname, pkc in (("base", "b_v", "id"),):
                spec2 = {"op": "distinct", "source": tbl}
                eng.create_view(vname, spec2)
                orc.schemas[vname] = (eng.view_columns(vname), True, spec2)
                created.append(vname)

            t1 = add("filter", source="base",
                     where=[("v", "IS NOT NULL", None)])
            t2 = add("project", source=t1,
                     columns={"vv": ("mul", "v", ("lit", 2)), "gg": "g"})
            t3 = add("distinct", source="base")
            t4 = add("aggregate", source="base", group_by=["g"],
                     aggs={"c": ("COUNT", "*"), "s": ("SUM", "v"),
                           "m": ("MAX", "v")})
            t5 = add("aggregate", source="base", group_by=[],
                     aggs={"c": ("COUNT", "*"), "mn": ("MIN", "v")})
            t6 = add("join", left="base", right=t1, on=[("id", "id")],
                     left_prefix="l_", right_prefix="r_")
            t7 = add("join", left="base", right=t1, on=[("g", "g")], how="semi")
            t8 = add("join", left="base", right=t1, on=[("g", "g")], how="anti")
            t9 = add("join", left="base", right=t1, on=[("g", "g")], how="left",
                     left_prefix="l_", right_prefix="r_")
            t9b = add("join", left="base", right="base", on=[("id", "id")],
                      left_prefix="x_", right_prefix="y_")   # self-join
            t9c = add("join", left="base", right="base", on=[("w", "w")],
                      how="semi", left_prefix="x_")
            t10 = add("union_all", sources=["base", t1])
            t11 = add("window", source="base", partition_by=["g"],
                      order_by=[("w", "asc")],
                      windows={"rn": ("ROW_NUMBER", None), "rk": ("RANK", None),
                               "dr": ("DENSE_RANK", None),
                               "rs": ("RUNNING_SUM", "v"),
                               "lg": ("LAG", "w"), "ld": ("LEAD", "w")})
            t12 = add("top_k", source="base", partition_by=[],
                      order_by=[("w", "desc"), ("v", "asc")], k=4)
            t13 = add("top_k", source="base", partition_by=["g"],
                      order_by=[("w", "asc")], k=2)
            # aggregate over a join (multi-level)
            t14 = add("aggregate", source=t6, group_by=["l_g"],
                      aggs={"s": ("SUM", "r_v")},
                      having=[("s", ">", 2)])
            # recursive closure: reachability from base ids through "id->g?" no;
            # use base (id,w) self as edges: id -> v? build tiny graph tables.
            eng.create_table("gn", ["n"], "n")
            orc.create_table("gn", ["n"], "n")
            eng.create_table("ge", ["eid", "s", "d"], "eid")
            orc.create_table("ge", ["eid", "s", "d"], "eid")
            nodes = ["A", "B", "C", "D", "E"]
            edges = [("A", "B"), ("B", "C"), ("C", "A"), ("D", "E")]
            ops = [("insert", "gn", {"n": n}) for n in nodes]
            ops += [("insert", "ge", {"eid": i, "s": s, "d": d})
                    for i, (s, d) in enumerate(edges)]
            eng.apply_batch(ops)
            orc.apply_ops(ops)
            for tbl, vname in (("gn", "gn_v"), ("ge", "ge_v")):
                spec2 = {"op": "distinct", "source": tbl}
                eng.create_view(vname, spec2)
                orc.schemas[vname] = (eng.view_columns(vname), True, spec2)
                created.append(vname)
            add("recursive_union", base="gn", step_right="ge",
                on=[("n", "s")], project={"n": ("col", "step_d")})

            def compare_all():
                for name in created:
                    cols = eng.view_columns(name)
                    want = Counter()
                    for r, c in orc.bag(name).items():
                        key = tuple((cols[i], vkey(r[i]))
                                    for i in range(len(cols)))
                        want[key] += c
                    got = bag_of(eng.query_view(name), cols)
                    self.assertEqual(
                        got, want,
                        f"trial {trial} view {name} mismatch:\n got={dict(got)}\n want={dict(want)}")

            compare_all()

            # random mutations, one op per batch (plus occasional multi-op)
            all_names = created
            for step in range(60):
                ops = []
                nops = 1 if rng.random() < 0.6 else rng.randint(2, 4)
                for _ in range(nops):
                    pick = rng.random()
                    if pick < 0.65:
                        # mutate base
                        if rng.random() < 0.45:
                            ops.append(("insert", "base",
                                        {"id": new_id(),
                                         "g": rng.choice(["x", "y", None]),
                                         "v": rng.choice([1, 2, 3, None]),
                                         "w": rng.randint(0, 5)}))
                        else:
                            existing = [r["id"] for r in eng.query_view("b_v")]
                            if existing:
                                pk = rng.choice(existing)
                                if rng.random() < 0.5:
                                    ops.append(("update", "base", pk,
                                                {"v": rng.choice([1, 2, 3, None]),
                                                 "w": rng.randint(0, 5)}))
                                else:
                                    ops.append(("delete", "base", pk))
                    elif pick < 0.85:
                        # mutate graph nodes/edges
                        r = rng.random()
                        if r < 0.3:
                            ops.append(("insert", "gn",
                                        {"n": rng.choice("FGH")}))
                        elif r < 0.45:
                            nodes_now = [x["n"] for x in eng.query_view("gn_v")]
                            if nodes_now:
                                ops.append(("delete", "gn", rng.choice(nodes_now)))
                        else:
                            ges = [x["eid"] for x in eng.query_view("ge_v")]
                            if rng.random() < 0.5 and ges:
                                ops.append(("delete", "ge", rng.choice(ges)))
                            else:
                                ops.append(("insert", "ge", {
                                    "eid": 100 + step,
                                    "s": rng.choice("ABCDEFGH"),
                                    "d": rng.choice("ABCDEFGH")}))
                    else:
                        existing = [r["id"] for r in eng.query_view("b_v")]
                        if existing:
                            ops.append(("delete", "base", rng.choice(existing)))
                if not ops:
                    continue
                # simulate intra-batch legality so we only apply legal batches
                pkcol = {"base": "id", "ge": "eid", "gn": "n"}
                shadow = {"base": "b_v", "ge": "ge_v", "gn": "gn_v"}
                live = {t: {vkey(r[pkcol[t]]) for r in eng.query_view(shadow[t])}
                        for t in pkcol}
                legal = True
                for op in ops:
                    t, pk = op[1], vkey(op[2] if op[0] != "insert"
                                        else op[2][pkcol[op[1]]])
                    if op[0] == "insert":
                        if pk in live[t]:
                            legal = False
                            break
                        live[t].add(pk)
                    elif op[0] in ("update", "delete"):
                        if pk not in live[t]:
                            legal = False
                            break
                        if op[0] == "delete":
                            live[t].discard(pk)
                if not legal:
                    continue
                eng.apply_batch(ops)
                orc.apply_ops(ops)
                if rng.random() < 0.3:
                    compare_all()
            compare_all()


# ---------------------------------------------------------------------------
# benchmarks: prove O(delta) behavior at scale
# ---------------------------------------------------------------------------

class TestBenchmarks(unittest.TestCase):
    def test_filter_project_distinct_scale(self):
        e = IVMEngine()
        e.create_table("t", ["id", "cat", "val"], "id")
        N = 50000
        e.apply_batch([("insert", "t", {"id": i, "cat": i % 500, "val": i % 1000})
                       for i in range(N)])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("val", ">", 900)]})
        e.create_view("p", {"op": "project", "source": "f",
                            "columns": {"c": "cat", "d": ("div", ("col", "val"), ("lit", 3))}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        base = len(e.query_view("d"))
        t0 = time.perf_counter()
        for i in range(1000):
            e.apply_batch([("update", "t", i, {"val": (i * 7919) % 1000})])
        dt = time.perf_counter() - t0
        self.assertLess(dt, 2.0, f"1000 single-row updates took {dt:.2f}s")
        self.assertGreater(len(e.query_view("d")), 0)

    def test_agg_minmax_extreme_deletions(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        N = 50000
        e.apply_batch([("insert", "t", {"id": i, "v": i}) for i in range(N)])
        e.create_view("agg", {"op": "aggregate", "source": "t", "group_by": [],
                              "aggs": {"mn": ("MIN", "v"), "mx": ("MAX", "v"),
                                       "c": ("COUNT", "*")}})
        t0 = time.perf_counter()
        for i in range(500):        # always delete the current MIN
            mn = e.query_view("agg")[0]["mn"]
            e.apply_batch([("delete", "t", mn)])
        dt = time.perf_counter() - t0
        self.assertLess(dt, 2.0, f"500 extreme deletions took {dt:.2f}s")
        self.assertEqual(e.query_view("agg")[0]["mn"], 500)

    def test_joins_scale(self):
        e = IVMEngine()
        e.create_table("L", ["lid", "k"], "lid")
        e.create_table("R", ["rid", "k"], "rid")
        N = 30000
        e.apply_batch([("insert", "L", {"lid": i, "k": i % 300}) for i in range(N)])
        e.apply_batch([("insert", "R", {"rid": i, "k": i % 300}) for i in range(N)])
        e.create_view("ij", {"op": "join", "left": "L", "right": "R", "on": [("k", "k")],
                             "left_prefix": "l_", "right_prefix": "r_"})
        e.create_view("lj", {"op": "join", "left": "L", "right": "R", "on": [("k", "k")],
                             "how": "left", "left_prefix": "l_", "right_prefix": "r_"})
        e.create_view("sj", {"op": "join", "left": "L", "right": "R", "on": [("k", "k")],
                             "how": "semi", "left_prefix": "l_"})
        e.create_view("aj", {"op": "join", "left": "L", "right": "R", "on": [("k", "k")],
                             "how": "anti", "left_prefix": "l_"})
        self.assertEqual(len(e.query_view("ij")), N * 100)
        t0 = time.perf_counter()
        for i in range(1000):
            pk = N // 2 + i
            if i % 3 == 0:
                e.apply_batch([("update", "R", pk, {"k": 9999})])   # NULL-free flip
            elif i % 3 == 1:
                e.apply_batch([("update", "R", pk, {"k": pk % 300})])
            else:
                e.apply_batch([("delete", "R", pk),
                               ("insert", "R", {"rid": pk, "k": (pk % 300) + 7000})])
        dt = time.perf_counter() - t0
        self.assertLess(dt, 4.0, f"1000 join mutations took {dt:.2f}s")

    def test_recursive_graph_scale(self):
        e = IVMEngine()
        e.create_table("node", ["n"], "n")
        e.create_table("edge", ["eid", "s", "d"], "eid")
        n = 2000
        nodes = [f"N{i}" for i in range(n)]
        edges = []
        for i in range(n):            # chain
            edges.append((nodes[i], nodes[(i + 1) % n]))
        e.apply_batch([("insert", "node", {"n": nodes[0]})])
        e.apply_batch([("insert", "edge", {"eid": i, "s": s, "d": d})
                       for i, (s, d) in enumerate(edges)])
        e.create_view("cl", {"op": "recursive_union", "base": "node",
                             "step_right": "edge", "on": [("n", "s")],
                             "project": {"n": ("col", "step_d")},
                             "max_iterations": 100000})
        self.assertEqual(len(e.query_view("cl")), n)   # cycle -> all reachable
        t0 = time.perf_counter()
        for i in range(150):
            e.apply_batch([("delete", "edge", 150 + i)])
        dt1 = time.perf_counter() - t0
        self.assertLess(dt1, 5.0, f"150 edge deletions took {dt1:.2f}s")
        t0 = time.perf_counter()
        for i in range(150):
            e.apply_batch([("insert", "edge", {"eid": 5000 + i,
                                               "s": nodes[150 + i],
                                               "d": nodes[(151 + i) % n]})])
        dt2 = time.perf_counter() - t0
        self.assertLess(dt2, 5.0, f"150 edge insertions took {dt2:.2f}s")
        self.assertEqual(len(e.query_view("cl")), n)

    def test_window_partitioned_scale(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "v"], "id")
        N, P = 20000, 500
        e.apply_batch([("insert", "t", {"id": i, "p": i % P, "v": i * 3 % 1000})
                       for i in range(N)])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"],
                            "order_by": [("v", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "rk": ("RANK", None),
                                        "rs": ("RUNNING_SUM", "v")}})
        t0 = time.perf_counter()
        for i in range(1000):
            e.apply_batch([("update", "t", i * 7 % N,
                            {"v": (i * 37) % 1000})])
        dt = time.perf_counter() - t0
        self.assertLess(dt, 4.0, f"1000 window mutations took {dt:.2f}s")
        self.assertEqual(len(e.query_view("w")), N)

    def test_topk_extreme_deletions(self):
        e = IVMEngine()
        e.create_table("t", ["id", "s"], "id")
        N, K = 30000, 10
        e.apply_batch([("insert", "t", {"id": i, "s": i}) for i in range(N)])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [],
                             "order_by": [("s", "ASC")], "k": K})
        t0 = time.perf_counter()
        for expect in range(1000):
            top = e.query_view("tk", order_by=[("s", "ASC")], limit=1)[0]
            self.assertEqual(top["s"], expect)
            e.apply_batch([("delete", "t", top["id"])])
        dt = time.perf_counter() - t0
        self.assertLess(dt, 3.0,
                        f"1000 #1-deletions on 30k top_k took {dt:.2f}s")
        rows = e.query_view("tk", order_by=[("s", "ASC")])
        self.assertEqual([r["s"] for r in rows], list(range(1000, 1010)))


if __name__ == "__main__":
    unittest.main(verbosity=2)
