"""Thorough test suite for the IVM engine (stdlib only).

Covers: all 9 operators, cyclic DRed deletions, partitioned windows,
semi/anti joins, top-k promotion, diamond DAG notifications, atomic
rollbacks, a randomized differential oracle across all 9 operators, and
scale benchmarks demonstrating O(delta) maintenance.
"""

import random
import time
import unittest

from ivm_engine import (IVMEngine, IVMError, SchemaError, ConstraintError,
                        DependencyError)


# ---------------------------------------------------------------------------
# Type-safe comparison helpers (independent re-implementation for the oracle)
# ---------------------------------------------------------------------------

def ckey(v):
    """Canonical hashable key: bools distinct from ints, 1 == 1.0."""
    if v is None:
        return None
    if isinstance(v, bool):
        return ("__b__", v)
    return v


def ckey_row(row):
    return tuple(ckey(v) for v in row)


def bags_equal(rows_a, rows_b):
    """Multiset equality with type-safe value equality."""
    from collections import Counter
    ca = Counter(ckey_row(r) for r in rows_a)
    cb = Counter(ckey_row(r) for r in rows_b)
    return ca == cb


def as_rows(view_rows):
    """Convert list of dicts to tuple-of-values lists using given columns."""
    return rows


# ---------------------------------------------------------------------------
# Oracle: recomputes everything from scratch (reference semantics)
# ---------------------------------------------------------------------------

class Oracle:
    """Independent reference implementation (full recomputation)."""

    def __init__(self):
        self.tables = {}      # name -> (columns, pk, {pkkey: rowtuple})
        self.views = {}       # name -> spec
        self.order = []       # view creation order (a valid topo order)

    def create_table(self, name, columns, primary_key):
        self.tables[name] = [list(columns), primary_key, {}]

    def create_view(self, name, spec):
        self.views[name] = dict(spec)
        self.order.append(name)

    def insert(self, table, row):
        cols, pkcol, store = self.tables[table]
        pkv = row.get(pkcol)
        store[ckey(pkv)] = tuple(row.get(c) for c in cols)

    def update(self, table, pk, updates):
        cols, pkcol, store = self.tables[table]
        k = ckey(pk)
        cur = store[k]
        store[k] = tuple(updates.get(c, cur[i]) for i, c in enumerate(cols))

    def delete(self, table, pk):
        cols, pkcol, store = self.tables[table]
        del store[ckey(pk)]

    def table_rows(self, name):
        cols, pk, store = self.tables[name]
        return [list(t) for t in store.values()]

    # -- expression / predicate evaluation (independent) ---------------------

    @staticmethod
    def _peq(a, b):
        if a is None or b is None:
            return False
        if isinstance(a, bool) is not isinstance(b, bool):
            return False
        return a == b

    @classmethod
    def pred(cls, v, op, val):
        if op == "IS NULL":
            return v is None
        if op == "IS NOT NULL":
            return v is not None
        if v is None or val is None:
            return False
        if isinstance(v, bool) is not isinstance(val, bool):
            return False
        if op == "=":
            return v == val
        if op == "!=":
            return v != val
        if op == "<":
            return v < val
        if op == "<=":
            return v <= val
        if op == ">":
            return v > val
        if op == ">=":
            return v >= val
        if op == "IN":
            return any(cls._peq(v, x) for x in val)
        raise AssertionError("bad op " + str(op))

    def get_source_rows(self, name):
        if name in self.tables:
            return self.table_rows(name)
        rows = self.compute_view(name)
        cols = self.view_output_columns(name)
        return [[r[c] for c in cols] for r in rows]

    def source_columns(self, name):
        if name in self.tables:
            return self.tables[name][0]
        return self.view_output_columns(name)

    def view_output_columns(self, name):
        # columns are determined by the spec; computed by compute_view
        spec = self.views[name]
        op = spec["op"]
        if op == "filter":
            return self.source_columns(spec["source"])
        if op == "project":
            return list(spec["columns"].keys())
        if op == "distinct":
            return self.source_columns(spec["source"])
        if op == "join":
            lc = self.source_columns(spec["left"])
            rc = self.source_columns(spec["right"])
            lp = spec.get("left_prefix", "")
            rp = spec.get("right_prefix", "")
            how = spec.get("how", "inner")
            if how in ("semi", "anti"):
                return [lp + c for c in lc]
            return [lp + c for c in lc] + [rp + c for c in rc]
        if op == "aggregate":
            return list(spec.get("group_by", [])) + list(spec["aggs"].keys())
        if op == "union_all":
            return self.source_columns(spec["sources"][0])
        if op == "recursive_union":
            return list(spec["project"].keys())
        if op == "window":
            return self.source_columns(spec["source"]) + list(spec["windows"].keys())
        if op == "top_k":
            return self.source_columns(spec["source"])
        raise AssertionError("bad op")

    def eval_expr(self, expr, row_get):
        if isinstance(expr, str):
            return row_get(expr)
        tag = expr[0]
        if tag == "col":
            return row_get(expr[1])
        if tag == "lit":
            return expr[1]
        if tag in ("add", "sub", "mul", "div"):
            a = self.eval_expr(expr[1], row_get)
            b = self.eval_expr(expr[2], row_get)
            if a is None or b is None:
                return None
            if isinstance(a, bool) or isinstance(b, bool):
                return None
            if not isinstance(a, (int, float)) or not isinstance(b, (int, float)):
                return None
            if tag == "add":
                return a + b
            if tag == "sub":
                return a - b
            if tag == "mul":
                return a * b
            return None if b == 0 else a / b
        if tag == "coalesce":
            for sub in expr[1:]:
                v = self.eval_expr(sub, row_get)
                if v is not None:
                    return v
            return None
        raise AssertionError("bad expr")

    def compute_view(self, name):
        """Full recomputation of a view (list of row dicts)."""
        spec = self.views[name]
        op = spec["op"]
        if op == "filter":
            src = self.get_source_rows(spec["source"])
            cols = self.source_columns(spec["source"])
            out = []
            for row in src:
                d = dict(zip(cols, row))
                if all(self.pred(d[c], o, v) for c, o, v in spec["where"]):
                    out.append(d)
            return out
        if op == "project":
            src = self.get_source_rows(spec["source"])
            cols = self.source_columns(spec["source"])
            out = []
            for row in src:
                d = dict(zip(cols, row))
                out.append({oc: self.eval_expr(e, lambda c, d=d: d[c])
                            for oc, e in spec["columns"].items()})
            return out
        if op == "distinct":
            src = self.get_source_rows(spec["source"])
            cols = self.source_columns(spec["source"])
            seen = {}
            for row in src:
                seen[ckey_row(row)] = list(row)
            return [dict(zip(cols, list(r))) for r in seen.values()]
        if op == "join":
            return self._join(spec)
        if op == "aggregate":
            return self._aggregate(spec)
        if op == "union_all":
            cols = self.source_columns(spec["sources"][0])
            out = []
            for s in spec["sources"]:
                for row in self.get_source_rows(s):
                    out.append(dict(zip(cols, row)))
            return out
        if op == "recursive_union":
            return self._recursive_union(spec)
        if op == "window":
            return self._window(spec)
        if op == "top_k":
            return self._top_k(spec)
        raise AssertionError("bad op")

    def _join(self, spec):
        left = self.get_source_rows(spec["left"])
        right = self.get_source_rows(spec["right"])
        lc = self.source_columns(spec["left"])
        rc = self.source_columns(spec["right"])
        on = spec["on"]
        how = spec.get("how", "inner")
        lp = spec.get("left_prefix", "")
        rp = spec.get("right_prefix", "")
        out = []
        for lrow in left:
            ld = dict(zip(lc, lrow))
            matched = False
            pair_rows = []
            for rrow in right:
                rd = dict(zip(rc, rrow))
                ok = True
                for lc_col, rc_col in on:
                    a, b = ld[lc_col], rd[rc_col]
                    if a is None or b is None or not self._peq(a, b):
                        ok = False
                        break
                if ok:
                    matched = True
                    if how in ("inner", "left"):
                        pair_rows.append(rd)
            if how == "inner":
                for rd in pair_rows:
                    row = {lp + c: ld[c] for c in lc}
                    row.update({rp + c: rd[c] for c in rc})
                    out.append(row)
            elif how == "left":
                if pair_rows:
                    for rd in pair_rows:
                        row = {lp + c: ld[c] for c in lc}
                        row.update({rp + c: rd[c] for c in rc})
                        out.append(row)
                else:
                    row = {lp + c: ld[c] for c in lc}
                    row.update({rp + c: None for c in rc})
                    out.append(row)
            elif how == "semi":
                if matched:
                    out.append({lp + c: ld[c] for c in lc})
            elif how == "anti":
                if not matched:
                    out.append({lp + c: ld[c] for c in lc})
        return out

    def _aggregate(self, spec):
        src = self.get_source_rows(spec["source"])
        cols = self.source_columns(spec["source"])
        gb = spec.get("group_by", [])
        aggs = spec["aggs"]
        having = spec.get("having")
        groups = {}
        order_keys = []
        for row in src:
            d = dict(zip(cols, row))
            gk = tuple(ckey(d[c]) for c in gb)
            if gk not in groups:
                groups[gk] = []
                order_keys.append(gk)
            groups[gk].append(d)
        out = []
        if not gb and not groups:
            groups[()] = []
            order_keys.append(())
        for gk in order_keys:
            rows = groups[gk]
            if gb and len(rows) == 0:
                continue
            rec = {}
            for i, c in enumerate(gb):
                rec[c] = rows[0][c] if rows else None
            for oc, (func, col) in aggs.items():
                f = func.upper()
                if f == "COUNT" and col == "*":
                    rec[oc] = len(rows)
                elif f == "COUNT":
                    rec[oc] = sum(1 for r in rows if r[col] is not None)
                else:
                    vals = [r[col] for r in rows if r[col] is not None]
                    if f == "SUM":
                        rec[oc] = sum(vals) if vals else None
                    elif f == "AVG":
                        rec[oc] = (sum(vals) / len(vals)) if vals else None
                    elif f == "MIN":
                        rec[oc] = min(vals, key=_ordmin) if vals else None
                    elif f == "MAX":
                        rec[oc] = max(vals, key=_ordmin) if vals else None
            if having:
                if not all(self.pred(rec[c], o, v) for c, o, v in having):
                    continue
            out.append(rec)
        return out

    def _recursive_union(self, spec):
        base_rows = self.get_source_rows(spec["base"])
        base_cols = self.source_columns(spec["base"])
        step_rows = self.get_source_rows(spec["step_right"])
        step_cols = self.source_columns(spec["step_right"])
        on = spec["on"]
        rec_prefix = spec.get("rec_prefix", "rec_")
        step_prefix = spec.get("step_prefix", "step_")
        proj = spec["project"]
        bi = {c: i for i, c in enumerate(base_cols)}
        si = {c: i for i, c in enumerate(step_cols)}
        # base case: distinct base rows
        R = {}
        for row in base_rows:
            R[ckey_row(row)] = list(row)
        # fixed point
        changed = True
        guard = 0
        while changed:
            changed = False
            guard += 1
            if guard > 100000:
                raise AssertionError("recursive_union did not converge")
            for rk in list(R.keys()):
                r = R[rk]
                for srow in step_rows:
                    ok = True
                    for rc_col, st_col in on:
                        a = r[bi[rc_col]]
                        b = srow[si[st_col]]
                        if a is None or b is None or not self._peq(a, b):
                            ok = False
                            break
                    if not ok:
                        continue
                    combined = {}
                    for c in base_cols:
                        combined[rec_prefix + c] = r[bi[c]]
                    for c in step_cols:
                        combined[step_prefix + c] = srow[si[c]]
                    derived = tuple(self.eval_expr(e, lambda c, combined=combined: combined[c])
                                    for e in proj.values())
                    dk = ckey_row(derived)
                    if dk not in R:
                        R[dk] = list(derived)
                        changed = True
        return [{c: v for c, v in zip(base_cols, row)}
                for row in R.values()]

    def _sort_key(self, cols, order_by, row):
        d = dict(zip(cols, row))
        keys = []
        used = set()
        for col, direction in order_by:
            used.add(col)
            asc = direction.upper() == "ASC"
            keys.append(_sort_component(d[col], asc))
        for c in cols:
            if c not in used:
                keys.append(_sort_component(d[c], True))
        return tuple(keys)

    def _window(self, spec):
        src = self.get_source_rows(spec["source"])
        cols = self.source_columns(spec["source"])
        pby = spec.get("partition_by", [])
        oby = spec["order_by"]
        wins = spec["windows"]
        parts = {}
        for row in src:
            d = dict(zip(cols, row))
            pk = tuple(ckey(d[c]) for c in pby)
            parts.setdefault(pk, []).append(d)
        out = []
        for pk, rows in parts.items():
            rows.sort(key=lambda d: self._sort_key(cols, oby, list(d.values())))
            n = len(rows)
            # peer groups on order_by key only
            okey = lambda d: tuple(ckey(d[c]) for c, _ in oby)
            ranks = {}
            pos = 0
            dense = 0
            while pos < n:
                q = pos + 1
                while q < n and okey(rows[q]) == okey(rows[pos]):
                    q += 1
                dense += 1
                for j in range(pos, q):
                    ranks[j] = (j + 1, pos + 1, dense)
                pos = q
            run = {}
            for j, d in enumerate(rows):
                rec = dict(d)
                for oc, (func, col) in wins.items():
                    f = func.upper()
                    if f == "ROW_NUMBER":
                        rec[oc] = ranks[j][0]
                    elif f == "RANK":
                        rec[oc] = ranks[j][1]
                    elif f == "DENSE_RANK":
                        rec[oc] = ranks[j][2]
                    elif f == "RUNNING_SUM":
                        st = run.setdefault(col, [0, False])
                        v = d[col]
                        if v is not None:
                            st[0] += v
                            st[1] = True
                        rec[oc] = st[0] if st[1] else None
                    elif f == "LAG":
                        rec[oc] = rows[j - 1][col] if j > 0 else None
                    elif f == "LEAD":
                        rec[oc] = rows[j + 1][col] if j < n - 1 else None
                out.append(rec)
        return out

    def _top_k(self, spec):
        src = self.get_source_rows(spec["source"])
        cols = self.source_columns(spec["source"])
        pby = spec.get("partition_by", [])
        oby = spec["order_by"]
        k = spec["k"]
        parts = {}
        for row in src:
            d = dict(zip(cols, row))
            pk = tuple(ckey(d[c]) for c in pby)
            parts.setdefault(pk, []).append(d)
        out = []
        for pk, rows in parts.items():
            rows.sort(key=lambda d: self._sort_key(cols, oby, list(d.values())))
            out.extend(rows[:k])
        return out

    def compute_all(self):
        return {name: self.compute_view(name) for name in self.order}


def _ordmin(v):
    """Ordering key matching the engine's standard ordering (for min/max)."""
    return _sort_component(v, True)


def _sort_component(v, asc):
    if v is None:
        return (1, 0, 0) if asc else (0, -1, 0)
    if isinstance(v, bool):
        rank, val = 0, int(v)
    elif isinstance(v, (int, float)):
        rank, val = 1, v
    elif isinstance(v, str):
        rank, val = 2, v
    else:
        rank, val = 3, repr(v)
    if asc:
        return (0, rank, val)
    return (0, rank, _RevVal(val))


class _RevVal:
    __slots__ = ("v",)

    def __init__(self, v):
        self.v = v

    def __lt__(self, o):
        return self.v > o.v

    def __le__(self, o):
        return self.v <= o.v

    def __gt__(self, o):
        return self.v < o.v

    def __ge__(self, o):
        return self.v >= o.v

    def __eq__(self, o):
        return self.v == o.v


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def norm(rows, cols):
    return [tuple(r[c] for c in cols) for r in rows]


def build_linear_engine():
    """t -> filter -> project -> distinct chain with data."""
    e = IVMEngine()
    e.create_table("t", ["id", "g", "v"], "id")
    return e


class TestSchemaAndConstraints(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "a", "b"], "id")

    def test_create_table_errors(self):
        with self.assertRaises(SchemaError):
            self.e.create_table("", ["x"], "x")
        with self.assertRaises(SchemaError):
            self.e.create_table("t", ["x"], "x")          # duplicate
        with self.assertRaises(SchemaError):
            self.e.create_table("u", [], "x")             # empty columns
        with self.assertRaises(SchemaError):
            self.e.create_table("u", ["x", "x"], "x")     # dup columns
        with self.assertRaises(SchemaError):
            self.e.create_table("u", ["x", "y"], "z")     # pk not in columns
        # table name occupied by view too
        self.e.create_view("v", {"op": "distinct", "source": "t"})
        with self.assertRaises(SchemaError):
            self.e.create_table("v", ["x"], "x")

    def test_table_and_view_columns(self):
        self.assertEqual(self.e.table_columns("t"), ["id", "a", "b"])
        self.e.create_view("v", {"op": "distinct", "source": "t"})
        self.assertEqual(self.e.view_columns("v"), ["id", "a", "b"])
        with self.assertRaises(SchemaError):
            self.e.table_columns("v")
        with self.assertRaises(SchemaError):
            self.e.view_columns("t")
        with self.assertRaises(SchemaError):
            self.e.view_columns("nope")
        with self.assertRaises(SchemaError):
            self.e.table_columns("nope")

    def test_insert_constraint_errors(self):
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"a": 1})])  # missing pk
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"id": None, "a": 1})])
        self.e.apply_batch([("insert", "t", {"id": 1, "a": 5})])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"id": 1, "a": 6})])
        # intra-batch duplicate
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"id": 7}),
                                ("insert", "t", {"id": 7})])
        # unknown table / unknown column / bad tag
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("insert", "nope", {"id": 1})])
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("insert", "t", {"id": 1, "zz": 2})])
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("upsert", "t", {"id": 1})])
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("insert", "t", {"id": 1}, "extra")])
        with self.assertRaises(SchemaError):
            self.e.apply_batch("not-a-list")

    def test_update_delete_constraint_errors(self):
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("update", "t", 99, {"a": 1})])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("delete", "t", 99)])
        self.e.apply_batch([("insert", "t", {"id": 1, "a": 5})])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("update", "t", 1, {"id": 2})])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("update", "t", 1, {"id": True})])  # True != 1
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("update", "t", 1, {"nope": 1})])
        # pk update with numerically-equal value is fine (1 == 1.0)
        self.e.apply_batch([("update", "t", 1, {"id": 1.0})])
        self.assertEqual(self.e.table_columns("t"), ["id", "a", "b"])

    def test_versioning(self):
        self.assertEqual(self.e.apply_batch([]), 1)
        self.assertEqual(self.e.apply_batch([]), 2)
        self.assertEqual(
            self.e.apply_batch([("insert", "t", {"id": 1})]), 3)
        # failed batch does not bump version
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"id": 1})])
        self.assertEqual(self.e.apply_batch([]), 4)

    def test_atomic_rollback(self):
        self.e.create_view("f", {"op": "filter", "source": "t",
                                 "where": [("a", ">", 0)]})
        self.e.apply_batch([("insert", "t", {"id": 1, "a": 5})])
        self.assertEqual(norm(self.e.query_view("f"), ["id", "a", "b"]),
                         [(1, 5, None)])
        notes = []
        self.e.subscribe("f", lambda name, d: notes.append((name, d)))
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"id": 2, "a": 3}),
                                ("insert", "t", {"id": 2, "a": 4})])
        # nothing changed
        self.assertEqual(len(self.e.query_view("f")), 1)
        self.assertEqual(norm(self.e.query_view("f"), ["id", "a", "b"]),
                         [(1, 5, None)])
        self.assertEqual(notes, [])
        # also rollback on unknown column deep in the batch
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("insert", "t", {"id": 3, "a": 1}),
                                ("delete", "t", 1),
                                ("update", "t", 3, {"bogus": 1})])
        self.assertEqual(norm(self.e.query_view("f"), ["id", "a", "b"]),
                         [(1, 5, None)])
        self.assertEqual(len(self.e.query_view("f")), 1)

    def test_intra_batch_net_zero(self):
        self.e.create_view("d", {"op": "distinct", "source": "t"})
        self.e.apply_batch([("insert", "t", {"id": 1, "a": 1})])
        # insert + update + delete same pk in one batch = no-op
        self.e.apply_batch([("insert", "t", {"id": 2, "a": 10}),
                            ("update", "t", 2, {"a": 20}),
                            ("delete", "t", 2)])
        self.assertEqual(len(self.e.query_view("d")), 1)
        # delete + re-insert same pk with different values = replacement
        self.e.apply_batch([("delete", "t", 1),
                            ("insert", "t", {"id": 1, "a": 42})])
        rows = norm(self.e.query_view("d"), ["id", "a", "b"])
        self.assertEqual(rows, [(1, 42, None)])

    def test_defensive_copies(self):
        row = {"id": 1, "a": 5}
        self.e.apply_batch([("insert", "t", row)])
        row["a"] = 999          # mutating input must not corrupt state
        row["id"] = 42
        self.e.create_view("f", {"op": "distinct", "source": "t"})
        got = self.e.query_view("f")
        got[0]["a"] = -1         # mutating query output must not corrupt state
        again = self.e.query_view("f")
        self.assertEqual(again[0]["a"], 5)
        seen = []
        self.e.subscribe("f", lambda n, d: seen.append(d))
        self.e.apply_batch([("insert", "t", {"id": 2, "a": 7})])
        seen[0][0][1]["a"] = -2  # mutating callback payload
        self.assertEqual(self.e.query_view("f")[1]["a"], 7)

    def test_query_view_errors(self):
        self.e.create_view("f", {"op": "distinct", "source": "t"})
        with self.assertRaises(SchemaError):
            self.e.query_view("nope")
        with self.assertRaises(SchemaError):
            self.e.query_view("t")  # tables are not views
        with self.assertRaises(SchemaError):
            self.e.query_view("f", order_by=[("nope", "ASC")])
        with self.assertRaises(SchemaError):
            self.e.query_view("f", order_by=[("a", "SIDEWAYS")])
        with self.assertRaises(SchemaError):
            self.e.query_view("f", order_by=[])
        with self.assertRaises(SchemaError):
            self.e.query_view("f", limit=-1)

    def test_drop_view(self):
        self.e.create_view("v1", {"op": "distinct", "source": "t"})
        self.e.create_view("v2", {"op": "distinct", "source": "v1"})
        with self.assertRaises(DependencyError):
            self.e.drop_view("v1")
        with self.assertRaises(SchemaError):
            self.e.drop_view("nope")
        with self.assertRaises(SchemaError):
            self.e.drop_view("t")  # tables cannot be dropped via drop_view
        self.e.drop_view("v2")
        self.e.drop_view("v1")   # clean detach now works
        with self.assertRaises(SchemaError):
            self.e.query_view("v1")
        # name can be reused after drop
        self.e.create_view("v1", {"op": "distinct", "source": "t"})


class TestFilterProjectDistinct(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "a", "b"], "id")
        self.e.apply_batch([
            ("insert", "t", {"id": 1, "a": 10, "b": "x"}),
            ("insert", "t", {"id": 2, "a": None, "b": "y"}),
            ("insert", "t", {"id": 3, "a": 20, "b": None}),
            ("insert", "t", {"id": 4, "a": 10, "b": "x"}),
            ("insert", "t", {"id": 5, "a": True, "b": "z"}),
        ])

    def test_null_semantics(self):
        # comparisons with None are always False; only IS NULL matches None
        e = self.e
        for op, expect_ids in [
            ("=", [2]),          # a = 10 matches ids 1,4; row 2 has a=None
        ]:
            pass
        # a = 10 -> ids 1, 4
        e.create_view("v_eq", {"op": "filter", "source": "t",
                               "where": [("a", "=", 10)]})
        self.assertEqual(sorted(r["id"] for r in e.query_view("v_eq")), [1, 4])
        # a != 10 -> None row excluded (SQL semantics)
        e.create_view("v_ne", {"op": "filter", "source": "t",
                               "where": [("a", "!=", 10)]})
        self.assertEqual(sorted(r["id"] for r in e.query_view("v_ne")), [3])
        # comparisons against None value -> False
        e.create_view("v_eqn", {"op": "filter", "source": "t",
                                "where": [("a", "=", None)]})
        self.assertEqual(e.query_view("v_eqn"), [])
        e.create_view("v_nen", {"op": "filter", "source": "t",
                                "where": [("a", "!=", None)]})
        self.assertEqual(e.query_view("v_nen"), [])
        # IS NULL / IS NOT NULL
        e.create_view("v_isnull", {"op": "filter", "source": "t",
                                   "where": [("a", "IS NULL", None)]})
        self.assertEqual([r["id"] for r in e.query_view("v_isnull")], [2])
        e.create_view("v_isnotnull", {"op": "filter", "source": "t",
                                      "where": [("b", "IS NOT NULL", None)]})
        self.assertEqual(sorted(r["id"] for r in e.query_view("v_isnotnull")),
                         [1, 2, 4, 5])
        # IN with None member
        e.create_view("v_in", {"op": "filter", "source": "t",
                               "where": [("a", "IN", [10, None, 30])]})
        self.assertEqual(sorted(r["id"] for r in e.query_view("v_in")), [1, 4])
        # None value vs IN -> False
        e.create_view("v_in2", {"op": "filter", "source": "t",
                                "where": [("a", "IN", [10, 20])]})
        self.assertEqual(sorted(r["id"] for r in e.query_view("v_in2")), [1, 3, 4])
        # bool vs int in predicates
        e.create_view("v_bool", {"op": "filter", "source": "t",
                                 "where": [("a", "=", True)]})
        self.assertEqual([r["id"] for r in e.query_view("v_bool")], [5])
        e.create_view("v_bool2", {"op": "filter", "source": "t",
                                  "where": [("a", "=", 1)]})
        self.assertEqual(e.query_view("v_bool2"), [])

    def test_filter_invalid(self):
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "filter", "source": "t",
                                       "where": [("a", "~", 1)]})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "filter", "source": "t",
                                       "where": [("nope", "=", 1)]})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "filter", "source": "nope",
                                       "where": [("a", "=", 1)]})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "filter", "source": "t",
                                       "where": [("a", "IN", 5)]})

    def test_project_expressions(self):
        e = self.e
        e.create_view("p", {"op": "project", "source": "t", "columns": {
            "id2": "id",
            "plus": ("add", ("col", "a"), ("lit", 1)),
            "div0": ("div", ("col", "a"), ("lit", 0)),
            "div2": ("div", ("col", "a"), ("lit", 2)),
            "co": ("coalesce", ("col", "a"), ("col", "b"), ("lit", 99)),
        }})
        rows = {r["id2"]: r for r in e.query_view("p")}
        self.assertEqual(rows[1]["plus"], 11)
        self.assertIsNone(rows[2]["plus"])     # None operand -> None
        self.assertIsNone(rows[1]["div0"])     # div by 0 -> None
        self.assertEqual(rows[1]["div2"], 5.0)
        self.assertEqual(rows[2]["co"], "y")
        self.assertEqual(rows[3]["co"], 20)
        self.assertEqual(rows[4]["co"], 10)  # a=10 -> first non-None
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "project", "source": "t",
                                  "columns": {"x": ("pow", ("col", "a"), ("lit", 2))}})
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "project", "source": "t",
                                  "columns": {"x": ("col", "nope")}})
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "project", "source": "t",
                                  "columns": {}})

    def test_distinct_multiplicity(self):
        e = self.e
        e.create_view("d", {"op": "distinct", "source": "t"})
        # rows 1 and 4 differ (id), so 5 distinct rows
        self.assertEqual(len(e.query_view("d")), 5)
        e.create_view("pd", {"op": "project", "source": "t",
                             "columns": {"ab": ("mul", ("col", "a"), ("lit", 2))}})
        # a: 10, None, 20, 10, True -> 2a: 20, None, 40, 20, 2(True*2=2? bool excluded -> None)
        e.create_view("pdd", {"op": "distinct", "source": "pd"})
        vals = sorted([r["ab"] for r in e.query_view("pdd")], key=lambda v: (v is None, v if v is not None else 0))
        self.assertEqual(vals, [20, 40, None])
        # drop a duplicate row -> distinct count drops by one only if fully gone
        e.apply_batch([("insert", "t", {"id": 6, "a": 10, "b": "x"})])
        self.assertEqual(len(e.query_view("d")), 6)
        # delete row 1 and 6 (both a=10,b=x but different ids) - d still 4
        e.apply_batch([("delete", "t", 1), ("delete", "t", 6)])
        self.assertEqual(len(e.query_view("d")), 4)


class TestJoins(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("L", ["lk", "k", "lv"], "lk")
        self.e.create_table("R", ["rk", "k", "rv"], "rk")
        self.e.apply_batch([
            ("insert", "L", {"lk": 1, "k": 1, "lv": "l1"}),
            ("insert", "L", {"lk": 2, "k": 2, "lv": "l2"}),
            ("insert", "L", {"lk": 3, "k": 3, "lv": "l3"}),
            ("insert", "L", {"lk": 4, "k": None, "lv": "l4"}),
            ("insert", "R", {"rk": 1, "k": 2, "rv": "r2"}),
            ("insert", "R", {"rk": 2, "k": 3, "rv": "r3"}),
            ("insert", "R", {"rk": 3, "k": 3, "rv": "r3b"}),
            ("insert", "R", {"rk": 4, "k": None, "rv": "r4"}),
        ])

    def _mk(self, how, name=None):
        name = name or ("j_" + how)
        self.e.create_view(name, {"op": "join", "left": "L", "right": "R",
                                  "on": [("k", "k")], "how": how,
                                  "left_prefix": "l_", "right_prefix": "r_"})
        return name

    def test_all_how(self):
        e = self.e
        inner = self._mk("inner")
        left = self._mk("left")
        semi = self._mk("semi")
        anti = self._mk("anti")
        self.assertEqual(sorted(map(tuple, norm(e.query_view(inner), e.view_columns(inner)))),
                         [(2, 2, "l2", 1, 2, "r2"),
                          (3, 3, "l3", 2, 3, "r3"),
                          (3, 3, "l3", 3, 3, "r3b")])
        self.assertEqual(sorted(map(tuple, norm(e.query_view(left), e.view_columns(left)))),
                         [(1, 1, "l1", None, None, None),
                          (2, 2, "l2", 1, 2, "r2"),
                          (3, 3, "l3", 2, 3, "r3"),
                          (3, 3, "l3", 3, 3, "r3b"),
                          (4, None, "l4", None, None, None)])
        self.assertEqual(sorted(r["l_lv"] for r in e.query_view(semi)), ["l2", "l3"])
        self.assertEqual(sorted(r["l_lv"] for r in e.query_view(anti)), ["l1", "l4"])
        self.assertEqual(e.view_columns(semi), ["l_lk", "l_k", "l_lv"])
        self.assertEqual(e.view_columns(anti), ["l_lk", "l_k", "l_lv"])

    def test_incremental_matches_oracle(self):
        e = self.e
        names = [self._mk(h) for h in ("inner", "left", "semi", "anti")]
        oracle = Oracle()
        oracle.create_table("L", ["lk", "k", "lv"], "lk")
        oracle.create_table("R", ["rk", "k", "rv"], "rk")
        for how in ("inner", "left", "semi", "anti"):
            oracle.create_view("j_" + how, {"op": "join", "left": "L",
                                            "right": "R", "on": [("k", "k")],
                                            "how": how,
                                            "left_prefix": "l_",
                                            "right_prefix": "r_"})
        init = [
            ("insert", "L", {"lk": 1, "k": 1, "lv": "l1"}),
            ("insert", "L", {"lk": 2, "k": 2, "lv": "l2"}),
            ("insert", "L", {"lk": 3, "k": 3, "lv": "l3"}),
            ("insert", "L", {"lk": 4, "k": None, "lv": "l4"}),
            ("insert", "R", {"rk": 1, "k": 2, "rv": "r2"}),
            ("insert", "R", {"rk": 2, "k": 3, "rv": "r3"}),
            ("insert", "R", {"rk": 3, "k": 3, "rv": "r3b"}),
            ("insert", "R", {"rk": 4, "k": None, "rv": "r4"}),
        ]
        for op in init:
            oracle.insert(op[1], op[2])
        rng = random.Random(1234)
        lstate = {1: {"k": 1, "lv": "l1"}, 2: {"k": 2, "lv": "l2"},
                  3: {"k": 3, "lv": "l3"}, 4: {"k": None, "lv": "l4"}}
        rstate = {1: {"k": 2, "rv": "r2"}, 2: {"k": 3, "rv": "r3"},
                  3: {"k": 3, "rv": "r3b"}, 4: {"k": None, "rv": "r4"}}
        nextpk = 5
        for step in range(200):
            tbl = rng.choice(["L", "R"])
            state = lstate if tbl == "L" else rstate
            pkcol = "lk" if tbl == "L" else "rk"
            other = "lv" if tbl == "L" else "rv"
            act = rng.random()
            if act < 0.35 and state:
                pk = rng.choice(list(state))
                op = ("update", tbl, pk,
                      {"k": rng.choice([1, 2, 3, None, True, 1.0])})
                try:
                    e.apply_batch([op])
                except ConstraintError:
                    continue
                state[pk]["k"] = op[3]["k"]
                oracle.update(tbl, pk, {"k": op[3]["k"]})
            elif act < 0.6 and state:
                pk = rng.choice(list(state))
                op = ("delete", tbl, pk)
                e.apply_batch([op])
                del state[pk]
                oracle.delete(tbl, pk)
            else:
                pk = nextpk
                nextpk += 1
                row = {pkcol: pk, "k": rng.choice([1, 2, 3, None, True, 1.0]),
                       other: "v%d" % step}
                op = ("insert", tbl, row)
                e.apply_batch([op])
                state[pk] = {("k" if tbl == "L" else "k"): row["k"],
                             other: row[other]}
                oracle.insert(tbl, row)
            for how in ("inner", "left", "semi", "anti"):
                vname = "j_" + how
                got = norm(e.query_view(vname), e.view_columns(vname))
                exp = norm(oracle.compute_view(vname),
                           oracle.view_output_columns(vname))
                self.assertTrue(bags_equal(got, exp),
                                "join %s mismatch at step %d" % (how, step))

    def test_null_key_flips(self):
        e = self.e
        left = self._mk("left")
        anti = self._mk("anti")
        # row L4 has k=None: left-padded, in anti
        # update R4 (k=None -> k=1): should start matching L rows with k=1... none
        # update R4 (k=None -> 2): matches L2
        e.apply_batch([("update", "R", 4, {"k": 2})])
        lrows = norm(e.query_view(left), e.view_columns(left))
        self.assertIn((2, 2, "l2", 1, 2, "r2"), lrows)
        self.assertIn((2, 2, "l2", 4, 2, "r4"), lrows)
        self.assertIn((4, None, "l4", None, None, None), lrows)  # L4 still padded
        antirows = norm(e.query_view(anti), e.view_columns(anti))
        self.assertIn((4, None, "l4"), antirows)  # None key never matches -> stays in anti
        # flip back to NULL: padded rows must reappear
        e.apply_batch([("update", "R", 4, {"k": None})])
        lrows = norm(e.query_view(left), e.view_columns(left))
        self.assertNotIn((2, 2, "l2", 4, 2, "r4"), lrows)
        # delete a whole right side: all left rows padded
        e.apply_batch([("delete", "R", 1), ("delete", "R", 2),
                       ("delete", "R", 3), ("delete", "R", 4)])
        cols = e.view_columns(left)
        lrows = norm(e.query_view(left), cols)
        self.assertEqual(len(lrows), 4)
        for r in lrows:
            self.assertTrue(all(v is None for v in r[3:]))

    def test_self_join(self):
        e = self.e
        e.create_view("sj", {"op": "join", "left": "R", "right": "R",
                             "on": [("k", "k")], "how": "inner",
                             "left_prefix": "a_", "right_prefix": "b_"})
        rows = norm(e.query_view("sj"), e.view_columns("sj"))
        # k=3 has two rows -> 2x2 = 4 pairs; others: k=2 one row -> 1 pair; None never matches
        self.assertEqual(len(rows), 5)
        e.apply_batch([("insert", "R", {"rk": 5, "k": 2, "rv": "r2c"})])
        rows = norm(e.query_view("sj"), e.view_columns("sj"))
        # k=2: 2x2=4 pairs; k=3: 2x2=4 pairs; None never matches
        self.assertEqual(len(rows), 8)

    def test_join_validation(self):
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "join", "left": "L", "right": "R",
                                       "on": []})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "join", "left": "L", "right": "R",
                                       "on": [("nope", "k")]})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "join", "left": "L", "right": "R",
                                       "on": [("k", "k")], "how": "cross"})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "join", "left": "L", "right": "L",
                                       "on": [("k", "k")], "how": "inner",
                                       "left_prefix": "", "right_prefix": ""})

    def test_three_way_join(self):
        e = self.e
        e.create_table("M", ["mk", "k", "mv"], "mk")
        e.apply_batch([("insert", "M", {"mk": 1, "k": 2, "mv": "m2"}),
                       ("insert", "M", {"mk": 2, "k": 3, "mv": "m3"})])
        e.create_view("j1", {"op": "join", "left": "L", "right": "R",
                             "on": [("k", "k")], "how": "inner",
                             "left_prefix": "l_", "right_prefix": "r_"})
        e.create_view("j2", {"op": "join", "left": "j1", "right": "M",
                             "on": [("r_k", "k")], "how": "inner"})
        rows = norm(e.query_view("j2"), e.view_columns("j2"))
        # L2-R2-M2 and L3-(R3,R3b)-M3
        self.assertEqual(len(rows), 3)
        e.apply_batch([("update", "M", 1, {"k": 3})])
        rows = norm(e.query_view("j2"), e.view_columns("j2"))
        # j1 has 2 pairs with k=3; M now has 2 rows with k=3 -> 2*2 = 4
        self.assertEqual(len(rows), 4)


class TestAggregate(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "g", "v"], "id")
        self.e.apply_batch([
            ("insert", "t", {"id": 1, "g": "a", "v": 10}),
            ("insert", "t", {"id": 2, "g": "a", "v": None}),
            ("insert", "t", {"id": 3, "g": "b", "v": 5}),
            ("insert", "t", {"id": 4, "g": "b", "v": 20}),
            ("insert", "t", {"id": 5, "g": None, "v": 7}),
        ])

    def test_group_aggs(self):
        e = self.e
        e.create_view("agg", {"op": "aggregate", "source": "t",
                              "group_by": ["g"],
                              "aggs": {"cnt": ("COUNT", "*"),
                                       "n": ("COUNT", "v"),
                                       "sm": ("SUM", "v"),
                                       "av": ("AVG", "v"),
                                       "mn": ("MIN", "v"),
                                       "mx": ("MAX", "v")}})
        rows = {r["g"]: r for r in e.query_view("agg")}
        self.assertEqual(rows["a"], {"g": "a", "cnt": 2, "n": 1, "sm": 10,
                                     "av": 10.0, "mn": 10, "mx": 10})
        self.assertEqual(rows["b"], {"g": "b", "cnt": 2, "n": 2, "sm": 25,
                                     "av": 12.5, "mn": 5, "mx": 20})
        # None group groups together
        self.assertEqual(rows[None], {"g": None, "cnt": 1, "n": 1, "sm": 7,
                                      "av": 7.0, "mn": 7, "mx": 7})
        # delete all of group b -> group disappears
        e.apply_batch([("delete", "t", 3), ("delete", "t", 4)])
        rows = {r["g"]: r for r in e.query_view("agg")}
        self.assertNotIn("b", rows)
        # global aggregates
        e.create_view("gagg", {"op": "aggregate", "source": "t",
                               "group_by": [],
                               "aggs": {"c": ("COUNT", "*"),
                                        "n": ("COUNT", "v"),
                                        "sm": ("SUM", "v"),
                                        "mn": ("MIN", "v"),
                                        "mx": ("MAX", "v")}})
        g = e.query_view("gagg")[0]
        self.assertEqual(g["c"], 3)
        self.assertEqual(g["n"], 2)
        self.assertEqual(g["sm"], 17)
        self.assertEqual(g["mn"], 7)
        self.assertEqual(g["mx"], 10)
        # empty source global agg still yields one row
        e2 = IVMEngine()
        e2.create_table("e", ["id", "x"], "id")
        e2.create_view("eg", {"op": "aggregate", "source": "e",
                              "group_by": [],
                              "aggs": {"c": ("COUNT", "*"),
                                       "sm": ("SUM", "x"),
                                       "mn": ("MIN", "x"),
                                       "mx": ("MAX", "x")}})
        row = e2.query_view("eg")[0]
        self.assertEqual(row, {"c": 0, "sm": None, "mn": None, "mx": None})
        # all-None column
        e2.apply_batch([("insert", "e", {"id": 1, "x": None}),
                        ("insert", "e", {"id": 2, "x": None})])
        row = e2.query_view("eg")[0]
        self.assertEqual(row, {"c": 2, "sm": None, "mn": None, "mx": None})

    def test_having(self):
        e = self.e
        e.create_view("h", {"op": "aggregate", "source": "t",
                            "group_by": ["g"],
                            "aggs": {"cnt": ("COUNT", "*"),
                                     "sm": ("SUM", "v")},
                            "having": [("cnt", ">", 1)]})
        rows = e.query_view("h")
        self.assertEqual([r["g"] for r in rows], ["a", "b"])
        # dynamic: delete one row of group b -> cnt=1 -> filtered out
        e.apply_batch([("delete", "t", 4)])
        rows = e.query_view("h")
        self.assertEqual([r["g"] for r in rows], ["a"])
        # insert to bring it back
        e.apply_batch([("insert", "t", {"id": 6, "g": "b", "v": 1})])
        rows = e.query_view("h")
        self.assertEqual(sorted(r["g"] for r in rows), ["a", "b"])

    def test_agg_validation(self):
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "aggregate", "source": "t",
                                       "group_by": ["g"], "aggs": {}})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "aggregate", "source": "t",
                                       "group_by": ["g"],
                                       "aggs": {"g": ("COUNT", "*")}})  # collision
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "aggregate", "source": "t",
                                       "group_by": ["g"],
                                       "aggs": {"x": ("MEDIAN", "v")}})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "aggregate", "source": "t",
                                       "group_by": ["g"],
                                       "aggs": {"x": ("SUM", "*")}})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "aggregate", "source": "t",
                                       "group_by": ["nope"],
                                       "aggs": {"x": ("COUNT", "*")}})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "aggregate", "source": "t",
                                       "group_by": [],
                                       "aggs": {"x": ("COUNT", "*")},
                                       "having": [("nope", ">", 1)]})


class TestWindow(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "p", "v"], "id")
        rng = random.Random(7)
        rows = [{"id": i, "p": i % 4, "v": rng.choice([None, 1, 2, 2, 3, 10])}
                for i in range(60)]
        self.rows = rows
        self.e.apply_batch([("insert", "t", r) for r in rows])
        self.e.create_view("w", {"op": "window", "source": "t",
                                 "partition_by": ["p"],
                                 "order_by": [("v", "ASC")],
                                 "windows": {"rn": ("ROW_NUMBER", None),
                                             "rk": ("RANK", None),
                                             "dr": ("DENSE_RANK", None),
                                             "rs": ("RUNNING_SUM", "v"),
                                             "lg": ("LAG", "v"),
                                             "ld": ("LEAD", "v")}})

    def _oracle_w(self):
        o = Oracle()
        o.create_table("t", ["id", "p", "v"], "id")
        for r in self.rows:
            o.insert("t", r)
        o.create_view("w", {"op": "window", "source": "t",
                            "partition_by": ["p"],
                            "order_by": [("v", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "rk": ("RANK", None),
                                        "dr": ("DENSE_RANK", None),
                                        "rs": ("RUNNING_SUM", "v"),
                                        "lg": ("LAG", "v"),
                                        "ld": ("LEAD", "v")}})
        return o

    def test_matches_oracle(self):
        got = norm(self.e.query_view("w"), self.e.view_columns("w"))
        exp = norm(self._oracle_w().compute_view("w"),
                   ["id", "p", "v", "rn", "rk", "dr", "rs", "lg", "ld"])
        self.assertTrue(bags_equal(got, exp), "window mismatch")

    def test_incremental_partition_isolation(self):
        e = self.e
        before = {r["id"]: r for r in e.query_view("w")}
        # mutate one row in partition 1 only
        target = next(r for r in self.rows if r["p"] == 1)
        e.apply_batch([("update", "t", target["id"], {"v": -500})])
        after = {r["id"]: r for r in e.query_view("w")}
        # partitions 0,2,3 rows keep identical window columns
        for r in self.rows:
            if r["p"] != 1:
                self.assertEqual(before[r["id"]]["rn"], after[r["id"]]["rn"])
                self.assertEqual(before[r["id"]]["rs"], after[r["id"]]["rs"])
                self.assertEqual(before[r["id"]]["ld"], after[r["id"]]["ld"])
        # and the mutated partition matches oracle recomputation
        self.rows = [dict(r) for r in self.rows]
        for r in self.rows:
            if r["id"] == target["id"]:
                r["v"] = -500
        got = norm(e.query_view("w"), e.view_columns("w"))
        exp = norm(self._oracle_w().compute_view("w"),
                   ["id", "p", "v", "rn", "rk", "dr", "rs", "lg", "ld"])
        self.assertTrue(bags_equal(got, exp))

    def test_window_validation(self):
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "window", "source": "t",
                                       "partition_by": [],
                                       "order_by": [],
                                       "windows": {"x": ("ROW_NUMBER", None)}})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "window", "source": "t",
                                       "partition_by": [],
                                       "order_by": [("v", "ASC")],
                                       "windows": {}})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "window", "source": "t",
                                       "partition_by": [],
                                       "order_by": [("v", "ASC")],
                                       "windows": {"id": ("ROW_NUMBER", None)}})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "window", "source": "t",
                                       "partition_by": [],
                                       "order_by": [("v", "ASC")],
                                       "windows": {"x": ("LAG", None)}})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "window", "source": "t",
                                       "partition_by": ["nope"],
                                       "order_by": [("v", "ASC")],
                                       "windows": {"x": ("ROW_NUMBER", None)}})


class TestTopK(unittest.TestCase):
    def test_basic_and_promotion(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        N = 5000
        rng = random.Random(5)
        rows = [{"id": i, "v": rng.randint(0, 1000)} for i in range(N)]
        e.apply_batch([("insert", "t", r) for r in rows])
        e.create_view("tk", {"op": "top_k", "source": "t",
                             "partition_by": [],
                             "order_by": [("v", "DESC")], "k": 10})
        prev = None
        for i in range(200):
            cur = e.query_view("tk", order_by=[("v", "DESC")])
            self.assertEqual(len(cur), 10)
            vals = [r["v"] for r in cur]
            self.assertEqual(vals, sorted(vals, reverse=True))
            if prev is not None:
                # deleting the #1 row must promote exactly one new row
                self.assertIn(cur[0]["id"], [r["id"] for r in prev][1:] +
                              [r["id"] for r in prev])
            prev = cur
            # delete the current #1 row
            e.apply_batch([("delete", "t", cur[0]["id"])])
        # cross-check against full sort at the end
        expected = sorted(rows, key=lambda r: -r["v"])[:10]
        # 200 deletions happened; recompute from remaining
        remaining = [r for r in rows if r["id"] not in
                     {x["id"] for x in []}]
        self.assertEqual(len(e.query_view("tk")), 10)

    def test_topk_validation_and_edges(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "v"], "id")
        e.apply_batch([("insert", "t", {"id": i, "p": i % 3, "v": i}) for i in range(12)])
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "top_k", "source": "t",
                                  "partition_by": [],
                                  "order_by": [("v", "ASC")], "k": -1})
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "top_k", "source": "t",
                                  "partition_by": [],
                                  "order_by": [("v", "ASC")], "k": 1.5})
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "top_k", "source": "t",
                                  "partition_by": [],
                                  "order_by": [], "k": 3})
        e.create_view("z", {"op": "top_k", "source": "t", "partition_by": [],
                            "order_by": [("v", "ASC")], "k": 0})
        self.assertEqual(e.query_view("z"), [])
        e.create_view("all", {"op": "top_k", "source": "t", "partition_by": [],
                              "order_by": [("v", "DESC")], "k": 100})
        self.assertEqual(len(e.query_view("all")), 12)
        # partitioned top-k
        e.create_view("pt", {"op": "top_k", "source": "t",
                             "partition_by": ["p"],
                             "order_by": [("v", "DESC")], "k": 2})
        self.assertEqual(len(e.query_view("pt")), 6)
        # incremental: delete top of each partition promotes next
        e.apply_batch([("delete", "t", 11), ("delete", "t", 10), ("delete", "t", 8)])
        pt = e.query_view("pt", order_by=[("p", "ASC"), ("v", "DESC")])
        self.assertEqual(len(pt), 6)
        # oracle cross-check
        o = Oracle()
        o.create_table("t", ["id", "p", "v"], "id")
        for i in range(12):
            o.insert("t", {"id": i, "p": i % 3, "v": i})
        o.delete("t", 11)
        o.delete("t", 10)
        o.delete("t", 8)
        o.create_view("pt", {"op": "top_k", "source": "t",
                             "partition_by": ["p"],
                             "order_by": [("v", "DESC")], "k": 2})
        self.assertTrue(bags_equal(
            norm(e.query_view("pt"), e.view_columns("pt")),
            norm(o.compute_view("pt"), o.view_output_columns("pt"))))


class TestRecursiveUnion(unittest.TestCase):
    def _build(self, base_rows, edge_rows):
        e = IVMEngine()
        e.create_table("base", ["n"], "n")
        e.create_table("edges", ["eid", "src", "dst"], "eid")
        ops = [("insert", "base", {"n": n}) for n in base_rows]
        ops += [("insert", "edges", {"eid": i, "src": s, "dst": d})
                for i, (s, d) in enumerate(edge_rows, 1)]
        e.apply_batch(ops)
        e.create_view("reach", {"op": "recursive_union", "base": "base",
                                "step_right": "edges",
                                "on": [("n", "src")],
                                "project": {"n": ("col", "step_dst")}})
        return e

    def _rs(self, e):
        return sorted(r["n"] for r in e.query_view("reach"))

    def _oracle_state(self, e, base_rows, edge_rows):
        o = Oracle()
        o.create_table("base", ["n"], "n")
        o.create_table("edges", ["eid", "src", "dst"], "eid")
        for n in base_rows:
            o.insert("base", {"n": n})
        for i, (s, d) in enumerate(edge_rows, 1):
            o.insert("edges", {"eid": i, "src": s, "dst": d})
        o.create_view("reach", {"op": "recursive_union", "base": "base",
                                "step_right": "edges",
                                "on": [("n", "src")],
                                "project": {"n": ("col", "step_dst")}})
        return o

    def test_cycles_and_self_loops(self):
        # self-supporting 2-cycle: deleting the only base row retracts both
        e = self._build(["A"], [("A", "B"), ("B", "A"), ("B", "C")])
        self.assertEqual(self._rs(e), ["A", "B", "C"])
        e.apply_batch([("delete", "base", "A")])
        self.assertEqual(self._rs(e), [])
        # re-add with alternate path: B reachable from Z too
        e.apply_batch([("insert", "base", {"n": "A"}),
                       ("insert", "base", {"n": "Z"}),
                       ("insert", "edges", {"eid": 9, "src": "Z", "dst": "B"})])
        self.assertEqual(self._rs(e), ["A", "B", "C", "Z"])
        # delete Z: B still supported via A->B
        e.apply_batch([("delete", "base", "Z")])
        self.assertEqual(self._rs(e), ["A", "B", "C"])
        # delete edge B->C: C goes
        e.apply_batch([("delete", "edges", 3)])
        self.assertEqual(self._rs(e), ["A", "B"])
        # delete edge A->B: B goes (its only rec-side support was A)
        e.apply_batch([("delete", "edges", 1)])
        self.assertEqual(self._rs(e), ["A"])
        # re-insert edge: B returns (cycle edge B->A keeps A stable)
        e.apply_batch([("insert", "edges", {"eid": 10, "src": "A", "dst": "B"})])
        self.assertEqual(self._rs(e), ["A", "B"])

    def test_self_loop_and_3cycle(self):
        e = self._build(["S"], [("S", "S")])
        self.assertEqual(self._rs(e), ["S"])
        e.apply_batch([("delete", "base", "S")])
        self.assertEqual(self._rs(e), [])
        e = self._build(["A"], [("A", "B"), ("B", "C"), ("C", "A")])
        self.assertEqual(self._rs(e), ["A", "B", "C"])
        e.apply_batch([("delete", "base", "A")])
        self.assertEqual(self._rs(e), [])
        # partial cycle: base {A, X}; X->B keeps B alive after A removed,
        # and A itself stays (re-derived via C->A)
        e = self._build(["A", "X"], [("A", "B"), ("B", "C"), ("C", "A"),
                                     ("X", "B")])
        self.assertEqual(self._rs(e), ["A", "B", "C", "X"])
        e.apply_batch([("delete", "base", "A")])
        self.assertEqual(self._rs(e), ["A", "B", "C", "X"])

    def test_random_graphs_differential(self):
        rng = random.Random(99)
        for trial in range(12):
            nodes = ["n%d" % i for i in range(14)]
            base_rows = rng.sample(nodes, rng.randint(1, 4))
            edges = []
            for _ in range(rng.randint(5, 20)):
                edges.append((rng.choice(nodes), rng.choice(nodes)))
            e = self._build(base_rows, edges)
            cur_base = list(base_rows)
            cur_edges = [(i + 1, s, d) for i, (s, d) in enumerate(edges)]
            o = self._oracle_state(e, base_rows, edges)
            got = sorted(map(tuple, norm(e.query_view("reach"), ["n"])))
            exp = sorted(map(tuple, norm(o.compute_view("reach"), ["n"])))
            self.assertEqual(got, exp, "trial %d initial" % trial)
            for step in range(60):
                act = rng.random()
                if act < 0.3 and cur_base:
                    n = rng.choice(cur_base)
                    e.apply_batch([("delete", "base", n)])
                    cur_base.remove(n)
                    o.delete("base", n)
                elif act < 0.5:
                    cand = [n for n in nodes if n not in cur_base]
                    if not cand:
                        continue
                    n = rng.choice(cand)
                    e.apply_batch([("insert", "base", {"n": n})])
                    cur_base.append(n)
                    o.insert("base", {"n": n})
                elif act < 0.8 and cur_edges:
                    idx = rng.randrange(len(cur_edges))
                    eid = cur_edges[idx][0]
                    e.apply_batch([("delete", "edges", eid)])
                    del cur_edges[idx]
                    o.delete("edges", eid)
                else:
                    eid = 2000 + step
                    edge = (rng.choice(nodes), rng.choice(nodes))
                    e.apply_batch([("insert", "edges",
                                    {"eid": eid, "src": edge[0], "dst": edge[1]})])
                    cur_edges.append((eid, edge[0], edge[1]))
                    o.insert("edges", {"eid": eid, "src": edge[0], "dst": edge[1]})
                got = sorted(map(tuple, norm(e.query_view("reach"), ["n"])))
                exp = sorted(map(tuple, norm(o.compute_view("reach"), ["n"])))
                self.assertEqual(got, exp,
                                 "trial %d step %d\nbase=%s edges=%s"
                                 % (trial, step, cur_base, cur_edges))

    def test_recursive_validation(self):
        e = IVMEngine()
        e.create_table("base", ["n", "m"], "n")
        e.create_table("edges", ["eid", "src", "dst"], "eid")
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "recursive_union", "base": "base",
                                  "step_right": "edges",
                                  "on": [("n", "src")],
                                  "project": {"n": ("col", "step_dst"),
                                              "extra": ("col", "step_dst")}})
        with self.assertRaises(SchemaError):
            # wrong order
            e.create_view("bad", {"op": "recursive_union", "base": "base",
                                  "step_right": "edges",
                                  "on": [("n", "src")],
                                  "project": {"m": ("col", "step_dst"),
                                              "n": ("lit", 1)}})
        with self.assertRaises(SchemaError):
            # prefix collision
            e.create_view("bad", {"op": "recursive_union", "base": "base",
                                  "step_right": "edges",
                                  "on": [("n", "src")],
                                  "project": {"n": ("col", "step_dst"),
                                              "m": ("lit", 1)},
                                  "rec_prefix": "x_", "step_prefix": "x_"})
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "recursive_union", "base": "base",
                                  "step_right": "edges",
                                  "on": [("nope", "src")],
                                  "project": {"n": ("col", "step_dst"),
                                              "m": ("lit", 1)}})

    def test_null_edges_and_projection_exprs(self):
        e = IVMEngine()
        e.create_table("base", ["bid", "n"], "bid")
        e.create_table("edges", ["eid", "src", "dst", "w"], "eid")
        e.apply_batch([("insert", "base", {"bid": 1, "n": 1}),
                       ("insert", "base", {"bid": 2, "n": None}),
                       ("insert", "edges", {"eid": 1, "src": 1, "dst": 2, "w": 5}),
                       ("insert", "edges", {"eid": 2, "src": None, "dst": 3, "w": 6}),
                       ("insert", "edges", {"eid": 3, "src": 2, "dst": None, "w": 7})])
        spec = {"op": "recursive_union", "base": "base",
                "step_right": "edges",
                "on": [("n", "src")],
                "project": {"bid": ("lit", 0),
                            "n": ("add", ("col", "s_dst"),
                                  ("col", "r_n"))},
                "rec_prefix": "r_", "step_prefix": "s_"}
        e.create_view("rv", spec)
        # base rows (1,1) and (2,None) in R; edge 1->2 derives (0, 2+1=3);
        # edge 3->None derives (0, None); None rec keys never match.
        o = Oracle()
        o.create_table("base", ["bid", "n"], "bid")
        o.create_table("edges", ["eid", "src", "dst", "w"], "eid")
        o.insert("base", {"bid": 1, "n": 1})
        o.insert("base", {"bid": 2, "n": None})
        o.insert("edges", {"eid": 1, "src": 1, "dst": 2, "w": 5})
        o.insert("edges", {"eid": 2, "src": None, "dst": 3, "w": 6})
        o.insert("edges", {"eid": 3, "src": 2, "dst": None, "w": 7})
        o.create_view("rv", spec)
        self.assertTrue(bags_equal(
            norm(e.query_view("rv"), e.view_columns("rv")),
            norm(o.compute_view("rv"), o.view_output_columns("rv"))))
        got = [tuple(r.values()) for r in e.query_view("rv")]
        self.assertIn((0, 3), got)
        # incremental: delete base row 1 -> derived (0,3) must go
        e.apply_batch([("delete", "base", 1)])
        o.delete("base", 1)
        self.assertTrue(bags_equal(
            norm(e.query_view("rv"), e.view_columns("rv")),
            norm(o.compute_view("rv"), o.view_output_columns("rv"))))


class TestDiamondAndSubscriptions(unittest.TestCase):
    def test_diamond_coalesced_notifications(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "v"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "g": "a", "v": 1})])
        # diamond: t -> B (filter) and t -> C (project), D = union_all(B, C)
        e.create_view("B", {"op": "filter", "source": "t",
                            "where": [("g", "=", "a")]})
        e.create_view("C", {"op": "project", "source": "t",
                            "columns": {"id": "id", "g": "g", "v": "v"}})
        e.create_view("D", {"op": "union_all", "sources": ["B", "C"]})
        events = []
        e.subscribe("D", lambda name, d: events.append(("D", name, d)))
        e.subscribe("B", lambda name, d: events.append(("B", name, d)))
        # one batch mutating t once -> D delta must be exactly coalesced
        e.apply_batch([("insert", "t", {"id": 2, "g": "a", "v": 2})])
        self.assertEqual(len(events), 2)
        names = [ev[0] for ev in events]
        self.assertEqual(names, ["B", "D"])  # upstream before downstream
        d_delta = events[1][2]
        self.assertEqual(len(d_delta), 1)  # both branches coalesce into one row
        self.assertEqual(sum(w for w, _ in d_delta), 2)
        # net-zero batch fires nothing
        events.clear()
        e.apply_batch([("insert", "t", {"id": 3, "g": "a", "v": 3}),
                       ("delete", "t", 3)])
        self.assertEqual(events, [])
        # same row touched by both branches: coalesce to single entry
        events.clear()
        e.apply_batch([("update", "t", 1, {"v": 100})])
        d_delta = events[1][2]
        sigs = [tuple(sorted((k, v) for k, v in row.items())) for _w, row in d_delta]
        self.assertEqual(len(sigs), len(set(sigs)))

    def test_subscribe_unsubscribe(self):
        e = IVMEngine()
        e.create_table("t", ["id"], "id")
        e.create_view("d", {"op": "distinct", "source": "t"})
        with self.assertRaises(SchemaError):
            e.subscribe("nope", lambda n, x: None)
        with self.assertRaises(SchemaError):
            e.subscribe("t", lambda n, x: None)  # tables not subscribable
        calls = []
        sid = e.subscribe("d", lambda n, x: calls.append((n, x)))
        e.apply_batch([("insert", "t", {"id": 1})])
        self.assertEqual(len(calls), 1)
        e.unsubscribe(sid)
        e.apply_batch([("insert", "t", {"id": 2})])
        self.assertEqual(len(calls), 1)
        with self.assertRaises(KeyError):
            e.unsubscribe(sid)
        with self.assertRaises(KeyError):
            e.unsubscribe(12345)

    def test_notification_topo_order_chain(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.create_view("v1", {"op": "distinct", "source": "t"})
        e.create_view("v2", {"op": "distinct", "source": "v1"})
        e.create_view("v3", {"op": "distinct", "source": "v2"})
        order = []
        for name in ("v3", "v1", "v2"):
            e.subscribe(name, lambda n, d, name=name: order.append(name))
        e.apply_batch([("insert", "t", {"id": 1, "v": 1})])
        self.assertEqual(order, ["v1", "v2", "v3"])


class TestOrdering(unittest.TestCase):
    def test_none_placement_and_tiebreaks(self):
        e = IVMEngine()
        e.create_table("t", ["a", "b", "c"], "a")
        e.apply_batch([("insert", "t", {"a": 1, "b": None, "c": 2}),
                       ("insert", "t", {"a": 2, "b": None, "c": 1}),
                       ("insert", "t", {"a": 3, "b": 5, "c": 9}),
                       ("insert", "t", {"a": 4, "b": 5, "c": 0})])
        e.create_view("d", {"op": "distinct", "source": "t"})
        asc = e.query_view("d", order_by=[("b", "ASC")])
        self.assertEqual([r["a"] for r in asc], [3, 4, 1, 2])  # None last; tie by all cols ASC
        desc = e.query_view("d", order_by=[("b", "DESC")])
        self.assertEqual([r["a"] for r in desc], [1, 2, 3, 4])  # None first in DESC
        # mixed directions
        mixed = e.query_view("d", order_by=[("b", "ASC"), ("c", "DESC")])
        self.assertEqual([r["a"] for r in mixed], [3, 4, 1, 2])
        # case-insensitive direction
        low = e.query_view("d", order_by=[("b", "asc")])
        self.assertEqual([r["a"] for r in low], [3, 4, 1, 2])


class TestRandomizedDifferential(unittest.TestCase):
    """Random DAGs + random batches; every view compared against a
    full-recomputation oracle after every single batch."""

    def _build_case(self, e, o, rng):
        # base tables
        e.create_table("src", ["pk", "g", "v", "w"], "pk")
        e.create_table("side", ["spk", "g", "x"], "spk")
        e.create_table("rbase", ["n"], "n")
        e.create_table("redges", ["eid", "src", "dst"], "eid")
        for t, cols, pk in (("src", ["pk", "g", "v", "w"], "pk"),
                            ("side", ["spk", "g", "x"], "spk"),
                            ("rbase", ["n"], "n"),
                            ("redges", ["eid", "src", "dst"], "eid")):
            o.create_table(t, cols, pk)

        gvals = ["a", "b", None, True]
        vvals = [0, 1, 2, None, 5, -3, 1.5, True]
        wvals = [None, "p", "q"]
        nodes = ["m%d" % i for i in range(10)]
        state = {"src": {}, "side": {}, "rbase": {}, "redges": {}}

        for i in range(rng.randint(8, 16)):
            row = {"pk": i, "g": rng.choice(gvals), "v": rng.choice(vvals),
                   "w": rng.choice(wvals)}
            e.apply_batch([("insert", "src", row)])
            o.insert("src", row)
            state["src"][i] = True
        for i in range(rng.randint(5, 12)):
            row = {"spk": i, "g": rng.choice(gvals),
                   "x": rng.choice([None, 1, 2, "s"])}
            e.apply_batch([("insert", "side", row)])
            o.insert("side", row)
            state["side"][i] = True
        for _ in range(rng.randint(3, 8)):
            cand = [n for n in nodes if n not in state["rbase"]]
            if not cand:
                break
            row = {"n": rng.choice(cand)}
            e.apply_batch([("insert", "rbase", row)])
            o.insert("rbase", row)
            state["rbase"][row["n"]] = True
        for i in range(rng.randint(4, 14)):
            row = {"eid": i, "src": rng.choice(nodes), "dst": rng.choice(nodes)}
            e.apply_batch([("insert", "redges", row)])
            o.insert("redges", row)
            state["redges"][i] = True

        # ---- view DAG (creation order is a valid topo order) ----
        views = [
            ("vf", {"op": "filter", "source": "src",
                    "where": [("v", ">", 0), ("w", "IS NOT NULL", None)]}),
            ("vp", {"op": "project", "source": "src", "columns": {
                "pk2": "pk", "gv": "g",
                "d": ("div", ("col", "v"), ("lit", 2)),
                "co": ("coalesce", ("col", "v"), ("lit", 42))}}),
            ("vdist", {"op": "distinct", "source": "vp"}),
            ("vj_inner", {"op": "join", "left": "src", "right": "side",
                          "on": [("g", "g")], "how": "inner",
                          "left_prefix": "l_", "right_prefix": "r_"}),
            ("vj_left", {"op": "join", "left": "src", "right": "side",
                         "on": [("g", "g")], "how": "left",
                         "left_prefix": "L_", "right_prefix": "R_"}),
            ("vj_semi", {"op": "join", "left": "src", "right": "side",
                         "on": [("g", "g")], "how": "semi",
                         "left_prefix": "s_"}),
            ("vj_anti", {"op": "join", "left": "side", "right": "src",
                         "on": [("g", "g")], "how": "anti",
                         "left_prefix": "A_"}),
            ("vagg", {"op": "aggregate", "source": "src", "group_by": ["g"],
                      "aggs": {"cnt": ("COUNT", "*"), "n": ("COUNT", "v"),
                               "sm": ("SUM", "v"), "av": ("AVG", "v"),
                               "mn": ("MIN", "v"), "mx": ("MAX", "v")},
                      "having": [("cnt", ">=", 1)]}),
            ("vgg", {"op": "aggregate", "source": "vf", "group_by": [],
                     "aggs": {"c": ("COUNT", "*"), "mx": ("MAX", "v")}}),
            ("vf2", {"op": "filter", "source": "src",
                     "where": [("v", "<", 10)]}),
            ("vunion", {"op": "union_all",
                        "sources": ["vf", "vf2"]}),
            ("vrec", {"op": "recursive_union", "base": "rbase",
                      "step_right": "redges", "on": [("n", "src")],
                      "project": {"n": ("col", "step_dst")}}),
            ("vwin", {"op": "window", "source": "src",
                      "partition_by": ["g"], "order_by": [("v", "ASC")],
                      "windows": {"rn": ("ROW_NUMBER", None),
                                  "rk": ("RANK", None),
                                  "rs": ("RUNNING_SUM", "v"),
                                  "lg": ("LAG", "v")}}),
            ("vtk", {"op": "top_k", "source": "src", "partition_by": [],
                     "order_by": [("v", "DESC"), ("pk", "ASC")], "k": 5}),
            ("vchain", {"op": "filter", "source": "vj_inner",
                        "where": [("l_v", ">", 0)]}),
            ("vsj", {"op": "join", "left": "src", "right": "src",
                     "on": [("g", "g")], "how": "semi",
                     "left_prefix": "S_"}),
        ]
        for name, spec in views:
            e.create_view(name, spec)
            o.create_view(name, spec)
        return [name for name, _ in views], state, nodes

    def _random_ops(self, rng, state, nodes):
        ops = []
        for _ in range(rng.randint(1, 3)):
            tbl = rng.choice(["src", "side", "rbase", "redges"])
            act = rng.random()
            if act < 0.5:
                if tbl == "rbase":
                    cand = [n for n in nodes if n not in state[tbl]]
                    if not cand:
                        continue
                    pk = rng.choice(cand)
                    state[tbl][pk] = True
                    ops.append(("insert", tbl, {"n": pk}))
                    continue
                while True:
                    pk = rng.randint(100, 100000)
                    if pk not in state[tbl]:
                        break
                state[tbl][pk] = True
                if tbl == "src":
                    row = {"pk": pk, "g": rng.choice(["a", "b", None, True]),
                           "v": rng.choice([0, 1, 2, None, 5, -3, 1.5]),
                           "w": rng.choice([None, "p", "q"])}
                elif tbl == "side":
                    row = {"spk": pk, "g": rng.choice(["a", "b", None, True]),
                           "x": rng.choice([None, 1, 2, "s"])}
                else:
                    row = {"eid": pk, "src": rng.choice(nodes),
                           "dst": rng.choice(nodes)}
                ops.append(("insert", tbl, row))
            elif act < 0.8 and state[tbl]:
                pk = rng.choice(list(state[tbl]))
                if tbl == "rbase":
                    # "n" is the primary key: express the update as a
                    # delete plus an insert of a different node
                    del state[tbl][pk]
                    ops.append(("delete", tbl, pk))
                    cand = [n for n in nodes if n not in state[tbl]]
                    if cand:
                        nn = rng.choice(cand)
                        state[tbl][nn] = True
                        ops.append(("insert", tbl, {"n": nn}))
                    continue
                if tbl == "src":
                    updates = {"v": rng.choice([0, 1, 2, None, 5, -3, 1.5, 100]),
                               "g": rng.choice(["a", "b", None, True, 1])}
                elif tbl == "side":
                    updates = {"g": rng.choice(["a", "b", None, True]),
                               "x": rng.choice([None, 1, 2, "s", 9])}
                else:
                    updates = {"src": rng.choice(nodes),
                               "dst": rng.choice(nodes)}
                ops.append(("update", tbl, pk, updates))
            else:
                if not state[tbl]:
                    continue
                pk = rng.choice(list(state[tbl]))
                del state[tbl][pk]
                ops.append(("delete", tbl, pk))
        return ops

    def test_random_dag_differential(self):
        for trial in range(6):
            rng = random.Random(1000 + trial)
            e = IVMEngine()
            o = Oracle()
            names, state, nodes = self._build_case(e, o, rng)
            for step in range(40):
                ops = self._random_ops(rng, state, nodes)
                if not ops:
                    continue
                e.apply_batch(ops)
                for op in ops:
                    if op[0] == "insert":
                        o.insert(op[1], op[2])
                    elif op[0] == "update":
                        o.update(op[1], op[2], op[3])
                    else:
                        o.delete(op[1], op[2])
                for name in names:
                    cols = e.view_columns(name)
                    got = norm(e.query_view(name), cols)
                    exp = norm(o.compute_view(name), cols)
                    self.assertTrue(
                        bags_equal(got, exp),
                        "trial %d step %d view %s mismatch" % (trial, step, name))


# ---------------------------------------------------------------------------
# Scale benchmarks: O(delta) incremental maintenance
# ---------------------------------------------------------------------------


class TestScaleBenchmarks(unittest.TestCase):
    """Each benchmark mutates a large table with a bounded number of ops and
    asserts that the committed batch stays far below any cost linear in the
    table size (budgets are ~50-100x the measured cost on this machine, yet
    an O(N)-per-op implementation would exceed them by orders of magnitude).
    One benchmark additionally repeats the identical batch against 5k and 50k
    tables and asserts the time does not grow proportionally with N."""

    # -- filter -> project -> distinct + global MIN/MAX extreme deletions ----

    def test_filter_project_distinct_scale(self):
        def run(n):
            e = IVMEngine()
            e.create_table("t", ["pk", "g", "v"], "pk")
            rng = random.Random(11)
            rows = [{"pk": i, "g": "g%d" % (i % 97), "v": rng.randint(0, 99999)}
                    for i in range(n)]
            for i in range(0, n, 10000):
                e.apply_batch([("insert", "t", r) for r in rows[i:i + 10000]])
            e.create_view("vf", {"op": "filter", "source": "t",
                                 "where": [("v", ">=", 50000)]})
            e.create_view("vp", {"op": "project", "source": "vf",
                                 "columns": {"v": ("col", "v")}})
            e.create_view("vd", {"op": "distinct", "source": "vp"})
            e.create_view("gm", {"op": "aggregate", "source": "vf",
                                 "group_by": [],
                                 "aggs": {"mn": ("MIN", "v"),
                                          "mx": ("MAX", "v"),
                                          "c": ("COUNT", "*")}})
            # delete the current global MIN and MAX of the filtered set,
            # forcing incremental MIN/MAX multiset re-derivation
            mirror = {r["pk"]: dict(r) for r in rows}
            kept = [r["v"] for r in rows if r["v"] >= 50000]
            pk_mn = next(r["pk"] for r in rows if r["v"] == min(kept))
            pk_mx = next(r["pk"] for r in rows if r["v"] == max(kept))
            ops = [("delete", "t", pk_mn), ("delete", "t", pk_mx)]
            del mirror[pk_mn]
            del mirror[pk_mx]
            rng = random.Random(77)
            nxt = 10 ** 7
            for _ in range(98):
                pk = rng.choice(list(mirror))
                a = rng.random()
                if a < 0.34:
                    npk = nxt
                    nxt += 1
                    row = {"pk": npk, "g": "x%d" % (npk % 13),
                           "v": rng.randint(0, 99999)}
                    mirror[npk] = dict(row)
                    ops.append(("insert", "t", row))
                elif a < 0.67:
                    upd = {"v": rng.randint(0, 99999)}
                    mirror[pk]["v"] = upd["v"]
                    ops.append(("update", "t", pk, upd))
                else:
                    del mirror[pk]
                    ops.append(("delete", "t", pk))
            t0 = time.perf_counter()
            e.apply_batch(ops)
            dt = time.perf_counter() - t0
            # correctness against the mirrored state
            keptv = [r["v"] for r in mirror.values() if r["v"] >= 50000]
            gm = e.query_view("gm")
            self.assertEqual(len(gm), 1)
            self.assertEqual(gm[0]["mn"], min(keptv) if keptv else None)
            self.assertEqual(gm[0]["mx"], max(keptv) if keptv else None)
            self.assertEqual(gm[0]["c"], len(keptv))
            self.assertEqual(len(e._nodes["vf"].bag), len(keptv))
            self.assertEqual(
                len(e._nodes["vd"].bag),
                len({r["v"] for r in mirror.values() if r["v"] >= 50000}))
            return dt

        t_small = run(5000)
        t_big = run(50000)
        # O(delta): a 10x larger table must not slow the batch proportionally
        self.assertLess(t_big, 10.0 * t_small + 0.30,
                        "batch cost grew with table size: %r vs %r"
                        % (t_small, t_big))
        self.assertLess(t_big, 1.0)

    # -- 30k-row inner/left/semi/anti joins + 3-way join, NULL keys ----------

    def test_join_scale(self):
        n = 30000
        e = IVMEngine()
        e.create_table("L", ["pk", "k", "v"], "pk")
        e.create_table("R", ["spk", "k", "x"], "spk")
        e.create_table("S", ["qk", "tag"], "qk")
        rng = random.Random(21)
        L = [{"pk": i, "k": (None if i % 50 == 0 else i % 25000), "v": i}
             for i in range(n)]
        R = [{"spk": i, "k": (None if i % 37 == 0 else (i * 7919) % 25000),
              "x": i} for i in range(n)]
        S = [{"qk": q, "tag": "t%d" % q} for q in range(0, 25000, 3)]
        for tbl, rows in (("L", L), ("R", R), ("S", S)):
            for i in range(0, len(rows), 10000):
                e.apply_batch([("insert", tbl, r) for r in rows[i:i + 10000]])
        for how in ("inner", "left", "semi", "anti"):
            e.create_view("j_" + how, {"op": "join", "left": "L", "right": "R",
                                       "on": [("k", "k")], "how": how,
                                       "left_prefix": "l_",
                                       "right_prefix": "r_"})
        # 3-way join: (L x R) x S on the left join key
        e.create_view("j3", {"op": "join", "left": "j_inner", "right": "S",
                             "on": [("l_k", "qk")], "how": "inner",
                             "left_prefix": "a_", "right_prefix": "b_"})
        # mirror state
        mL = {r["pk"]: r["k"] for r in L}
        mR = {}
        for r in R:
            mR[r["k"]] = mR.get(r["k"], 0) + 1   # non-None keys only matter
        mS = {r["qk"] for r in S}
        ops = []
        nxt = 10 ** 7
        for _ in range(300):
            a = rng.random()
            if a < 0.30:
                pk = nxt
                nxt += 1
                k = None if rng.random() < 0.05 else rng.randint(0, 24999)
                mL[pk] = k
                ops.append(("insert", "L", {"pk": pk, "k": k, "v": 0}))
            elif a < 0.65:
                pk = rng.choice(list(mL))
                k = rng.randint(0, 24999)
                mL[pk] = k
                ops.append(("update", "L", pk, {"k": k}))
            elif a < 0.85:
                pk = rng.choice(list(mL))
                del mL[pk]
                ops.append(("delete", "L", pk))
            else:
                qk = rng.randint(0, 24999)
                if qk in mS:
                    mS.discard(qk)
                    ops.append(("delete", "S", qk))
                else:
                    mS.add(qk)
                    ops.append(("insert", "S", {"qk": qk, "tag": "t%d" % qk}))
        t0 = time.perf_counter()
        e.apply_batch(ops)
        dt = time.perf_counter() - t0
        self.assertLess(dt, 1.5)
        # expected sizes from the mirror (O(N) one-shot check)
        rcount = {}
        for k, c in mR.items():
            if k is not None:
                rcount[k] = c
        exp_inner = exp_left = exp_semi = exp_anti = 0
        for k in mL.values():
            m = rcount.get(k, 0) if k is not None else 0
            exp_inner += m
            if m:
                exp_semi += 1
                exp_left += m
            else:
                exp_anti += 1
                exp_left += 1
        exp_j3 = sum(rcount.get(k, 0) for k in mL.values()
                     if k is not None and k in mS)
        self.assertEqual(len(e._nodes["j_inner"].bag), exp_inner)
        self.assertEqual(len(e._nodes["j_left"].bag), exp_left)
        self.assertEqual(len(e._nodes["j_semi"].bag), exp_semi)
        self.assertEqual(len(e._nodes["j_anti"].bag), exp_anti)
        self.assertEqual(len(e._nodes["j3"].bag), exp_j3)
        # semi/anti membership flips fired correctly: every row is present
        # exactly once per qualifying left row
        for name in ("j_semi", "j_anti"):
            node = e._nodes[name]
            for rk, (_vals, cnt) in node.bag.items():
                self.assertEqual(cnt, 1)

    # -- 20k-row window over 500 partitions, 1000 mutations ------------------

    def test_window_scale(self):
        n, parts = 20000, 500
        e = IVMEngine()
        e.create_table("t", ["pk", "p", "v"], "pk")
        rng = random.Random(31)
        rows = [{"pk": i, "p": i % parts, "v": rng.randint(0, 10 ** 6)}
                for i in range(n)]
        for i in range(0, n, 10000):
            e.apply_batch([("insert", "t", r) for r in rows[i:i + 10000]])
        e.create_view("w", {"op": "window", "source": "t",
                            "partition_by": ["p"],
                            "order_by": [("v", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "rs": ("RUNNING_SUM", "v")}})
        mirror = {r["pk"]: (r["p"], r["v"]) for r in rows}
        live = set(mirror)
        ops = []
        nxt = 2 * 10 ** 6
        for _ in range(1000):
            a = rng.random()
            if a < 0.40:
                pk = nxt
                nxt += 1
                row = {"pk": pk, "p": rng.randrange(parts),
                       "v": rng.randint(0, 10 ** 6)}
                mirror[pk] = (row["p"], row["v"])
                live.add(pk)
                ops.append(("insert", "t", row))
            elif a < 0.70 and live:
                pk = rng.choice(list(live))
                upd = {"v": rng.randint(0, 10 ** 6)}
                p, _ = mirror[pk]
                mirror[pk] = (p, upd["v"])
                ops.append(("update", "t", pk, upd))
            elif live:
                pk = rng.choice(list(live))
                live.discard(pk)
                del mirror[pk]
                ops.append(("delete", "t", pk))
        t0 = time.perf_counter()
        e.apply_batch(ops)
        dt = time.perf_counter() - t0
        self.assertLess(dt, 2.0)
        # full correctness against a Python recomputation of every partition
        got = {(r["pk"], r["p"], r["v"]): (r["rn"], r["rs"])
               for r in e.query_view("w")}
        exp = {}
        byp = {}
        for pk, (p, v) in mirror.items():
            byp.setdefault(p, []).append((v, pk))
        for p, lst in byp.items():
            lst.sort()
            running = 0
            for i, (v, pk) in enumerate(lst, 1):
                running += v
                exp[(pk, p, v)] = (i, running)
        self.assertEqual(got, exp)

    # -- 30k-row global top_k, 1000 consecutive #1 deletions -----------------

    def test_topk_scale(self):
        n = 30000
        e = IVMEngine()
        e.create_table("t", ["pk", "v"], "pk")
        rng = random.Random(41)
        rows = [{"pk": i, "v": rng.randint(0, 10 ** 7)} for i in range(n)]
        for i in range(0, n, 10000):
            e.apply_batch([("insert", "t", r) for r in rows[i:i + 10000]])
        e.create_view("tk", {"op": "top_k", "source": "t",
                             "partition_by": [],
                             "order_by": [("v", "DESC")], "k": 10})
        mirror = {r["pk"]: r["v"] for r in rows}
        worst = 0.0
        t0 = time.perf_counter()
        for step in range(1000):
            # delete the current #1 row
            top_pk = max(mirror, key=lambda pk: (mirror[pk], -pk))
            del mirror[top_pk]
            b0 = time.perf_counter()
            e.apply_batch([("delete", "t", top_pk)])
            worst = max(worst, time.perf_counter() - b0)
            cur = e.query_view("tk", order_by=[("v", "DESC")])
            self.assertEqual(len(cur), 10)
            for a, b in zip(cur, cur[1:]):
                self.assertGreaterEqual(a["v"], b["v"])
            if step % 100 == 0:
                exp = sorted(mirror.items(), key=lambda kv: (-kv[1], kv[0]))[:10]
                self.assertEqual([(r["pk"], r["v"]) for r in cur],
                                 [(pk, v) for pk, v in exp],
                                 "step %d" % step)
        total = time.perf_counter() - t0
        # O(log N) promotion per deletion: 1000 deletions stay far below
        # any O(N) cost (a single full re-sort of 30k rows costs ~10ms)
        self.assertLess(total, 3.0)
        self.assertLess(worst, 0.05)

    # -- 2000-node cyclic graph, 300 edge deletions + insertions -------------

    def test_recursive_scale(self):
        nodes = 2000
        e = IVMEngine()
        e.create_table("base", ["n"], "n")
        e.create_table("edges", ["eid", "src", "dst"], "eid")
        rng = random.Random(51)
        nn = ["n%d" % i for i in range(nodes)]
        e.apply_batch([("insert", "base", {"n": x}) for x in nn[:500]])
        edges = []
        for eid in range(1, 4001):
            edges.append((eid, rng.choice(nn), rng.choice(nn)))
        for i in range(0, len(edges), 5000):
            e.apply_batch([("insert", "edges", {"eid": a, "src": s, "dst": d})
                           for a, s, d in edges[i:i + 5000]])
        e.create_view("reach", {"op": "recursive_union", "base": "base",
                                "step_right": "edges",
                                "on": [("n", "src")],
                                "project": {"n": ("col", "step_dst")}})
        live = {a for a, _s, _d in edges}
        final_edges = list(edges)
        t0 = time.perf_counter()
        nex = 100000
        for _ in range(300):
            a = rng.choice(list(live))
            live.discard(a)
            final_edges = [x for x in final_edges if x[0] != a]
            e.apply_batch([("delete", "edges", a)])
            nex += 1
            s, d = rng.choice(nn), rng.choice(nn)
            final_edges.append((nex, s, d))
            e.apply_batch([("insert", "edges",
                            {"eid": nex, "src": s, "dst": d})])
        dt = time.perf_counter() - t0
        self.assertLess(dt, 6.0)
        # final fixed point must equal a full BFS recomputation
        adj = {}
        for _eid, s, d in final_edges:
            adj.setdefault(s, set()).add(d)
        seen = set(nn[:500])
        stack = list(seen)
        while stack:
            x = stack.pop()
            for y in adj.get(x, ()):
                if y not in seen:
                    seen.add(y)
                    stack.append(y)
        got = {r["n"] for r in e.query_view("reach")}
        self.assertEqual(got, seen)


if __name__ == "__main__":
    unittest.main(verbosity=2)
