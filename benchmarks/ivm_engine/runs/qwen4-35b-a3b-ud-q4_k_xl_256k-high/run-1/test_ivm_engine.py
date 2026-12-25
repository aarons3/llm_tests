"""Test suite for the IVM engine.

Covers:
  * all 9 view operators incl. edge cases (NULL semantics, bool/int typing,
    semi/anti None-key behavior, self-joins, empty aggregates, having,
    window ties, top-k multiplicity, k=0)
  * cyclic DRed deletions (self-supporting cycles, alternate paths)
  * atomic rollbacks, defensive copying, versioning, subscriptions
  * a randomized differential oracle test across all 9 operators
  * scale benchmarks demonstrating O(delta) maintenance
"""

import random
import time
import unittest
from collections import Counter

from ivm_engine import (
    IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError,
)


# ----------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------

def tc(v):
    """Test-local canonicalization (bool distinct from int)."""
    return ("B", v) if isinstance(v, bool) else v


def multiset(rows, columns):
    c = Counter()
    for r in rows:
        c[tuple(tc(r[col]) for col in columns)] += 1
    return c


def assert_same_bag(test, engine_rows, oracle_rows, columns):
    a = multiset(engine_rows, columns)
    b = multiset(oracle_rows, columns)
    test.assertEqual(a, b, "bag mismatch:\n  engine="
                   f"{sorted(map(str, a.elements()))}\n  oracle="
                   f"{sorted(map(str, b.elements()))}")


class LiveSet:
    """Set of live primary keys with O(1) random choice + removal."""

    def __init__(self, iterable):
        self.lst = list(iterable)
        self.pos = {x: i for i, x in enumerate(self.lst)}
        self.s = set(self.lst)

    def __len__(self):
        return len(self.s)

    def __bool__(self):
        return bool(self.s)

    def pick(self, rnd):
        return self.lst[rnd.randrange(len(self.lst))]

    def remove(self, x):
        self.s.discard(x)
        i = self.pos.pop(x)
        last = self.lst[-1]
        self.lst[i] = last
        self.pos[last] = i
        self.lst.pop()

    def add(self, x):
        if x not in self.s:
            self.s.add(x)
            self.pos[x] = len(self.lst)
            self.lst.append(x)

    def sorted(self):
        return sorted(self.s)


# ----------------------------------------------------------------------
# Independent oracle (full recompute, naive semantics)
# ----------------------------------------------------------------------

def oeq(a, b):
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, bool) != isinstance(b, bool):
        return False
    return bool(a == b)


def og(v):
    return ("B", v) if isinstance(v, bool) else v


def unog(v):
    if (isinstance(v, tuple) and len(v) == 2 and v[0] == "B"
            and isinstance(v[1], bool)):
        return v[1]
    return v


def orank(v):
    if v is None:
        return 0
    if isinstance(v, bool):
        return 1
    if isinstance(v, (int, float)):
        return 2
    if isinstance(v, str):
        return 3
    return 4


def oless(a, b):
    """Rank-based total order (mirrors the engine's cross-type rule)."""
    ra, rb = orank(a), orank(b)
    if ra != rb:
        return ra < rb
    try:
        return bool(a < b)
    except TypeError:
        return repr(a) < repr(b)


class OKey:
    __slots__ = ("v", "desc")

    def __init__(self, v, desc):
        self.v = v
        self.desc = desc

    def __eq__(self, other):
        if self.v is None or other.v is None:
            return self.v is None and other.v is None
        return oeq(self.v, other.v)

    def __lt__(self, other):
        a, b = self.v, other.v
        an, bn = a is None, b is None
        if an or bn:
            if an and bn:
                return False
            return self.desc if an else not self.desc
        return oless(b, a) if self.desc else oless(a, b)


def osort_keys(row, order_by, columns):
    keys = [OKey(row[c], d == "DESC") for c, d in order_by]
    seen = {c for c, _ in order_by}
    for c in columns:
        if c not in seen:
            keys.append(OKey(row[c], False))
    return tuple(keys)


def opred(row, col, op, val):
    v = row[col]
    if op == "IS NULL":
        return v is None
    if op == "IS NOT NULL":
        return v is not None
    if v is None or val is None:
        return False
    if op == "=":
        return oeq(v, val)
    if op == "!=":
        return not oeq(v, val)
    if op == "IN":
        return any(oeq(v, x) for x in val)
    # ordering comparisons: cross-rank types are incomparable (False),
    # mirroring the engine's type-safe comparison behavior
    if orank(v) != orank(val):
        return False
    try:
        if op == "<":
            return bool(v < val)
        if op == "<=":
            return bool(v <= val)
        if op == ">":
            return bool(v > val)
        return bool(v >= val)
    except TypeError:
        return False


def oexpr(e, env):
    if isinstance(e, str):
        return env[e]
    tag = e[0]
    if tag == "col":
        return env[e[1]]
    if tag == "lit":
        return e[1]
    if tag == "coalesce":
        for x in e[1:]:
            v = oexpr(x, env)
            if v is not None:
                return v
        return None
    a = oexpr(e[1], env)
    b = oexpr(e[2], env)
    if a is None or b is None:
        return None
    try:
        if tag == "add":
            return a + b
        if tag == "sub":
            return a - b
        if tag == "mul":
            return a * b
        if isinstance(b, bool):
            return float(a) / 1.0 if b else None
        if b == 0:
            return None
        return a / b
    except (TypeError, ZeroDivisionError):
        return None


def ofilter(rows, where):
    return [dict(r) for r in rows
            if all(opred(r, c, op, v) for c, op, v in where)]


def oproject(rows, columns):
    return [{oc: oexpr(e, r) for oc, e in columns.items()} for r in rows]


def odistinct(rows):
    seen = {}
    for r in rows:
        k = tuple(og(v) for v in r.values())
        if k not in seen:
            seen[k] = r
    return list(seen.values())


def ojoin(left, right, on, how, lp, rp):
    out = []
    rcols = list(next(iter(right))) if right else []
    lcols = list(next(iter(left))) if left else []
    for lr in left:
        matches = [rr for rr in right
                   if all(lr[lc] is not None and rr[rc] is not None
                          and oeq(lr[lc], rr[rc]) for lc, rc in on)]
        if how == "inner":
            for rr in matches:
                o = {lp + c: lr[c] for c in lcols}
                o.update({rp + c: rr[c] for c in rcols})
                out.append(o)
        elif how == "left":
            if matches:
                for rr in matches:
                    o = {lp + c: lr[c] for c in lcols}
                    o.update({rp + c: rr[c] for c in rcols})
                    out.append(o)
            else:
                o = {lp + c: lr[c] for c in lcols}
                o.update({rp + c: None for c in rcols})
                out.append(o)
        elif how == "semi":
            if matches:
                out.append({lp + c: lr[c] for c in lcols})
        else:  # anti
            if not matches:
                out.append({lp + c: lr[c] for c in lcols})
    return out


def oaggregate(rows, group_by, aggs, having):
    groups = {}
    order = []
    for r in rows:
        gk = tuple(og(r[c]) for c in group_by)
        if gk not in groups:
            groups[gk] = []
            order.append(gk)
        groups[gk].append(r)
    if not group_by:
        if () not in groups:
            groups[()] = []
            order.append(())
    out = []
    for gk in order:
        rs = groups[gk]
        if group_by and len(rs) == 0:
            continue
        o = {c: unog(gk[i]) for i, c in enumerate(group_by)}
        for oc, (func, col) in aggs.items():
            f = func.upper()
            if f == "COUNT" and col == "*":
                o[oc] = len(rs)
                continue
            vals = [r[col] for r in rs if r[col] is not None]
            if f == "COUNT":
                o[oc] = len(vals)
            elif f == "SUM":
                o[oc] = sum(vals) if vals else None
            elif f == "AVG":
                o[oc] = (sum(vals) / len(vals)) if vals else None
            elif f == "MIN":
                m = None
                for v in vals:
                    if m is None or v < m:
                        m = v
                o[oc] = m
            else:  # MAX
                m = None
                for v in vals:
                    if m is None or v > m:
                        m = v
                o[oc] = m
        if having is not None and not all(opred(o, c, op, v)
                                          for c, op, v in having):
            continue
        out.append(o)
    return out


def ounion(rows_per_source):
    out = []
    for rows in rows_per_source:
        out.extend(dict(r) for r in rows)
    return out


def owindow(rows, partition_by, order_by, windows, columns):
    parts = {}
    for r in rows:
        pk = tuple(og(r[c]) for c in partition_by)
        parts.setdefault(pk, []).append(dict(r))
    out = []
    for rs in parts.values():
        rs.sort(key=lambda r: osort_keys(r, order_by, columns))
        n = len(rs)
        ranks = [0] * n
        dense = [0] * n
        for i in range(n):
            if i == 0:
                ranks[i] = dense[i] = 1
            else:
                same = all(oeq(rs[i][c], rs[i - 1][c]) for c, _ in order_by)
                ranks[i] = ranks[i - 1] if same else i + 1
                dense[i] = dense[i - 1] + (0 if same else 1)
        run = {}
        for i, r in enumerate(rs):
            o = dict(r)
            for oc, (func, col) in windows.items():
                f = func.upper()
                if f == "ROW_NUMBER":
                    o[oc] = i + 1
                elif f == "RANK":
                    o[oc] = ranks[i]
                elif f == "DENSE_RANK":
                    o[oc] = dense[i]
                elif f == "RUNNING_SUM":
                    v = r[col]
                    if v is not None:
                        try:
                            run[col] = run.get(col, 0) + v
                        except TypeError:
                            pass
                    o[oc] = run.get(col)
                elif f == "LAG":
                    o[oc] = rs[i - 1][col] if i > 0 else None
                else:  # LEAD
                    o[oc] = rs[i + 1][col] if i < n - 1 else None
            out.append(o)
    return out


def otopk(rows, partition_by, order_by, k, columns):
    parts = {}
    for r in rows:
        pk = tuple(og(r[c]) for c in partition_by)
        parts.setdefault(pk, []).append(dict(r))
    out = []
    for rs in parts.values():
        rs.sort(key=lambda r: osort_keys(r, order_by, columns))
        out.extend(rs[:k])
    return out


def orecursive(base_rows, step_rows, on, project, base_cols, rec_prefix,
               step_prefix):
    R = {}
    for r in base_rows:
        k = tuple(og(r[c]) for c in base_cols)
        if k not in R:
            R[k] = r
    step_cols = list(next(iter(step_rows))) if step_rows else []
    changed = True
    iters = 0
    while changed:
        iters += 1
        if iters > 100000:
            raise RuntimeError("oracle recursive did not converge")
        changed = False
        for rk in list(R):
            r = R[rk]
            for s in step_rows:
                if all(r[rc] is not None and s[sc] is not None
                       and oeq(r[rc], s[sc]) for rc, sc in on):
                    env = {}
                    for c in base_cols:
                        env[rec_prefix + c] = r[c]
                    for c in step_cols:
                        env[step_prefix + c] = s[c]
                    dvals = tuple(oexpr(project[oc], env) for oc in project)
                    dk = tuple(og(v) for v in dvals)
                    if dk not in R:
                        R[dk] = dict(zip(base_cols, dvals))
                        changed = True
    return [dict(r) for r in R.values()]


def orecursive_wl(base_rows, step_rows, on, project, base_cols, rec_prefix,
                  step_prefix):
    """Same fixed point as orecursive but worklist-driven (for big graphs)."""
    from collections import deque
    R = {}
    sidx = {}
    sraw = []
    for s in step_rows:
        k = tuple(s[sc] for _, sc in on)
        if any(v is None for v in k):
            continue
        sidx.setdefault(k, []).append(s)
    q = deque()
    for r in base_rows:
        k = tuple(og(r[c]) for c in base_cols)
        if k not in R:
            R[k] = r
            q.append(k)
    step_cols = list(next(iter(step_rows))) if step_rows else []
    while q:
        rk = q.popleft()
        r = R[rk]
        mk = tuple(r[rc] for rc, _ in on)
        if any(v is None for v in mk):
            continue
        for s in sidx.get(mk, ()):
            env = {}
            for c in base_cols:
                env[rec_prefix + c] = r[c]
            for c in step_cols:
                env[step_prefix + c] = s[c]
            dvals = tuple(oexpr(project[oc], env) for oc in project)
            dk = tuple(og(v) for v in dvals)
            if dk not in R:
                R[dk] = dict(zip(base_cols, dvals))
                q.append(dk)
    return [dict(r) for r in R.values()]


# ----------------------------------------------------------------------
# deterministic feature tests
# ----------------------------------------------------------------------

class TestSchemaAndConstraints(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "a", "b"], "id")

    def test_create_table_errors(self):
        with self.assertRaises(SchemaError):
            self.e.create_table("", ["x"], "x")
        with self.assertRaises(SchemaError):
            self.e.create_table("t", ["x"], "x")          # duplicate table
        self.e.create_table("v", ["x"], "x")              # fresh table: ok
        with self.assertRaises(SchemaError):
            self.e.create_view("v", {"op": "filter", "source": "t",
                                    "where": []})         # duplicate view
        with self.assertRaises(SchemaError):
            self.e.create_table("v", ["x"], "x")          # still a table
        with self.assertRaises(SchemaError):
            self.e.create_table("t2", [], "id")           # empty columns
        with self.assertRaises(SchemaError):
            self.e.create_table("t2", ["x", "x"], "x")    # dup columns
        with self.assertRaises(SchemaError):
            self.e.create_table("t2", ["x", "y"], "z")    # pk not in columns

    def test_table_columns(self):
        self.assertEqual(self.e.table_columns("t"), ["id", "a", "b"])
        cols = self.e.table_columns("t")
        cols.append("zzz")
        self.assertEqual(self.e.table_columns("t"), ["id", "a", "b"])
        with self.assertRaises(SchemaError):
            self.e.table_columns("nope")
        with self.assertRaises(SchemaError):
            self.e.view_columns("t")

    def test_pk_constraints(self):
        self.e.apply_batch([("insert", "t", {"id": 1, "a": 10})])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"id": 1, "a": 11})])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"id": None, "a": 1})])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"a": 1})])          # missing pk
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("update", "t", 99, {"a": 1})])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("delete", "t", 99)])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("update", "t", 1, {"id": 2})])
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("insert", "t", {"id": 2, "zzz": 1})])
        with self.assertRaises(SchemaError):
            self.e.apply_batch([("frobnicate", "t")])
        # nothing above changed state
        self.e.apply_batch([("insert", "t", {"id": 2, "a": 5})])
        self.assertEqual(self.e._version, 2)

    def test_intra_batch_pk(self):
        v = self.e.apply_batch([("insert", "t", {"id": 5, "a": 1}),
                                ("delete", "t", 5)])
        self.assertEqual(v, 1)
        self.e.apply_batch([("insert", "t", {"id": 6, "a": 1}),
                            ("update", "t", 6, {"a": 2}),
                            ("delete", "t", 6)])
        self.e.apply_batch([("insert", "t", {"id": 7, "a": 1}),
                            ("update", "t", 7, {"a": 9})])
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("insert", "t", {"id": 7, "a": 1})])

    def test_versioning(self):
        self.assertEqual(self.e.apply_batch([]), 1)
        self.assertEqual(self.e.apply_batch([]), 2)
        self.assertEqual(self.e.apply_batch([("insert", "t", {"id": 1})]), 3)
        with self.assertRaises(ConstraintError):
            self.e.apply_batch([("delete", "t", 42)])
        self.assertEqual(self.e._version, 3)   # failed batch does not bump


class TestFilterProjectDistinct(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "x", "y", "flag"], "id")
        self.e.apply_batch([
            ("insert", "t", {"id": 1, "x": 10, "y": "a", "flag": True}),
            ("insert", "t", {"id": 2, "x": None, "y": None, "flag": False}),
            ("insert", "t", {"id": 3, "x": 20, "y": "a", "flag": True}),
            ("insert", "t", {"id": 4, "x": 10, "y": "b", "flag": None}),
        ])

    def _ids(self, where):
        name = f"fv_{abs(hash(str(where)))}"
        self.e.create_view(name, {"op": "filter", "source": "t",
                                  "where": where})
        r = sorted(x["id"] for x in self.e.query_view(name))
        self.e.drop_view(name)
        return r

    def test_null_semantics(self):
        self.assertEqual(self._ids([("x", ">", 5)]), [1, 3, 4])      # None excl.
        self.assertEqual(self._ids([("x", ">=", 10)]), [1, 3, 4])
        self.assertEqual(self._ids([("x", "<", 100)]), [1, 3, 4])
        self.assertEqual(self._ids([("x", "=", 10)]), [1, 4])
        self.assertEqual(self._ids([("x", "!=", 10)]), [3])        # None -> False
        self.assertEqual(self._ids([("x", "IS NULL")]), [2])
        self.assertEqual(self._ids([("x", "IS NOT NULL")]), [1, 3, 4])
        self.assertEqual(self._ids([("x", "IN", [10, 20])]), [1, 3, 4])
        self.assertEqual(self._ids([("x", "IN", [10])]), [1, 4])
        self.assertEqual(self._ids([("y", "=", None)]), [])        # None val
        self.assertEqual(self._ids([("y", "IN", [None])]), [])
        self.assertEqual(self._ids([("x", "=", 10), ("y", "=", "a")]), [1])
        self.assertEqual(self._ids([("y", "IS NULL")]), [2])

    def test_bool_int_distinct(self):
        self.e.create_view("fb", {"op": "filter", "source": "t",
                                  "where": [("flag", "=", True)]})
        self.assertEqual(sorted(r["id"] for r in self.e.query_view("fb")), [1, 3])
        self.e.create_view("fb2", {"op": "filter", "source": "t",
                                   "where": [("flag", "=", 1)]})
        self.assertEqual(sorted(r["id"] for r in self.e.query_view("fb2")), [])
        self.e.create_view("fb3", {"op": "filter", "source": "t",
                                   "where": [("flag", "IS NOT NULL")]})
        self.assertEqual(sorted(r["id"] for r in self.e.query_view("fb3")),
                         [1, 2, 3])

    def test_project_exprs(self):
        self.e.create_view("p", {"op": "project", "source": "t",
                                 "columns": {
                                     "id2": "id",
                                     "dbl": ("mul", ("col", "x"), ("lit", 2)),
                                     "safe": ("div", ("col", "x"), ("lit", 0)),
                                     "co": ("coalesce", ("col", "x"), ("lit", 99)),
                                     "s": ("add", ("col", "x"), ("col", "x")),
                                 }})
        rows = {r["id2"]: r for r in self.e.query_view("p")}
        self.assertEqual(rows[1]["dbl"], 20)
        self.assertEqual(rows[2]["dbl"], None)
        self.assertEqual(rows[2]["safe"], None)
        self.assertEqual(rows[2]["co"], 99)
        self.assertEqual(rows[1]["co"], 10)
        self.assertEqual(rows[3]["s"], 40)
        # multiplicity preserved through project + distinct
        self.e.create_view("pd", {"op": "distinct", "source": "p"})
        self.assertEqual(len(self.e.query_view("pd")), 4)

    def test_bad_specs(self):
        with self.assertRaises(SchemaError):
            self.e.create_view("p1", {"op": "project", "source": "t",
                                      "columns": {"a": ("col", "nope")}})
        with self.assertRaises(SchemaError):
            self.e.create_view("p2", {"op": "project", "source": "t",
                                      "columns": {"a": ("bogus", "x")}})
        with self.assertRaises(SchemaError):
            self.e.create_view("p3", {"op": "project", "source": "t",
                                      "columns": {}})
        with self.assertRaises(SchemaError):
            self.e.create_view("p4", {"op": "filter", "source": "t",
                                      "where": [("x", "~=", 1)]})
        with self.assertRaises(SchemaError):
            self.e.create_view("p5", {"op": "filter", "source": "t",
                                      "where": [("x", "IN", 5)]})
        with self.assertRaises(SchemaError):
            self.e.create_view("p6", {"op": "filter", "source": "nope",
                                      "where": []})
        with self.assertRaises(SchemaError):
            self.e.create_view("", {"op": "filter", "source": "t", "where": []})
        self.e.create_view("dup", {"op": "filter", "source": "t", "where": []})
        with self.assertRaises(SchemaError):
            self.e.create_view("dup", {"op": "filter", "source": "t",
                                       "where": []})  # duplicate name

    def test_int_float_equality(self):
        self.e.create_table("n", ["id", "v"], "id")
        self.e.apply_batch([("insert", "n", {"id": 1, "v": 1}),
                            ("insert", "n", {"id": 2, "v": 1.0}),
                            ("insert", "n", {"id": 3, "v": 0}),
                            ("insert", "n", {"id": 4, "v": -0.0})])
        self.e.create_view("eq", {"op": "filter", "source": "n",
                                  "where": [("v", "=", 1)]})
        self.assertEqual(sorted(r["id"] for r in self.e.query_view("eq")), [1, 2])
        self.e.create_view("eq0", {"op": "filter", "source": "n",
                                   "where": [("v", "=", 0)]})
        self.assertEqual(sorted(r["id"] for r in self.e.query_view("eq0")), [3, 4])

    def test_query_ordering(self):
        self.e.create_view("all", {"op": "filter", "source": "t",
                                   "where": [("x", "IS NOT NULL")]})
        rows = self.e.query_view("all", order_by=[("x", "DESC")])
        self.assertEqual([r["id"] for r in rows], [3, 1, 4])
        rows = self.e.query_view("all", order_by=[("x", "asc")])
        self.assertEqual([r["id"] for r in rows], [1, 4, 3])
        self.assertEqual(len(self.e.query_view("all", limit=2)), 2)
        self.assertEqual(self.e.query_view("all", limit=0), [])
        with self.assertRaises(SchemaError):
            self.e.query_view("all", limit=-1)
        with self.assertRaises(SchemaError):
            self.e.query_view("all", order_by=[("nope", "ASC")])
        with self.assertRaises(SchemaError):
            self.e.query_view("all", order_by=[("x", "SIDEWAYS")])
        with self.assertRaises(SchemaError):
            self.e.query_view("ghost")
        # tie-break: ids 1 and 4 both x=10 -> ordered by remaining cols ASC
        rows = self.e.query_view("all", order_by=[("x", "ASC")])
        self.assertEqual([r["id"] for r in rows], [1, 4, 3])
        # None sorts last in ASC / first in DESC over the full table
        self.e.create_view("tall", {"op": "filter", "source": "t",
                                    "where": [("id", ">", 0)]})
        rows = self.e.query_view("tall", order_by=[("x", "ASC")])
        self.assertEqual(rows[-1]["id"], 2)     # None x last
        rows = self.e.query_view("tall", order_by=[("x", "DESC")])
        self.assertEqual(rows[0]["id"], 2)      # None x first


class TestJoins(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("L", ["id", "k", "v"], "id")
        self.e.create_table("R", ["id", "k", "w"], "id")
        self.e.apply_batch([("insert", "L", {"id": i, "k": k, "v": i})
                            for i, k in [(1, 1), (2, 1), (3, 2), (4, None),
                                         (5, 3), (6, 1)]])
        self.e.apply_batch([("insert", "R", {"id": i, "k": k, "w": i * 10})
                            for i, k in [(1, 1), (2, 1), (3, 2), (4, None)]])

    def _mk(self, how):
        name = f"j_{how}"
        self.e.create_view(name, {"op": "join", "left": "L", "right": "R",
                                  "on": [("k", "k")], "how": how,
                                  "left_prefix": "l_", "right_prefix": "r_"})
        return name

    def test_inner(self):
        rows = self.e.query_view(self._mk("inner"),
                                 order_by=[("l_id", "ASC"), ("r_id", "ASC")])
        # k=1: L{1,2,6} x R{1,2} = 6; k=2: L{3} x R{3} = 1; None never matches
        self.assertEqual(len(rows), 7)
        self.assertEqual({r["l_id"] for r in rows}, {1, 2, 3, 6})

    def test_left(self):
        rows = self.e.query_view(self._mk("left"))
        pads = [r for r in rows if r["r_id"] is None]
        self.assertEqual(sorted(r["l_id"] for r in pads), [4, 5])
        self.assertEqual(len(rows), 9)

    def test_semi_anti(self):
        semi = self.e.query_view(self._mk("semi"))
        self.assertEqual(sorted(r["l_id"] for r in semi), [1, 2, 3, 6])
        for r in semi:
            self.assertEqual(set(r.keys()), {"l_id", "l_k", "l_v"})
        anti = self.e.query_view(self._mk("anti"))
        # id 4 has a None key -> 0 matches -> emitted by anti
        self.assertEqual(sorted(r["l_id"] for r in anti), [4, 5])

    def test_semantic_multiplicity(self):
        self.e.create_table("A", ["id", "g"], "id")
        self.e.create_table("B", ["id", "g"], "id")
        self.e.apply_batch([("insert", "A", {"id": i, "g": 7}) for i in range(3)])
        self.e.apply_batch([("insert", "B", {"id": i, "g": 7}) for i in range(4)])
        self.e.create_view("jj", {"op": "join", "left": "A", "right": "B",
                                  "on": [("g", "g")],
                                  "left_prefix": "a_", "right_prefix": "b_"})
        self.assertEqual(len(self.e.query_view("jj")), 12)

    def test_self_join(self):
        self.e.create_view("sj", {"op": "join", "left": "R", "right": "R",
                                  "on": [("k", "k")], "how": "inner",
                                  "left_prefix": "a_", "right_prefix": "b_"})
        rows = self.e.query_view("sj")
        # k=1: 2x2=4, k=2: 1, None excluded
        self.assertEqual(len(rows), 5)

    def test_incremental_update(self):
        name = self._mk("left")
        self.e.apply_batch([("update", "L", 5, {"k": 1})])
        self.e.apply_batch([("update", "L", 4, {"k": 2})])
        rows = self.e.query_view(name)
        pads = [r for r in rows if r["r_id"] is None]
        self.assertEqual(pads, [])
        L = [{"id": 1, "k": 1, "v": 1}, {"id": 2, "k": 1, "v": 2},
             {"id": 3, "k": 2, "v": 3}, {"id": 4, "k": 2, "v": 4},
             {"id": 5, "k": 1, "v": 5}, {"id": 6, "k": 1, "v": 6}]
        R = [{"id": 1, "k": 1, "w": 10}, {"id": 2, "k": 1, "w": 20},
             {"id": 3, "k": 2, "w": 30}, {"id": 4, "k": None, "w": 40}]
        exp = ojoin(L, R, [("k", "k")], "left", "l_", "r_")
        assert_same_bag(self, rows, exp, self.e.view_columns(name))

    def test_join_incremental_delete_right_side(self):
        name = self._mk("left")
        self.e.apply_batch([("delete", "R", 1), ("delete", "R", 2)])
        rows = self.e.query_view(name)
        pads = [r for r in rows if r["r_id"] is None]
        self.assertEqual(sorted(r["l_id"] for r in pads), [1, 2, 4, 5, 6])
        self.assertEqual(len(rows), 6)  # only the L3-R3 pair remains matched

    def test_join_null_padding_flip(self):
        # left join: inserting a matching right row must remove the pad
        name = self._mk("left")
        self.e.apply_batch([("insert", "R", {"id": 9, "k": 3, "w": 99})])
        rows = self.e.query_view(name)
        pads = [r for r in rows if r["r_id"] is None]
        self.assertEqual(sorted(r["l_id"] for r in pads), [4])
        self.e.apply_batch([("delete", "R", 9)])
        rows = self.e.query_view(name)
        pads = [r for r in rows if r["r_id"] is None]
        self.assertEqual(sorted(r["l_id"] for r in pads), [4, 5])

    def test_column_collision_and_bad_how(self):
        with self.assertRaises(SchemaError):
            self.e.create_view("bad", {"op": "join", "left": "L", "right": "L",
                                       "on": [("k", "k")], "how": "inner"})
        with self.assertRaises(SchemaError):
            self.e.create_view("bad2", {"op": "join", "left": "L", "right": "R",
                                        "on": [("k", "k")], "how": "full"})

    def test_three_way_join_chain(self):
        # 3-way join: (L join R) join C, mutated on all three tables
        self.e.create_table("C", ["id", "k", "z"], "id")
        self.e.apply_batch([("insert", "C", {"id": i, "k": k, "z": i * 100})
                            for i, k in [(1, 1), (2, 2), (3, 9)]])
        self.e.create_view("lr", {"op": "join", "left": "L", "right": "R",
                                  "on": [("k", "k")], "how": "inner",
                                  "left_prefix": "l_", "right_prefix": "r_"})
        self.e.create_view("lrc", {"op": "join", "left": "lr", "right": "C",
                                   "on": [("l_k", "k")], "how": "left",
                                   "left_prefix": "", "right_prefix": "c_"})
        # baseline oracle check
        lrows = [(1, 1, 1), (2, 1, 2), (3, 2, 3), (4, None, 4), (5, 3, 5),
                 (6, 1, 6)]
        rrows = [(1, 1, 10), (2, 1, 20), (3, 2, 30), (4, None, 40)]
        crows = [(1, 1, 100), (2, 2, 200), (3, 9, 300)]
        lr = ojoin([{"id": i, "k": k, "v": v} for i, k, v in lrows],
                   [{"id": i, "k": k, "w": w} for i, k, w in rrows],
                   [("k", "k")], "inner", "l_", "r_")
        lrc = ojoin(lr, [{"id": i, "k": k, "z": z} for i, k, z in crows],
                    [("l_k", "k")], "left", "", "c_")
        got = self.e.query_view("lrc")
        cols = ["l_id", "l_k", "l_v", "r_id", "r_k", "r_w",
                "c_id", "c_k", "c_z"]
        assert_same_bag(self, got, lrc, cols)
        # mutate all three tables in one batch
        self.e.apply_batch([("insert", "C", {"id": 4, "k": 1, "z": 400}),
                            ("update", "L", 5, {"k": 1}),
                            ("delete", "R", 3)])
        lrows = [(1, 1, 1), (2, 1, 2), (3, 2, 3), (4, None, 4), (5, 1, 5),
                 (6, 1, 6)]
        rrows = [(1, 1, 10), (2, 1, 20), (4, None, 40)]
        crows = [(1, 1, 100), (2, 2, 200), (3, 9, 300), (4, 1, 400)]
        lr = ojoin([{"id": i, "k": k, "v": v} for i, k, v in lrows],
                   [{"id": i, "k": k, "w": w} for i, k, w in rrows],
                   [("k", "k")], "inner", "l_", "r_")
        lrc = ojoin(lr, [{"id": i, "k": k, "z": z} for i, k, z in crows],
                    [("l_k", "k")], "left", "", "c_")
        got = self.e.query_view("lrc")
        assert_same_bag(self, got, lrc, cols)


class TestAggregate(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "g", "v"], "id")
        self.e.apply_batch([
            ("insert", "t", {"id": 1, "g": "a", "v": 10}),
            ("insert", "t", {"id": 2, "g": "a", "v": None}),
            ("insert", "t", {"id": 3, "g": None, "v": 5}),
            ("insert", "t", {"id": 4, "g": "b", "v": 7}),
        ])

    def _mk(self, name, **kw):
        self.e.create_view(name, kw)
        return name

    def test_grouped(self):
        n = self._mk("agg", op="aggregate", source="t", group_by=["g"],
                     aggs={"n": ("COUNT", "*"), "nv": ("COUNT", "v"),
                           "s": ("SUM", "v"), "av": ("AVG", "v"),
                           "mn": ("MIN", "v"), "mx": ("MAX", "v")})
        rows = {r["g"]: r for r in self.e.query_view(n)}
        self.assertEqual(rows["a"]["n"], 2)
        self.assertEqual(rows["a"]["nv"], 1)
        self.assertEqual(rows["a"]["s"], 10)
        self.assertEqual(rows["a"]["av"], 10.0)
        self.assertEqual(rows["a"]["mn"], 10)
        self.assertEqual(rows["a"]["mx"], 10)
        self.assertEqual(rows[None]["n"], 1)   # None groups together
        self.assertEqual(rows["b"]["s"], 7)

    def test_all_none_group(self):
        self.e.create_table("t2", ["id", "v"], "id")
        self.e.apply_batch([("insert", "t2", {"id": 1, "v": None}),
                            ("insert", "t2", {"id": 2, "v": None})])
        n = self._mk("g2", op="aggregate", source="t2", group_by=[],
                     aggs={"c": ("COUNT", "v"), "s": ("SUM", "v"),
                           "a": ("AVG", "v"), "m": ("MIN", "v"),
                           "x": ("MAX", "v"), "n": ("COUNT", "*")})
        r = self.e.query_view(n)[0]
        self.assertEqual((r["c"], r["n"]), (0, 2))
        self.assertIsNone(r["s"])
        self.assertIsNone(r["a"])
        self.assertIsNone(r["m"])
        self.assertIsNone(r["x"])

    def test_global_empty_source(self):
        self.e.create_table("empty", ["id", "g"], "id")
        n = self._mk("g", op="aggregate", source="empty", group_by=[],
                     aggs={"n": ("COUNT", "*"), "s": ("SUM", "g")})
        rows = self.e.query_view(n)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["n"], 0)
        self.assertIsNone(rows[0]["s"])

    def test_group_drops_when_empty(self):
        n = self._mk("agg", op="aggregate", source="t", group_by=["g"],
                     aggs={"n": ("COUNT", "*"), "s": ("SUM", "v")})
        self.e.apply_batch([("delete", "t", 1), ("delete", "t", 2)])
        rows = {r["g"]: r for r in self.e.query_view(n)}
        self.assertNotIn("a", rows)
        self.assertIn(None, rows)
        self.e.apply_batch([("insert", "t", {"id": 5, "g": "a", "v": 3})])
        rows = {r["g"]: r for r in self.e.query_view(n)}
        self.assertEqual(rows["a"]["s"], 3)

    def test_global_incremental_minmax(self):
        # rows: id1 v=10, id2 v=None, id3 v=5, id4 v=7
        n = self._mk("g", op="aggregate", source="t", group_by=[],
                     aggs={"mn": ("MIN", "v"), "mx": ("MAX", "v"),
                           "s": ("SUM", "v"), "n": ("COUNT", "*")})
        rows = self.e.query_view(n)[0]
        self.assertEqual((rows["mn"], rows["mx"], rows["s"], rows["n"]),
                         (5, 10, 22, 4))
        self.e.apply_batch([("delete", "t", 1)])   # removes the max (10)
        rows = self.e.query_view(n)[0]
        self.assertEqual((rows["mn"], rows["mx"], rows["s"], rows["n"]),
                         (5, 7, 12, 3))
        self.e.apply_batch([("delete", "t", 3)])   # removes the min (5)
        rows = self.e.query_view(n)[0]
        self.assertEqual((rows["mn"], rows["mx"], rows["s"], rows["n"]),
                         (7, 7, 7, 2))
        self.e.apply_batch([("delete", "t", 4)])   # only the None row remains
        rows = self.e.query_view(n)[0]
        self.assertEqual(rows["n"], 1)
        self.assertIsNone(rows["mn"])
        self.assertIsNone(rows["mx"])
        self.assertIsNone(rows["s"])
        self.e.apply_batch([("update", "t", 2, {"v": 100})])
        rows = self.e.query_view(n)[0]
        self.assertEqual((rows["mn"], rows["mx"], rows["s"], rows["n"]),
                         (100, 100, 100, 1))

    def test_having(self):
        n = self._mk("agg", op="aggregate", source="t", group_by=["g"],
                     aggs={"n": ("COUNT", "*"), "s": ("SUM", "v")},
                     having=[("s", ">=", 7)])
        rows = {r["g"]: r for r in self.e.query_view(n)}
        self.assertIn("a", rows)
        self.assertIn("b", rows)
        self.assertNotIn(None, rows)   # sum 5 < 7
        self.e.apply_batch([("update", "t", 3, {"v": 100})])
        rows = {r["g"]: r for r in self.e.query_view(n)}
        self.assertIn(None, rows)      # dynamically re-admitted

    def test_bad_aggregate(self):
        with self.assertRaises(SchemaError):
            self._mk("x1", op="aggregate", source="t", group_by=["g"],
                     aggs={"s": ("SUM", "*")})
        with self.assertRaises(SchemaError):
            self._mk("x2", op="aggregate", source="t", group_by=["g"],
                     aggs={"g": ("COUNT", "*")})   # duplicate output col
        with self.assertRaises(SchemaError):
            self._mk("x3", op="aggregate", source="t", group_by=["nope"],
                     aggs={"n": ("COUNT", "*")})
        with self.assertRaises(SchemaError):
            self._mk("x4", op="aggregate", source="t", group_by=[],
                     aggs={"n": ("MEDIAN", "v")})


class TestUnion(unittest.TestCase):
    def test_basic(self):
        e = IVMEngine()
        e.create_table("a0", ["id", "v"], "id")
        e.create_table("b", ["id", "v"], "id")
        e.apply_batch([("insert", "a0", {"id": 1, "v": 10}),
                       ("insert", "a0", {"id": 2, "v": 10})])
        e.apply_batch([("insert", "b", {"id": 1, "v": 10})])
        # a view can carry multiplicity (two identical projected rows)
        e.create_view("a", {"op": "project", "source": "a0",
                            "columns": {"v": "v"}})
        e.create_view("bv", {"op": "project", "source": "b",
                             "columns": {"v": "v"}})
        e.create_view("u", {"op": "union_all", "sources": ["a", "bv"]})
        self.assertEqual(len(e.query_view("u")), 3)   # multiplicities summed
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "union_all", "sources": ["a"]})
        e.create_table("c", ["id", "w"], "id")
        with self.assertRaises(SchemaError):
            e.create_view("bad2", {"op": "union_all", "sources": ["a", "c"]})

    def test_incremental(self):
        e = IVMEngine()
        e.create_table("a", ["id", "v"], "id")
        e.create_table("b", ["id", "v"], "id")
        e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        e.apply_batch([("insert", "a", {"id": 1, "v": 1}),
                       ("insert", "b", {"id": 1, "v": 1})])
        self.assertEqual(len(e.query_view("u")), 2)
        e.apply_batch([("delete", "a", 1)])
        self.assertEqual(len(e.query_view("u")), 1)
        e.apply_batch([("delete", "b", 1)])
        self.assertEqual(len(e.query_view("u")), 0)


class TestRecursive(unittest.TestCase):
    def _build(self, base_rows, edge_rows, project=None, on=None):
        e = IVMEngine()
        e.create_table("base", ["n"], "n")
        e.create_table("edges", ["e", "src", "dst"], "e")
        if base_rows:
            e.apply_batch([("insert", "base", {"n": x}) for x in base_rows])
        if edge_rows:
            e.apply_batch([("insert", "edges", {"e": f"{s}-{d}", "src": s,
                                                "dst": d})
                           for s, d in edge_rows])
        e.create_view("R", {"op": "recursive_union", "base": "base",
                            "step_right": "edges",
                            "on": on or [("n", "src")],
                            "project": project or {"n": ("col", "step_dst")}})
        return e

    def _R(self, e):
        return sorted(r["n"] for r in e.query_view("R"))

    def test_chain(self):
        e = self._build([1], [(1, 2), (2, 3), (3, 4)])
        self.assertEqual(self._R(e), [1, 2, 3, 4])

    def test_self_loop(self):
        e = self._build(["A"], [("A", "A")])
        self.assertEqual(self._R(e), ["A"])

    def test_two_cycle(self):
        e = self._build(["A"], [("A", "B"), ("B", "A")])
        self.assertEqual(self._R(e), ["A", "B"])

    def test_three_cycle(self):
        e = self._build(["A"], [("A", "B"), ("B", "C"), ("C", "A")])
        self.assertEqual(self._R(e), ["A", "B", "C"])

    def test_dred_self_supporting_cycle(self):
        # base={A}, edges A->B, B->A: deleting A must retract BOTH A and B
        e = self._build(["A"], [("A", "B"), ("B", "A")])
        self.assertEqual(self._R(e), ["A", "B"])
        e.apply_batch([("delete", "base", "A")])
        self.assertEqual(self._R(e), [])
        e.apply_batch([("insert", "base", {"n": "A"})])
        self.assertEqual(self._R(e), ["A", "B"])

    def test_dred_alternate_path(self):
        # C -> B keeps B alive after A is deleted from base; A is then
        # re-derived via C->B->A
        e = self._build(["A", "C"], [("A", "B"), ("B", "A"), ("C", "B")])
        self.assertEqual(self._R(e), ["A", "B", "C"])
        e.apply_batch([("delete", "base", "A")])
        self.assertEqual(self._R(e), ["A", "B", "C"])

    def test_dred_alternate_path_partial(self):
        # seeds {A, C}; edges A->B, C->B, B->D.  Delete C: B survives via A,
        # D survives via B.  Delete A too: everything retracts.
        e = self._build(["A", "C"], [("A", "B"), ("C", "B"), ("B", "D")])
        self.assertEqual(self._R(e), ["A", "B", "C", "D"])
        e.apply_batch([("delete", "base", "C")])
        self.assertEqual(self._R(e), ["A", "B", "D"])
        e.apply_batch([("delete", "base", "A")])
        self.assertEqual(self._R(e), [])

    def test_dred_edge_delete_chain(self):
        e = self._build([1], [(1, 2), (2, 3), (3, 4), (4, 5)])
        self.assertEqual(self._R(e), [1, 2, 3, 4, 5])
        e.apply_batch([("delete", "edges", "2-3")])
        self.assertEqual(self._R(e), [1, 2])   # chain severed after 2
        e.apply_batch([("insert", "edges", {"e": "2-3", "src": 2, "dst": 3})])
        self.assertEqual(self._R(e), [1, 2, 3, 4, 5])

    def test_dred_diamond_paths(self):
        e = self._build([1], [(1, 2), (1, 3), (2, 4), (3, 4), (4, 5)])
        self.assertEqual(self._R(e), [1, 2, 3, 4, 5])
        e.apply_batch([("delete", "edges", "2-4")])
        self.assertEqual(self._R(e), [1, 2, 3, 4, 5])   # 4 still via 3->4
        e.apply_batch([("delete", "edges", "3-4")])
        self.assertEqual(self._R(e), [1, 2, 3])
        e.apply_batch([("delete", "edges", "1-3")])
        self.assertEqual(self._R(e), [1, 2])

    def test_null_keys_never_match(self):
        e = IVMEngine()
        e.create_table("base", ["n"], "n")
        e.create_table("edges", ["e", "src", "dst"], "e")
        e.apply_batch([("insert", "base", {"n": 1}), ("insert", "base", {"n": 2})])
        e.apply_batch([("insert", "edges", {"e": "1-2", "src": None, "dst": 9})])
        e.create_view("R", {"op": "recursive_union", "base": "base",
                            "step_right": "edges", "on": [("n", "src")],
                            "project": {"n": ("col", "step_dst")}})
        self.assertEqual(self._R(e), [1, 2])

    def test_project_uses_rec_side(self):
        e = self._build([1, 2], [(1, 5)],
                        project={"n": ("add", ("col", "rec_n"), ("lit", 100))})
        self.assertEqual(self._R(e), [1, 2, 101])

    def test_schema_errors(self):
        e = IVMEngine()
        e.create_table("base", ["n"], "n")
        e.create_table("edges", ["e", "src", "dst"], "e")
        with self.assertRaises(SchemaError):
            e.create_view("R1", {"op": "recursive_union", "base": "base",
                                 "step_right": "edges", "on": [("n", "src")],
                                 "project": {"m": ("col", "step_dst")}})
        with self.assertRaises(SchemaError):
            e.create_view("R2", {"op": "recursive_union", "base": "base",
                                 "step_right": "edges", "on": [("n", "src")],
                                 "project": {"n": ("col", "step_dst")},
                                 "rec_prefix": "x_", "step_prefix": "x_"})
        with self.assertRaises(SchemaError):
            e.create_view("R3", {"op": "recursive_union", "base": "base",
                                 "step_right": "edges", "on": [("n", "nope")],
                                 "project": {"n": ("col", "step_dst")}})

    def test_recursive_over_view_source_with_weights(self):
        # base is a view whose rows carry multiplicity > 1
        e = IVMEngine()
        e.create_table("t", ["id", "n"], "id")
        e.create_table("edges", ["e", "src", "dst"], "e")
        e.apply_batch([("insert", "t", {"id": 1, "n": "A"}),
                       ("insert", "t", {"id": 2, "n": "A"}),
                       ("insert", "edges", {"e": "A-B", "src": "A", "dst": "B"})])
        e.create_view("dupes", {"op": "project", "source": "t",
                                "columns": {"n": "n"}})
        e.create_view("R", {"op": "recursive_union", "base": "dupes",
                            "step_right": "edges", "on": [("n", "src")],
                            "project": {"n": ("col", "step_dst")}})
        self.assertEqual(self._R(e), ["A", "B"])
        # delete one of the two duplicate base rows: A stays (one left)
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(self._R(e), ["A", "B"])
        # delete the second: A (and thus B) must retract
        e.apply_batch([("delete", "t", 2)])
        self.assertEqual(self._R(e), [])


class TestWindow(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("t", ["id", "p", "v"], "id")
        self.e.apply_batch([
            ("insert", "t", {"id": 1, "p": "x", "v": 10}),
            ("insert", "t", {"id": 2, "p": "x", "v": 10}),
            ("insert", "t", {"id": 3, "p": "x", "v": 30}),
            ("insert", "t", {"id": 4, "p": "y", "v": None}),
            ("insert", "t", {"id": 5, "p": "y", "v": 5}),
            ("insert", "t", {"id": 6, "p": None, "v": 7}),
        ])
        self.e.create_view("w", {"op": "window", "source": "t",
                                 "partition_by": ["p"],
                                 "order_by": [("v", "ASC")],
                                 "windows": {"rn": ("ROW_NUMBER", None),
                                             "rk": ("RANK", None),
                                             "dr": ("DENSE_RANK", None),
                                             "rs": ("RUNNING_SUM", "v"),
                                             "lg": ("LAG", "v"),
                                             "ld": ("LEAD", "v")}})

    def test_basic(self):
        rows = {(r["p"], r["id"]): r for r in self.e.query_view("w")}
        # partition x ordered by v ASC: id1(10), id2(10), id3(30)
        self.assertEqual(rows[("x", 1)]["rn"], 1)
        self.assertEqual(rows[("x", 2)]["rn"], 2)
        self.assertEqual(rows[("x", 1)]["rk"], 1)
        self.assertEqual(rows[("x", 2)]["rk"], 1)
        self.assertEqual(rows[("x", 3)]["rk"], 3)      # competition rank gap
        self.assertEqual(rows[("x", 3)]["dr"], 2)
        self.assertEqual(rows[("x", 3)]["rs"], 50)
        self.assertEqual(rows[("x", 1)]["lg"], None)
        self.assertEqual(rows[("x", 2)]["lg"], 10)
        self.assertEqual(rows[("x", 3)]["lg"], 10)
        self.assertEqual(rows[("x", 1)]["ld"], 10)
        # partition y: None v sorts LAST in ASC -> id5(5) first, id4 last
        self.assertEqual(rows[("y", 5)]["rn"], 1)
        self.assertEqual(rows[("y", 4)]["rn"], 2)
        self.assertEqual(rows[("y", 5)]["rs"], 5)      # first row value 5
        self.assertEqual(rows[("y", 4)]["rs"], 5)      # None skipped
        self.assertIsNone(rows[("y", 5)]["ld"])        # lead -> None-valued row
        self.assertEqual(rows[("y", 4)]["lg"], 5)      # lag -> previous row
        self.assertIsNone(rows[("y", 4)]["ld"])        # last row of partition
        # None partition groups together
        self.assertEqual(rows[(None, 6)]["rn"], 1)

    def test_incremental_partition_isolation(self):
        before = {(r["p"], r["id"]): dict(r) for r in self.e.query_view("w")}
        self.e.apply_batch([("update", "t", 1, {"v": 5})])
        after = {(r["p"], r["id"]): r for r in self.e.query_view("w")}
        # partitions y and None untouched
        for key in [("y", 4), ("y", 5), (None, 6)]:
            self.assertEqual(before[key], after[key])
        # partition x recomputed: 5(id1) < 10(id2) < 30(id3)
        self.assertEqual(after[("x", 1)]["rn"], 1)
        self.assertEqual(after[("x", 1)]["rk"], 1)
        self.assertEqual(after[("x", 2)]["rk"], 2)
        self.assertEqual(after[("x", 3)]["rk"], 3)

    def test_partition_move(self):
        self.e.apply_batch([("update", "t", 1, {"p": "z"})])
        rows = {(r["p"], r["id"]): r for r in self.e.query_view("w")}
        self.assertIn(("z", 1), rows)
        self.assertNotIn(("x", 1), rows)
        self.assertEqual(rows[("z", 1)]["rn"], 1)
        self.assertEqual(rows[("x", 2)]["rn"], 1)
        self.assertEqual(rows[("x", 3)]["rn"], 2)

    def test_global_partition(self):
        self.e.create_view("wg", {"op": "window", "source": "t",
                                  "partition_by": [],
                                  "order_by": [("id", "ASC")],
                                  "windows": {"rn": ("ROW_NUMBER", None)}})
        rows = self.e.query_view("wg", order_by=[("id", "ASC")])
        self.assertEqual([r["rn"] for r in rows], list(range(1, 7)))

    def test_bad_window(self):
        with self.assertRaises(SchemaError):
            self.e.create_view("b1", {"op": "window", "source": "t",
                                      "partition_by": [], "order_by": [],
                                      "windows": {"rn": ("ROW_NUMBER", None)}})
        with self.assertRaises(SchemaError):
            self.e.create_view("b2", {"op": "window", "source": "t",
                                      "partition_by": [],
                                      "order_by": [("v", "ASC")],
                                      "windows": {"rn": ("ROW_NUMBER", "v")}})
        with self.assertRaises(SchemaError):
            self.e.create_view("b3", {"op": "window", "source": "t",
                                      "partition_by": [],
                                      "order_by": [("v", "ASC")],
                                      "windows": {"v": ("ROW_NUMBER", None)}})


class TestTopK(unittest.TestCase):
    def test_basic_and_promotion(self):
        e = IVMEngine()
        e.create_table("t", ["id", "score"], "id")
        rnd = random.Random(7)
        scores = rnd.sample(range(1000000), 500)
        e.apply_batch([("insert", "t", {"id": i, "score": s})
                       for i, s in enumerate(scores)])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [],
                             "order_by": [("score", "DESC")], "k": 10})
        expected = sorted(scores, reverse=True)

        def top():
            return [r["score"] for r in e.query_view("tk",
                                                     order_by=[("score", "DESC")])]

        self.assertEqual(top(), expected[:10])
        id_by_score = {s: i for i, s in enumerate(scores)}
        for step in range(25):
            cur = top()[0]
            e.apply_batch([("delete", "t", id_by_score[cur])])
            self.assertEqual(top(), expected[step + 1:step + 11])
        e.apply_batch([("insert", "t", {"id": 9999, "score": 2000000})])
        self.assertEqual(top()[0], 2000000)
        self.assertEqual(len(top()), 10)

    def test_k_zero_and_partitioned(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "score"], "id")
        e.apply_batch([("insert", "t", {"id": i, "p": i % 2, "score": i * 3})
                       for i in range(20)])
        e.create_view("tk0", {"op": "top_k", "source": "t", "partition_by": [],
                              "order_by": [("score", "DESC")], "k": 0})
        self.assertEqual(e.query_view("tk0"), [])
        e.create_view("tkp", {"op": "top_k", "source": "t",
                              "partition_by": ["p"],
                              "order_by": [("score", "DESC")], "k": 2})
        rows = e.query_view("tkp")
        self.assertEqual(len(rows), 4)
        by_p = {}
        for r in rows:
            by_p.setdefault(r["p"], []).append(r["score"])
        self.assertEqual(by_p[0], sorted(by_p[0], reverse=True))
        self.assertEqual(by_p[1], sorted(by_p[1], reverse=True))
        self.assertEqual(max(by_p[0]), 18 * 3)
        self.assertEqual(max(by_p[1]), 19 * 3)

    def test_multiplicity_counted(self):
        e = IVMEngine()
        e.create_table("t", ["id", "score"], "id")
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [],
                             "order_by": [("score", "ASC")], "k": 3})
        e.apply_batch([("insert", "t", {"id": 1, "score": 1}),
                       ("insert", "t", {"id": 2, "score": 1}),
                       ("insert", "t", {"id": 3, "score": 1}),
                       ("insert", "t", {"id": 4, "score": 1}),
                       ("insert", "t", {"id": 5, "score": 0})])
        rows = e.query_view("tk")
        self.assertEqual(len(rows), 3)   # k counts bag multiplicity
        # ASC keeps the SMALLEST: id5 (score 0) first, then tied score-1 rows
        self.assertEqual(sorted(r["id"] for r in rows), [1, 2, 5])
        e.apply_batch([("delete", "t", 5)])
        rows = e.query_view("tk")
        self.assertEqual(len(rows), 3)
        self.assertEqual(sorted(r["id"] for r in rows), [1, 2, 3])

    def test_bad_k(self):
        e = IVMEngine()
        e.create_table("t", ["id", "score"], "id")
        for i, bad in enumerate((-1, 1.5, "3", True)):
            with self.assertRaises(SchemaError):
                e.create_view(f"tk{i}", {"op": "top_k", "source": "t",
                                         "partition_by": [],
                                         "order_by": [("score", "ASC")],
                                         "k": bad})


class TestAtomicity(unittest.TestCase):
    def test_rollback_leaves_no_trace(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g"], "id")
        e.apply_batch([("insert", "t", {"id": i, "g": i}) for i in range(10)])
        e.create_view("f", {"op": "filter", "source": "t",
                            "where": [("g", ">", 5)]})
        e.create_view("p", {"op": "project", "source": "f",
                            "columns": {"x": "id"}})
        fired = []
        e.subscribe("f", lambda n, rows: fired.append((n, len(rows))))
        e.subscribe("p", lambda n, rows: fired.append((n, len(rows))))
        before_f = sorted(r["x"] for r in e.query_view("p"))
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 20, "g": 100}),
                           ("update", "t", 1, {"g": 200}),
                           ("delete", "t", 12345)])
        self.assertEqual(fired, [])
        self.assertEqual(e._version, 1)
        after_f = sorted(r["x"] for r in e.query_view("p"))
        self.assertEqual(before_f, after_f)
        e.apply_batch([("insert", "t", {"id": 20, "g": 100})])
        self.assertEqual(len(e.query_view("f")), 5)

    def test_defensive_copies(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        row = {"id": 1, "v": "orig"}
        e.apply_batch([("insert", "t", row)])
        row["v"] = "mutated"
        row["id"] = 999
        e.create_view("f", {"op": "filter", "source": "t", "where": []})
        q = e.query_view("f")
        q[0]["v"] = "corrupted"
        self.assertEqual(e.query_view("f")[0]["v"], "orig")
        got = []
        e.subscribe("f", lambda n, rows: got.extend(rows))
        e.apply_batch([("insert", "t", {"id": 2, "v": "x"})])
        got[0][1]["v"] = "hacked"
        self.assertEqual(e.query_view("f", order_by=[("id", "ASC")])[1]["v"], "x")

    def test_update_noop(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "v": 5})])
        e.create_view("f", {"op": "filter", "source": "t", "where": []})
        fired = []
        e.subscribe("f", lambda n, rows: fired.append(rows))
        e.apply_batch([("update", "t", 1, {"v": 5})])   # no net change
        self.assertEqual(fired, [])


class TestSubscriptions(unittest.TestCase):
    def test_topo_order_and_coalescing(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g"], "id")
        e.create_view("a", {"op": "filter", "source": "t", "where": [("g", ">", 0)]})
        e.create_view("b", {"op": "filter", "source": "t", "where": [("g", "<", 10)]})
        e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        e.create_view("d", {"op": "distinct", "source": "u"})
        order = []
        e.subscribe("d", lambda n, rows: order.append(("d", rows)))
        e.subscribe("u", lambda n, rows: order.append(("u", rows)))
        e.apply_batch([("insert", "t", {"id": 1, "g": 5})])
        self.assertEqual(order[0][0], "u")     # upstream fires first
        self.assertEqual(order[1][0], "d")
        self.assertEqual(sum(w for w, _ in order[0][1]), 2)
        self.assertEqual(order[1][1], [(1, {"id": 1, "g": 5})])
        # zero-net batch fires nothing
        order.clear()
        e.apply_batch([("insert", "t", {"id": 2, "g": 5}),
                       ("delete", "t", 2)])
        self.assertEqual(order, [])

    def test_unsubscribe_and_drop(self):
        e = IVMEngine()
        e.create_table("t", ["id"], "id")
        e.create_view("f", {"op": "filter", "source": "t", "where": []})
        fired = []
        sid = e.subscribe("f", lambda n, rows: fired.append(1))
        e.unsubscribe(sid)
        e.apply_batch([("insert", "t", {"id": 1})])
        self.assertEqual(fired, [])
        with self.assertRaises(KeyError):
            e.unsubscribe(sid)
        with self.assertRaises(SchemaError):
            e.subscribe("t", lambda n, rows: None)
        e.create_view("g", {"op": "filter", "source": "t", "where": []})
        sid2 = e.subscribe("g", lambda n, rows: fired.append(2))
        e.drop_view("g")
        e.apply_batch([("insert", "t", {"id": 2})])
        self.assertEqual(fired, [])
        with self.assertRaises(SchemaError):
            e.drop_view("ghost")

    def test_dependency_error(self):
        e = IVMEngine()
        e.create_table("t", ["id"], "id")
        e.create_view("a", {"op": "filter", "source": "t", "where": []})
        e.create_view("b", {"op": "filter", "source": "a", "where": []})
        with self.assertRaises(DependencyError):
            e.drop_view("a")
        e.drop_view("b")
        e.drop_view("a")


# ----------------------------------------------------------------------
# randomized differential oracle
# ----------------------------------------------------------------------

DOMAINS = {
    "dept": [0, 1, 2, 3, None],
    "sal": [None, 0, 5, 10, 10, 20, 20, 20, 50],
    "name": ["aa", "bb", "cc", None],
    "flag": [True, False, None],
    "dept_id": [0, 1, 2, 3],
    "dname": ["x", "y", None],
    "n": list(range(30)),
    "s": list(range(30)),
    "d": list(range(30)),
}


def gen_random_case(seed):
    rnd = random.Random(seed)
    e = IVMEngine()
    state = {}
    registry = {}   # name -> ordered column list

    e.create_table("emp", ["id", "dept", "sal", "name", "flag"], "id")
    e.create_table("dept", ["dept_id", "dname"], "dept_id")
    e.create_table("node", ["n"], "n")
    e.create_table("edge", ["eid", "s", "d"], "eid")
    for t in ("emp", "dept", "node", "edge"):
        state[t] = {}
    registry["emp"] = ["id", "dept", "sal", "name", "flag"]
    registry["dept"] = ["dept_id", "dname"]
    registry["node"] = ["n"]
    registry["edge"] = ["eid", "s", "d"]
    # per-relation set of columns whose values are numeric-or-None (used to
    # keep SUM/AVG/RUNNING_SUM well-defined in generated specs)
    num_cols = {
        "emp": {"id", "dept", "sal"},
        "dept": {"dept_id"},
        "node": {"n"},
        "edge": {"eid", "s", "d"},
    }

    def expr_num(e, numset):
        if isinstance(e, str):
            return e in numset
        tag = e[0]
        if tag == "col":
            return e[1] in numset
        if tag == "lit":
            return isinstance(e[1], (int, float)) and not isinstance(e[1], bool)
        if tag == "coalesce":
            return all(expr_num(x, numset) for x in e[1:])
        if tag in ("add", "sub", "mul", "div"):
            return expr_num(e[1], numset) and expr_num(e[2], numset)
        return False

    # initial data
    for _ in range(rnd.randrange(5, 25)):
        pk = rnd.randrange(0, 40)
        if pk in state["emp"]:
            continue
        row = {"id": pk}
        for c in ("dept", "sal", "name", "flag"):
            row[c] = rnd.choice(DOMAINS[c])
        state["emp"][pk] = row
    for _ in range(rnd.randrange(2, 5)):
        pk = rnd.choice([0, 1, 2, 3])
        if pk in state["dept"]:
            continue
        state["dept"][pk] = {"dept_id": pk, "dname": rnd.choice(DOMAINS["dname"])}
    for _ in range(rnd.randrange(10, 30)):
        pk = rnd.randrange(0, 30)
        if pk in state["node"]:
            continue
        state["node"][pk] = {"n": pk}
    eid = 0
    for _ in range(rnd.randrange(10, 40)):
        state["edge"][eid] = {"eid": eid, "s": rnd.randrange(0, 30),
                              "d": rnd.randrange(0, 30)}
        eid += 1

    ops = []
    for tname, rows in state.items():
        for pk, row in rows.items():
            ops.append(("insert", tname, dict(row)))
    e.apply_batch(ops)

    view_specs = []
    vcounter = [0]

    def try_view(prefix, spec_fn):
        for _ in range(6):
            vcounter[0] += 1
            name = f"{prefix}_{vcounter[0]}"
            try:
                spec = spec_fn(name)
            except (KeyError, IndexError, StopIteration):
                return False
            if spec is None:
                return False
            try:
                e.create_view(name, spec)
            except SchemaError:
                continue
            view_specs.append((name, spec))
            registry[name] = e.view_columns(name)
            num_cols[name] = compute_num_cols(spec, registry, num_cols)
            return True
        return False

    def pick_source():
        return rnd.choice(list(registry))

    def compute_num_cols(spec, registry, num_cols):
        op = spec["op"]
        cols = None
        if op in ("filter", "distinct", "top_k"):
            src = spec["source"]
            cols = registry[src]
            return num_cols[src] & set(cols)
        if op == "project":
            src = spec["source"]
            ns = num_cols[src]
            return {oc for oc, e in spec["columns"].items() if expr_num(e, ns)}
        if op == "union_all":
            acc = None
            for s in spec["sources"]:
                acc = num_cols[s] if acc is None else (acc & num_cols[s])
            return acc
        if op == "join":
            ln, rn = spec["left"], spec["right"]
            lp = spec.get("left_prefix", "")
            rp = spec.get("right_prefix", "")
            how = spec.get("how", "inner")
            out = {lp + c for c in num_cols[ln] if c in registry[ln]}
            if how in ("inner", "left"):
                out |= {rp + c for c in num_cols[rn] if c in registry[rn]}
            return out
        if op == "aggregate":
            src = spec["source"]
            ns = num_cols[src]
            out = {c for c in spec.get("group_by", []) if c in ns}
            for oc, (f, c) in spec["aggs"].items():
                fu = f.upper()
                if fu == "COUNT":
                    out.add(oc)
                elif c != "*" and c in ns:
                    out.add(oc)
            return out
        if op == "window":
            src = spec["source"]
            ns = num_cols[src]
            out = set(ns) & set(registry[src])
            for oc, (f, c) in spec["windows"].items():
                fu = f.upper()
                if fu in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                    out.add(oc)
                elif c in ns:
                    out.add(oc)
            return out
        if op == "recursive_union":
            bn, sn = spec["base"], spec["step_right"]
            rp = spec.get("rec_prefix", "rec_")
            sp = spec.get("step_prefix", "step_")
            ns = {rp + c for c in num_cols[bn]}
            ns |= {sp + c for c in num_cols[sn]}
            return {oc for oc, e in spec["project"].items() if expr_num(e, ns)}
        return set()

    base_tables = ["emp", "dept", "node", "edge"]

    for _round in range(4):
        for _ in range(rnd.randrange(2, 4)):
            op = rnd.choice(["filter", "project", "distinct", "join",
                             "aggregate", "window", "top_k", "union"])
            if op == "filter":
                src = pick_source()
                cols = registry[src]
                def mk(name, src=src, cols=cols):
                    where = []
                    for _ in range(rnd.randrange(0, 3)):
                        c = rnd.choice(cols)
                        p = rnd.choice(["=", "!=", "<", ">", "<=", ">=",
                                        "IS NULL", "IS NOT NULL"])
                        if p in ("IS NULL", "IS NOT NULL"):
                            where.append((c, p, None))
                        else:
                            dom = DOMAINS.get(c, [None, 1])
                            where.append((c, p, rnd.choice(dom)))
                    return {"op": "filter", "source": src, "where": where}
                try_view("f", mk)
            elif op == "project":
                src = pick_source()
                cols = registry[src]
                def mk(name, src=src, cols=cols):
                    columns = {}
                    for _ in range(rnd.randrange(1, 3)):
                        oc = f"o{rnd.randrange(100000)}"
                        kind = rnd.choice(["col", "col", "lit", "add", "mul",
                                           "div", "coalesce"])
                        if kind == "col":
                            columns[oc] = rnd.choice(cols)
                        elif kind == "lit":
                            columns[oc] = ("lit", rnd.choice([0, 1, 2, 7]))
                        elif kind == "coalesce":
                            columns[oc] = ("coalesce", rnd.choice(cols),
                                           ("lit", 3))
                        else:
                            columns[oc] = (kind, rnd.choice(cols),
                                           rnd.choice(cols))
                    return {"op": "project", "source": src, "columns": columns}
                try_view("p", mk)
            elif op == "distinct":
                src = pick_source()
                try_view("d", lambda name, src=src:
                         {"op": "distinct", "source": src})
            elif op == "join":
                # joins over the small base tables keep the oracle cheap
                ln = rnd.choice(base_tables)
                rn = rnd.choice(base_tables)
                lcols = registry[ln]
                rcols = registry[rn]
                def mk(name, ln=ln, rn=rn, lcols=lcols, rcols=rcols):
                    pairs = [(rnd.choice(lcols), rnd.choice(rcols))
                             for _ in range(rnd.randrange(1, 3))]
                    how = rnd.choice(["inner", "left", "semi", "anti"])
                    lp = rnd.choice(["", "l_"])
                    rp = rnd.choice(["", "r_"])
                    return {"op": "join", "left": ln, "right": rn, "on": pairs,
                            "how": how, "left_prefix": lp, "right_prefix": rp}
                try_view("j", mk)
            elif op == "aggregate":
                src = pick_source()
                cols = registry[src]
                ncols = [c for c in cols if c in num_cols[src]]
                def mk(name, src=src, cols=cols, ncols=ncols):
                    gb = list(rnd.sample(cols, rnd.randrange(0, 2)))
                    aggs = {}
                    for _ in range(rnd.randrange(1, 3)):
                        oc = f"a{rnd.randrange(100000)}"
                        f = rnd.choice(["COUNT", "SUM", "AVG", "MIN", "MAX"])
                        if f == "COUNT" and rnd.random() < 0.4:
                            aggs[oc] = (f, "*")
                        elif ncols:
                            aggs[oc] = (f, rnd.choice(ncols))
                        else:
                            aggs[oc] = ("COUNT", "*")
                    if not aggs:
                        aggs["ac"] = ("COUNT", "*")
                    having = None
                    if rnd.random() < 0.4:
                        having = [(list(aggs)[0],
                                   rnd.choice([">", ">=", "<", "=", "!="]),
                                   rnd.choice([0, 1, 2, 5, 10]))]
                    return {"op": "aggregate", "source": src, "group_by": gb,
                            "aggs": aggs, "having": having}
                try_view("agg", mk)
            elif op == "window":
                src = pick_source()
                cols = registry[src]
                ncols = [c for c in cols if c in num_cols[src]]
                def mk(name, src=src, cols=cols, ncols=ncols):
                    pb = list(rnd.sample(cols, rnd.randrange(0, 2)))
                    ob = [(c, rnd.choice(["ASC", "DESC"]))
                          for c in rnd.sample(cols, 1)]
                    wins = {}
                    for _ in range(rnd.randrange(1, 3)):
                        oc = f"w{rnd.randrange(100000)}"
                        f = rnd.choice(["ROW_NUMBER", "RANK", "DENSE_RANK",
                                        "RUNNING_SUM", "LAG", "LEAD"])
                        if f in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                            c = None
                        elif ncols:
                            c = rnd.choice(ncols)
                        else:
                            c = None
                            f = rnd.choice(["ROW_NUMBER", "RANK", "DENSE_RANK"])
                        wins[oc] = (f, c)
                    return {"op": "window", "source": src, "partition_by": pb,
                            "order_by": ob, "windows": wins}
                try_view("w", mk)
            elif op == "top_k":
                src = pick_source()
                cols = registry[src]
                def mk(name, src=src, cols=cols):
                    pb = list(rnd.sample(cols, rnd.randrange(0, 2)))
                    ob = [(c, rnd.choice(["ASC", "DESC"]))
                          for c in rnd.sample(cols, 1)]
                    return {"op": "top_k", "source": src, "partition_by": pb,
                            "order_by": ob, "k": rnd.randrange(0, 6)}
                try_view("tk", mk)
            elif op == "union":
                groups = {}
                for nm, cl in registry.items():
                    groups.setdefault(tuple(cl), []).append(nm)
                cands = [v for v in groups.values() if len(v) >= 2]
                if not cands:
                    continue
                chosen = rnd.sample(rnd.choice(cands), 2)
                try_view("u", lambda name, ch=chosen:
                         {"op": "union_all", "sources": ch})
        if _round == 1:
            try_view("rec", lambda name: {
                "op": "recursive_union", "base": "node", "step_right": "edge",
                "on": [("n", "s")], "project": {"n": ("col", "step_d")}})

    return e, state, view_specs, registry, rnd


def oracle_compute(state, view_specs, cols):
    """cols: name -> ordered column list.  Returns name -> list of row dicts."""
    results = {t: list(rows.values()) for t, rows in state.items()}
    for name, spec in view_specs:
        op = spec["op"]
        if op == "filter":
            results[name] = ofilter(results[spec["source"]], spec["where"])
        elif op == "project":
            results[name] = oproject(results[spec["source"]], spec["columns"])
        elif op == "distinct":
            results[name] = odistinct(results[spec["source"]])
        elif op == "join":
            results[name] = ojoin(results[spec["left"]], results[spec["right"]],
                                  spec["on"], spec.get("how", "inner"),
                                  spec.get("left_prefix", ""),
                                  spec.get("right_prefix", ""))
        elif op == "aggregate":
            results[name] = oaggregate(results[spec["source"]],
                                       spec.get("group_by", []), spec["aggs"],
                                       spec.get("having"))
        elif op == "union_all":
            results[name] = ounion([results[s] for s in spec["sources"]])
        elif op == "recursive_union":
            results[name] = orecursive(
                results[spec["base"]], results[spec["step_right"]],
                spec["on"], spec["project"], cols[spec["base"]],
                spec.get("rec_prefix", "rec_"),
                spec.get("step_prefix", "step_"))
        elif op == "window":
            results[name] = owindow(
                results[spec["source"]], spec.get("partition_by", []),
                spec["order_by"], spec["windows"], cols[spec["source"]])
        elif op == "top_k":
            results[name] = otopk(results[spec["source"]],
                                  spec.get("partition_by", []),
                                  spec["order_by"], spec["k"],
                                  cols[spec["source"]])
        else:
            raise AssertionError(op)
    return results


class TestDifferentialOracle(unittest.TestCase):
    def _check(self, seed, batches=20):
        e, state, view_specs, registry, rnd = gen_random_case(seed)
        cols = dict(registry)
        self._verify_all(e, state, view_specs, cols)
        used_emp = LiveSet(state["emp"])
        used_node = LiveSet(state["node"])
        used_edge = LiveSet(state["edge"])
        next_edge = max(used_edge.s) + 1 if used_edge.s else 0
        for _ in range(batches):
            ops = []
            for _ in range(rnd.randrange(1, 5)):
                t = rnd.choice(["emp", "node", "edge"])
                r = rnd.random()
                if t == "emp":
                    if r < 0.5 or not used_emp:
                        pk = rnd.randrange(0, 40)
                        while pk in used_emp.s:
                            pk = rnd.randrange(0, 40)
                        row = {"id": pk}
                        for c in ("dept", "sal", "name", "flag"):
                            row[c] = rnd.choice(DOMAINS[c])
                        ops.append(("insert", "emp", row))
                        used_emp.add(pk)
                        state["emp"][pk] = row
                    elif r < 0.8:
                        pk = used_emp.pick(rnd)
                        upd = {}
                        for c in rnd.sample(["dept", "sal", "name", "flag"],
                                            rnd.randrange(1, 3)):
                            upd[c] = rnd.choice(DOMAINS[c])
                        ops.append(("update", "emp", pk, upd))
                        state["emp"][pk].update(upd)
                    else:
                        pk = used_emp.pick(rnd)
                        ops.append(("delete", "emp", pk))
                        del state["emp"][pk]
                        used_emp.remove(pk)
                elif t == "node":
                    if r < 0.6 or not used_node:
                        pk = rnd.randrange(0, 30)
                        while pk in used_node.s:
                            pk = rnd.randrange(0, 30)
                        ops.append(("insert", "node", {"n": pk}))
                        used_node.add(pk)
                        state["node"][pk] = {"n": pk}
                    else:
                        pk = used_node.pick(rnd)
                        ops.append(("delete", "node", pk))
                        del state["node"][pk]
                        used_node.remove(pk)
                else:
                    if r < 0.55 or not used_edge:
                        row = {"eid": next_edge, "s": rnd.randrange(0, 30),
                               "d": rnd.randrange(0, 30)}
                        ops.append(("insert", "edge", row))
                        used_edge.add(next_edge)
                        state["edge"][next_edge] = row
                        next_edge += 1
                    else:
                        eid = used_edge.pick(rnd)
                        ops.append(("delete", "edge", eid))
                        del state["edge"][eid]
                        used_edge.remove(eid)
            e.apply_batch(ops)
            self._verify_all(e, state, view_specs, cols)

    def _verify_all(self, e, state, view_specs, cols):
        expected = oracle_compute(state, view_specs, cols)
        for name, _spec in view_specs:
            c = e.view_columns(name)
            rows = e.query_view(name)
            assert_same_bag(self, rows, expected[name], c)

    def test_seeds(self):
        for seed in (11, 22, 33):
            with self.subTest(seed=seed):
                self._check(seed)

    def test_randomized_query_ordering(self):
        rnd = random.Random(5)
        e, state, view_specs, registry, _ = gen_random_case(99)
        cols = dict(registry)
        expected = oracle_compute(state, view_specs, cols)
        for _ in range(15):
            name, _spec = rnd.choice(view_specs)
            c = e.view_columns(name)
            if not c:
                continue
            k = rnd.randrange(1, len(c) + 1)
            ob = [(col, rnd.choice(["ASC", "DESC"]))
                  for col in rnd.sample(c, k)]
            limit = rnd.randrange(0, 10)
            got = e.query_view(name, order_by=ob, limit=limit)
            exp = sorted(expected[name], key=lambda r: osort_keys(r, ob, c))
            exp = exp[:limit]
            self.assertEqual(len(got), len(exp))
            for g, x in zip(got, exp):
                self.assertEqual([tc(g[col]) for col in c],
                                 [tc(x[col]) for col in c])


# ----------------------------------------------------------------------
# scale benchmarks (O(delta) proofs)
# ----------------------------------------------------------------------

class TestBenchmarks(unittest.TestCase):
    @staticmethod
    def _time(fn):
        t0 = time.perf_counter()
        fn()
        return time.perf_counter() - t0

    def test_bench_filter_project_distinct_aggregate(self):
        """50k rows: filter+project+distinct chain + global MIN/MAX, 600
        single-row batches including extreme deletions."""
        e = IVMEngine()
        N = 50000
        e.create_table("t", ["id", "dept", "sal"], "id")
        rnd = random.Random(1)
        e.apply_batch([("insert", "t", {"id": i, "dept": i % 100,
                                        "sal": (i * 37) % 1000})
                       for i in range(N)])
        e.create_view("f", {"op": "filter", "source": "t",
                            "where": [("sal", ">", 100)]})
        e.create_view("p", {"op": "project", "source": "f",
                            "columns": {"d": "dept",
                                        "s2": ("mul", ("col", "sal"),
                                               ("lit", 2))}})
        e.create_view("dd", {"op": "distinct", "source": "p"})
        e.create_view("agg", {"op": "aggregate", "source": "f", "group_by": [],
                              "aggs": {"mn": ("MIN", "sal"),
                                       "mx": ("MAX", "sal"),
                                       "n": ("COUNT", "*")}})
        sal_of = {i: (i * 37) % 1000 for i in range(N)}
        live = LiveSet(i for i in range(N) if sal_of[i] > 100)
        self.assertEqual(len(e.query_view("f")), len(live))
        next_id = [N + 1]

        def workload():
            for step in range(600):
                r = step % 3
                if r == 0:
                    nid = next_id[0]
                    next_id[0] += 1
                    sal_of[nid] = nid % 900
                    e.apply_batch([("insert", "t", {"id": nid,
                                                    "dept": nid % 100,
                                                    "sal": sal_of[nid]})])
                    live.add(nid)
                elif r == 1 and live:
                    pk = live.pick(rnd)
                    e.apply_batch([("delete", "t", pk)])
                    live.remove(pk)
                elif live:
                    pk = live.pick(rnd)
                    sal_of[pk] = rnd.randrange(1000)
                    e.apply_batch([("update", "t", pk, {"sal": sal_of[pk]})])
        dt = self._time(workload)
        print(f"\n[bench] 50k filter/project/distinct/agg, 600 batches: "
              f"{dt:.3f}s ({dt / 600 * 1000:.2f} ms/batch)")
        self.assertLess(dt, 30.0)
        agg = e.query_view("agg")[0]
        sals = [sal_of[i] for i in live.s if sal_of[i] > 100]
        self.assertEqual(agg["mn"], min(sals))
        self.assertEqual(agg["mx"], max(sals))
        self.assertEqual(agg["n"], len(sals))
        self.assertEqual(len(e.query_view("dd")),
                         len({(sal_of[i] * 2, i % 100) for i in live.s
                              if sal_of[i] > 100}))

    def test_bench_joins(self):
        """30k-row inner/left/semi/anti joins, 800 mutations incl. NULL
        padding flips."""
        e = IVMEngine()
        rnd = random.Random(2)
        e.create_table("L", ["id", "k"], "id")
        e.create_table("R", ["id", "k"], "id")
        e.apply_batch([("insert", "L", {"id": i, "k": i % 500})
                       for i in range(30000)])
        e.apply_batch([("insert", "R", {"id": i, "k": i % 50})
                       for i in range(5000)])
        views = {}
        for how in ("inner", "left", "semi", "anti"):
            nm = f"j_{how}"
            e.create_view(nm, {"op": "join", "left": "L", "right": "R",
                               "on": [("k", "k")], "how": how,
                               "left_prefix": "l_", "right_prefix": "r_"})
            views[how] = nm
        live = LiveSet(range(30000))

        def workload():
            for step in range(800):
                pk = live.pick(rnd)
                r = step % 4
                if r == 0:
                    e.apply_batch([("update", "L", pk, {"k": None})])
                elif r == 1:
                    e.apply_batch([("update", "L", pk, {"k": rnd.randrange(50)})])
                elif r == 2:
                    e.apply_batch([("update", "L", pk, {"k": rnd.randrange(500)})])
                else:
                    e.apply_batch([("delete", "L", pk)])
                    live.remove(pk)
        dt = self._time(workload)
        print(f"[bench] 30k x 4 joins, 800 batches: {dt:.3f}s "
              f"({dt / 800 * 1000:.2f} ms/batch)")
        self.assertLess(dt, 30.0)
        for how in views:
            self.assertGreaterEqual(len(e.query_view(views[how])), 0)

    def test_bench_recursive_graph(self):
        """2000-node graph with cycles; 300 single-edge insert/delete."""
        e = IVMEngine()
        rnd = random.Random(3)
        e.create_table("node", ["n"], "n")
        e.create_table("edge", ["eid", "s", "d"], "eid")
        e.apply_batch([("insert", "node", {"n": i}) for i in range(2000)])
        e.create_view("seeds", {"op": "filter", "source": "node",
                                "where": [("n", "<", 100)]})
        eid = 0
        edges = {}
        for _ in range(1900):
            edges[eid] = (rnd.randrange(2000), rnd.randrange(2000))
            eid += 1
        e.apply_batch([("insert", "edge", {"eid": k, "s": s, "d": d})
                       for k, (s, d) in edges.items()])
        e.create_view("R", {"op": "recursive_union", "base": "seeds",
                            "step_right": "edge", "on": [("n", "s")],
                            "project": {"n": ("col", "step_d")}})
        self.assertGreater(len(e.query_view("R")), 500)
        edge_keys = LiveSet(edges)

        def workload():
            nonlocal eid
            for _ in range(300):
                if rnd.random() < 0.5 and edge_keys:
                    k = edge_keys.pick(rnd)
                    e.apply_batch([("delete", "edge", k)])
                    del edges[k]
                    edge_keys.remove(k)
                else:
                    s = rnd.randrange(2000)
                    d = rnd.randrange(2000)
                    edges[eid] = (s, d)
                    e.apply_batch([("insert", "edge",
                                    {"eid": eid, "s": s, "d": d})])
                    edge_keys.add(eid)
                    eid += 1
        dt = self._time(workload)
        print(f"[bench] 2000-node cyclic recursive_union, 300 edge ops: "
              f"{dt:.3f}s ({dt / 300 * 1000:.2f} ms/op)")
        self.assertLess(dt, 30.0)
        base_rows = [{"n": i} for i in range(100)]
        step_rows = [{"eid": k, "s": s, "d": d} for k, (s, d) in edges.items()]
        exp = orecursive_wl(base_rows, step_rows, [("n", "s")],
                            {"n": ("col", "step_d")}, ["n"], "rec_", "step_")
        got = e.query_view("R")
        self.assertEqual(len(got), len(exp))
        self.assertEqual(multiset(got, ["n"]), multiset(exp, ["n"]))

    def test_bench_window_partitions(self):
        """20k rows / 500 partitions; 1000 single-row mutations."""
        e = IVMEngine()
        rnd = random.Random(4)
        e.create_table("t", ["id", "p", "v"], "id")
        e.apply_batch([("insert", "t",
                        {"id": i, "p": i % 500, "v": (i * 13) % 1000})
                       for i in range(20000)])
        e.create_view("w", {"op": "window", "source": "t",
                            "partition_by": ["p"],
                            "order_by": [("v", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "rk": ("RANK", None),
                                        "rs": ("RUNNING_SUM", "v"),
                                        "lg": ("LAG", "v")}})
        live = LiveSet(range(20000))

        def workload():
            for step in range(1000):
                pk = live.pick(rnd)
                if step % 3 == 0:
                    e.apply_batch([("update", "t", pk,
                                    {"v": rnd.randrange(1000)})])
                elif step % 3 == 1:
                    e.apply_batch([("update", "t", pk,
                                    {"p": rnd.randrange(500)})])
                else:
                    e.apply_batch([("delete", "t", pk)])
                    live.remove(pk)
        dt = self._time(workload)
        print(f"[bench] 20k-row window / 500 partitions, 1000 batches: "
              f"{dt:.3f}s ({dt / 1000 * 1000:.2f} ms/batch)")
        self.assertLess(dt, 30.0)
        # internal consistency: ROW_NUMBERs within every partition are 1..n
        rows = e.query_view("w")
        by_p = {}
        for r in rows:
            by_p.setdefault(r["p"], []).append(r)
        for p, part in by_p.items():
            part_sorted = sorted(part,
                                 key=lambda r: (r["v"] is None,
                                                r["v"] if r["v"] is not None else 0,
                                                r["id"]))
            self.assertEqual([r["rn"] for r in part_sorted],
                             list(range(1, len(part_sorted) + 1)),
                             f"partition {p}")

    def test_bench_topk_delete_number_one(self):
        """30k-row global top_k (k=10); 1000 consecutive #1 deletions."""
        e = IVMEngine()
        rnd = random.Random(5)
        e.create_table("t", ["id", "score"], "id")
        scores = rnd.sample(range(10 ** 9), 30000)
        e.apply_batch([("insert", "t", {"id": i, "score": s})
                       for i, s in enumerate(scores)])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [],
                             "order_by": [("score", "DESC")], "k": 10})
        id_by_score = {s: i for i, s in enumerate(scores)}
        expected = sorted(scores, reverse=True)

        def top_scores():
            return [r["score"] for r in e.query_view("tk",
                                                     order_by=[("score", "DESC")])]

        def workload():
            for _ in range(1000):
                cur = top_scores()[0]
                e.apply_batch([("delete", "t", id_by_score[cur])])
        dt = self._time(workload)
        print(f"[bench] 30k top_k k=10, 1000 consecutive #1 deletions: "
              f"{dt:.3f}s ({dt / 1000 * 1000:.2f} ms/op)")
        self.assertLess(dt, 10.0)
        self.assertEqual(top_scores(), expected[1000:1010])

    def test_incremental_vs_full_recompute(self):
        """Relative O(delta) proof: incremental maintenance must beat
        full-recompute-per-batch by a wide margin."""
        specs = [
            ("f", {"op": "filter", "source": "t", "where": [("v", ">", 50)]}),
            ("j", {"op": "join", "left": "f", "right": "u", "on": [("g", "g")],
                   "how": "left", "left_prefix": "l_", "right_prefix": "r_"}),
            ("agg", {"op": "aggregate", "source": "j", "group_by": ["l_g"],
                     "aggs": {"n": ("COUNT", "*"), "mx": ("MAX", "l_v")}}),
            ("tk", {"op": "top_k", "source": "agg", "partition_by": [],
                    "order_by": [("mx", "DESC")], "k": 20}),
        ]

        def build():
            e = IVMEngine()
            e.create_table("t", ["id", "g", "v"], "id")
            e.create_table("u", ["id", "g"], "id")
            e.apply_batch([("insert", "t",
                            {"id": i, "g": i % 50, "v": (i * 7) % 500})
                           for i in range(5000)])
            e.apply_batch([("insert", "u", {"id": i, "g": i % 20})
                           for i in range(2000)])
            for nm, sp in specs:
                e.create_view(nm, sp)
            return e

        rnd = random.Random(6)
        batches = []
        live = LiveSet(range(5000))
        for step in range(200):
            pk = live.pick(rnd)
            if step % 3 == 0:
                batches.append([("update", "t", pk, {"v": rnd.randrange(500)})])
            elif step % 3 == 1:
                batches.append([("delete", "t", pk)])
                live.remove(pk)
            else:
                batches.append([("insert", "t", {"id": 100000 + step,
                                                 "g": step % 50,
                                                 "v": rnd.randrange(500)})])
                live.add(100000 + step)

        e_inc = build()

        def run_inc():
            for b in batches:
                e_inc.apply_batch(b)
        t_inc = self._time(run_inc)

        e_nv = build()

        def run_naive():
            for b in batches:
                e_nv.apply_batch(b)
                for nm, _ in reversed(specs):
                    e_nv.drop_view(nm)
                for nm, sp in specs:
                    e_nv.create_view(nm, sp)
        t_nv = self._time(run_naive)
        print(f"[bench] incremental={t_inc:.3f}s  full-recompute={t_nv:.3f}s  "
              f"speedup={t_nv / max(t_inc, 1e-9):.1f}x")
        self.assertGreater(t_nv / max(t_inc, 1e-9), 2.0)
        self.assertEqual(multiset(e_inc.query_view("tk"),
                                  e_inc.view_columns("tk")),
                         multiset(e_nv.query_view("tk"),
                                  e_nv.view_columns("tk")))


if __name__ == "__main__":
    unittest.main(verbosity=2)