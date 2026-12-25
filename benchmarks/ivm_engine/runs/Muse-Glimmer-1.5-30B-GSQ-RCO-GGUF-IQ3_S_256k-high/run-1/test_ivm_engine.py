import random
import time
import unittest
from collections import Counter
from functools import cmp_to_key
from ivm_engine import IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError


# ---------- oracle helpers (independent naive implementations) ----------

def canon(v):
    if v is None:
        return (0,)
    if isinstance(v, bool):
        return (1, v)
    if isinstance(v, (int, float)):
        return (2, v)
    return (3, type(v).__name__, v)


def sig(row, cols):
    return tuple(canon(row[c]) for c in cols)


def eq(a, b):
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    return type(a) is type(b) and a == b


def cmp_vals(a, b):
    if isinstance(a, bool) and isinstance(b, bool):
        return -1 if a < b else (1 if a > b else 0)
    if isinstance(a, (int, float)) and isinstance(b, (int, float)) and not isinstance(a, bool) and not isinstance(b, bool):
        return -1 if a < b else (1 if a > b else 0)
    if isinstance(a, str) and isinstance(b, str):
        return -1 if a < b else (1 if a > b else 0)
    return -1 if repr(a) < repr(b) else (1 if repr(a) > repr(b) else 0)


def row_cmp_factory(order_by, all_cols):
    order_cols = {c for c, _ in order_by}
    remaining = [c for c in all_cols if c not in order_cols]

    def cmp(a, b):
        for col, d in order_by:
            va, vb = a[col], b[col]
            if va is None and vb is None:
                continue
            if va is None:
                return 1 if d.upper() == "ASC" else -1
            if vb is None:
                return -1 if d.upper() == "ASC" else 1
            c = cmp_vals(va, vb)
            if c:
                return c if d.upper() == "ASC" else -c
        for col in remaining:
            va, vb = a[col], b[col]
            if va is None and vb is None:
                continue
            if va is None:
                return 1
            if vb is None:
                return -1
            c = cmp_vals(va, vb)
            if c:
                return c
        return 0
    return cmp


def pred_eval(v, op, val):
    if op == "IS NULL":
        return v is None
    if op == "IS NOT NULL":
        return v is not None
    if v is None:
        return False
    if op == "IN":
        return any(eq(v, item) for item in val)
    if val is None:
        return False
    if op == "=":
        return eq(v, val)
    if op == "!=":
        return not eq(v, val)
    c = cmp_vals(v, val)
    return {"<": c < 0, "<=": c <= 0, ">": c > 0, ">=": c >= 0}[op]


def eval_expr(expr, row):
    if isinstance(expr, str):
        return row[expr]
    tag = expr[0]
    if tag == "col":
        return row[expr[1]]
    if tag == "lit":
        return expr[1]
    if tag == "coalesce":
        for s in expr[1:]:
            v = eval_expr(s, row)
            if v is not None:
                return v
        return None
    a = eval_expr(expr[1], row)
    b = eval_expr(expr[2], row)
    if a is None or b is None:
        return None
    if tag == "div":
        return None if b == 0 else a / b
    return {"add": a + b, "sub": a - b, "mul": a * b}[tag]


def oracle_rows(rows, cols):
    """rows: list of dicts (bag). Return Counter of sig->count plus representative rows."""
    cnt = Counter()
    reps = {}
    for r in rows:
        s = sig(r, cols)
        cnt[s] += 1
        reps[s] = r
    return cnt, reps


def engine_counter(engine, view, cols):
    rows = engine.query_view(view)
    cnt = Counter()
    reps = {}
    for r in rows:
        s = sig(r, cols)
        cnt[s] += 1
        reps[s] = r
    return cnt, reps


def assert_multiset_equal(testcase, engine, view, cols, expected_rows):
    ecnt, _ = engine_counter(engine, view, cols)
    ocnt, _ = oracle_rows(expected_rows, cols)
    testcase.assertEqual(ecnt, ocnt, f"view {view} mismatch: engine={ecnt} oracle={ocnt}")


# ---------- basic tests ----------

class TestBasics(unittest.TestCase):
    def test_version_and_empty_batch(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        self.assertEqual(e.apply_batch([]), 1)
        self.assertEqual(e.apply_batch([]), 2)

    def test_create_table_errors(self):
        e = IVMEngine()
        with self.assertRaises(SchemaError):
            e.create_table("", ["id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", [], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id", "id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id"], "missing")
        e.create_table("t", ["id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id"], "id")
        with self.assertRaises(SchemaError):
            e.table_columns("nope")

    def test_insert_defaults_and_constraint(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x", "y"], "id")
        e.apply_batch([("insert", "t", {"id": 1})])
        e.create_view("v", {"op": "project", "source": "t", "columns": {"id": "id", "x": "x", "y": "y"}})
        self.assertEqual(e.query_view("v"), [{"id": 1, "x": None, "y": None}])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"x": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": None})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 1})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("insert", "t", {"id": 2, "zz": 1})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("frobnicate", "t", 1)])

    def test_update_delete_pk_rules(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 1, {"id": 2})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 99, {"x": 2})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("delete", "t", 99)])
        e.apply_batch([("update", "t", 1, {"id": 1, "x": 5})])  # same pk ok
        self.assertEqual(e.apply_batch([]), 3)

    def test_atomic_rollback(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 1})])
        e.create_view("v", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
        events = []
        e.subscribe("v", lambda n, p: events.append((n, p)))
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 2, "x": 2}), ("insert", "t", {"id": 1, "x": 3})])
        self.assertEqual(e._version, 1)
        self.assertEqual(events, [])
        self.assertEqual(e.query_view("v"), [{"id": 1, "x": 1}])
        # intra-batch insert+update+delete = zero net
        self.assertEqual(e.apply_batch([("insert", "t", {"id": 9, "x": 9}), ("update", "t", 9, {"x": 10}), ("delete", "t", 9)]), 2)
        self.assertEqual(events, [])

    def test_defensive_copy(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        row = {"id": 1, "x": 1}
        e.apply_batch([("insert", "t", row)])
        row["x"] = 999
        e.create_view("v", {"op": "project", "source": "t", "columns": {"id": "id", "x": "x"}})
        self.assertEqual(e.query_view("v")[0]["x"], 1)
        got = e.query_view("v")
        got[0]["x"] = 999
        self.assertEqual(e.query_view("v")[0]["x"], 1)

    def test_bool_vs_int(self):
        e = IVMEngine()
        e.create_table("t", ["id", "v"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "v": True}), ("insert", "t", {"id": 2, "v": 1}), ("insert", "t", {"id": 3, "v": 1.0})])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("v", "=", 1)]})
        self.assertEqual({r["id"] for r in e.query_view("f")}, {2, 3})
        e.create_view("f2", {"op": "filter", "source": "t", "where": [("v", "=", True)]})
        self.assertEqual({r["id"] for r in e.query_view("f2")}, {1})

    def test_filter_null_semantics(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": None}), ("insert", "t", {"id": 2, "x": 5})])
        e.create_view("ne", {"op": "filter", "source": "t", "where": [("x", "!=", 5)]})
        self.assertEqual(e.query_view("ne"), [])
        e.create_view("isnull", {"op": "filter", "source": "t", "where": [("x", "IS NULL", None)]})
        self.assertEqual({r["id"] for r in e.query_view("isnull")}, {1})
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "filter", "source": "t", "where": [("x", "IN", 5)]})

    def test_query_order_and_limit(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": None}), ("insert", "t", {"id": 2, "x": 2}), ("insert", "t", {"id": 3, "x": 1})])
        e.create_view("v", {"op": "project", "source": "t", "columns": {"id": "id", "x": "x"}})
        self.assertEqual([r["id"] for r in e.query_view("v", order_by=[("x", "ASC")])], [3, 2, 1])  # None last ASC
        self.assertEqual([r["id"] for r in e.query_view("v", order_by=[("x", "DESC")])], [1, 2, 3])  # None first DESC
        self.assertEqual(len(e.query_view("v", limit=2)), 2)
        with self.assertRaises(SchemaError):
            e.query_view("v", limit=-1)
        with self.assertRaises(SchemaError):
            e.query_view("v", order_by=[("zz", "ASC")])

    def test_subscribe_unsubscribe(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.create_view("v", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
        sid = e.subscribe("v", lambda n, p: None)
        e.unsubscribe(sid)
        with self.assertRaises(KeyError):
            e.unsubscribe(sid)
        with self.assertRaises(SchemaError):
            e.subscribe("nope", lambda n, p: None)

    def test_drop_view_dependency(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.create_view("a", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
        e.create_view("b", {"op": "distinct", "source": "a"})
        with self.assertRaises(DependencyError):
            e.drop_view("a")
        e.drop_view("b")
        e.drop_view("a")
        with self.assertRaises(SchemaError):
            e.drop_view("a")


class TestOperators(unittest.TestCase):
    def test_project_expressions(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 10}), ("insert", "t", {"id": 2, "x": None})])
        e.create_view("p", {"op": "project", "source": "t", "columns": {
            "a": ("add", "x", ("lit", 1)), "b": ("div", "x", ("lit", 0)),
            "c": ("coalesce", ("lit", None), "x"), "d": ("mul", "x", ("lit", 2))}})
        got = e.query_view("p", order_by=[("a", "ASC")])
        self.assertEqual(got, [{"a": 11, "b": None, "c": 10, "d": 20}, {"a": None, "b": None, "c": None, "d": None}])

    def test_distinct_multiplicity(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 5}), ("insert", "t", {"id": 2, "x": 5})])
        e.create_view("p", {"op": "project", "source": "t", "columns": {"x": "x"}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        self.assertEqual(e.query_view("d"), [{"x": 5}])
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(e.query_view("d"), [{"x": 5}])  # still one source row
        e.apply_batch([("delete", "t", 2)])
        self.assertEqual(e.query_view("d"), [])

    def test_join_all_hows(self):
        e = IVMEngine()
        e.create_table("l", ["id", "k", "v"], "id")
        e.create_table("r", ["id", "k", "w"], "id")
        e.apply_batch([("insert", "l", {"id": 1, "k": 1, "v": "a"}), ("insert", "l", {"id": 2, "k": None, "v": "b"})])
        e.apply_batch([("insert", "r", {"id": 10, "k": 1, "w": 100})])
        e.create_view("inner", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": "inner", "left_prefix": "l_", "right_prefix": "r_"})
        e.create_view("leftj", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": "left", "left_prefix": "l_", "right_prefix": "r_"})
        e.create_view("semi", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": "semi", "left_prefix": "l_"})
        e.create_view("anti", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": "anti", "left_prefix": "l_"})
        self.assertEqual(len(e.query_view("inner")), 1)
        self.assertEqual(len(e.query_view("leftj")), 2)  # second padded
        self.assertEqual({r["l_id"] for r in e.query_view("semi")}, {1})
        self.assertEqual({r["l_id"] for r in e.query_view("anti")}, {2})  # None key emitted
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "left_prefix": "", "right_prefix": ""})

    def test_self_join(self):
        e = IVMEngine()
        e.create_table("t", ["id", "k"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "k": 1}), ("insert", "t", {"id": 2, "k": 1})])
        e.create_view("sj", {"op": "join", "left": "t", "right": "t", "on": [("k", "k")], "left_prefix": "l_", "right_prefix": "r_"})
        self.assertEqual(len(e.query_view("sj")), 4)
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(len(e.query_view("sj")), 1)

    def test_aggregate_grouped_and_having_and_extremes(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "g": "a", "x": 1}), ("insert", "t", {"id": 2, "g": "a", "x": 9}), ("insert", "t", {"id": 3, "g": "b", "x": None})])
        e.create_view("agg", {"op": "aggregate", "source": "t", "group_by": ["g"], "aggs": {"cnt": ("COUNT", "*"), "s": ("SUM", "x"), "mn": ("MIN", "x"), "mx": ("MAX", "x"), "av": ("AVG", "x"), "cx": ("COUNT", "x")}})
        rows = {r["g"]: r for r in e.query_view("agg")}
        self.assertEqual(rows["a"], {"g": "a", "cnt": 2, "s": 10, "mn": 1, "mx": 9, "av": 5.0, "cx": 2})
        self.assertEqual(rows["b"], {"g": "b", "cnt": 1, "s": None, "mn": None, "mx": None, "av": None, "cx": 0})
        e.apply_batch([("delete", "t", 1)])  # delete MIN
        rows = {r["g"]: r for r in e.query_view("agg")}
        self.assertEqual(rows["a"]["mn"], 9)
        e.apply_batch([("delete", "t", 2)])  # group a disappears
        self.assertEqual({r["g"] for r in e.query_view("agg")}, {"b"})

    def test_global_aggregate_empty(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.create_view("agg", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {"cnt": ("COUNT", "*"), "s": ("SUM", "x")}})
        self.assertEqual(e.query_view("agg"), [{"cnt": 0, "s": None}])

    def test_union_all(self):
        e = IVMEngine()
        e.create_table("a", ["id", "x"], "id")
        e.create_table("b", ["id", "x"], "id")
        e.apply_batch([("insert", "a", {"id": 1, "x": 1}), ("insert", "b", {"id": 1, "x": 1})])
        e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        self.assertEqual(len(e.query_view("u")), 2)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "union_all", "sources": ["a"]})
        e.create_table("c", ["id", "y"], "id")
        with self.assertRaises(SchemaError):
            e.create_view("bad2", {"op": "union_all", "sources": ["a", "c"]})

    def test_window_rank_dense_running(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": v}) for i, v in [(1, 10), (2, 10), (3, 20), (4, 30)]])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": [], "order_by": [("x", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None), "rk": ("RANK", None), "dr": ("DENSE_RANK", None), "rs": ("RUNNING_SUM", "x"), "lag": ("LAG", "x"), "lead": ("LEAD", "x")}})
        rows = sorted(e.query_view("w"), key=lambda r: r["rn"])
        self.assertEqual([r["rk"] for r in rows], [1, 1, 3, 4])
        self.assertEqual([r["dr"] for r in rows], [1, 1, 2, 3])
        self.assertEqual([r["rs"] for r in rows], [10, 20, 40, 70])
        self.assertEqual([r["lag"] for r in rows], [None, 10, 10, 20])
        self.assertEqual([r["lead"] for r in rows], [10, 20, 30, None])

    def test_topk_promotion(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(1, 11)])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("x", "DESC")], "k": 2})
        self.assertEqual({r["id"] for r in e.query_view("tk")}, {10, 9})
        e.apply_batch([("delete", "t", 10)])  # delete #1
        self.assertEqual({r["id"] for r in e.query_view("tk")}, {9, 8})
        with self.assertRaises(SchemaError):
            e.create_view("badk", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("x", "ASC")], "k": -1})

    def test_recursive_cycle_dred(self):
        e = IVMEngine()
        e.create_table("base", ["node"], "node")
        e.create_table("edges", ["id", "src", "dst"], "id")
        e.apply_batch([("insert", "base", {"node": "A"})])
        e.apply_batch([("insert", "edges", {"id": 1, "src": "A", "dst": "B"}), ("insert", "edges", {"id": 2, "src": "B", "dst": "A"}), ("insert", "edges", {"id": 3, "src": "B", "dst": "C"})])
        e.create_view("reach", {"op": "recursive_union", "base": "base", "step_right": "edges", "on": [("node", "src")], "project": {"node": ("col", "step_dst")}})
        self.assertEqual({r["node"] for r in e.query_view("reach")}, {"A", "B", "C"})
        e.apply_batch([("delete", "base", "A")])
        self.assertEqual(e.query_view("reach"), [])  # self-supporting cycle retracted
        # alternate path: base B reaches A and C
        e.apply_batch([("insert", "base", {"node": "B"})])
        self.assertEqual({r["node"] for r in e.query_view("reach")}, {"A", "B", "C"})
        e.apply_batch([("insert", "base", {"node": "A"})])
        e.apply_batch([("delete", "base", "A")])
        self.assertEqual({r["node"] for r in e.query_view("reach")}, {"A", "B", "C"})

    def test_recursive_edge_deletion(self):
        e = IVMEngine()
        e.create_table("base", ["node"], "node")
        e.create_table("edges", ["id", "src", "dst"], "id")
        e.apply_batch([("insert", "base", {"node": "A"})])
        e.apply_batch([("insert", "edges", {"id": 1, "src": "A", "dst": "B"}), ("insert", "edges", {"id": 2, "src": "B", "dst": "C"}), ("insert", "edges", {"id": 3, "src": "A", "dst": "C"})])
        e.create_view("reach", {"op": "recursive_union", "base": "base", "step_right": "edges", "on": [("node", "src")], "project": {"node": ("col", "step_dst")}})
        e.apply_batch([("delete", "edges", 1)])  # A->B gone, C still via A->C
        self.assertEqual({r["node"] for r in e.query_view("reach")}, {"A", "C"})

    def test_diamond_coalesced_notifications(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 10})])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
        e.create_view("p", {"op": "project", "source": "f", "columns": {"id": "id", "y": ("mul", "x", ("lit", 2))}})
        e.create_view("a", {"op": "aggregate", "source": "f", "group_by": [], "aggs": {"s": ("SUM", "x")}})
        events = []
        for v in ("f", "p", "a"):
            e.subscribe(v, lambda n, p, v=v: events.append((n, p)))
        e.apply_batch([("insert", "t", {"id": 2, "x": 20})])
        self.assertEqual([n for n, _ in events], ["f", "p", "a"])  # topological, once each
        self.assertEqual(events[0][1], [(1, {"id": 2, "x": 20})])
        self.assertEqual(events[1][1], [(1, {"id": 2, "y": 40})])


class TestRandomOracle(unittest.TestCase):
    def _run_random(self, make_view, oracle_fn, cols_out, seed, steps=30):
        rng = random.Random(seed)
        e = IVMEngine()
        e.create_table("t", ["id", "g", "x"], "id")
        state = {}  # id -> row
        def apply_ops(ops):
            e.apply_batch(ops)
            for op in ops:
                if op[0] == "insert":
                    state[op[2]["id"]] = dict(op[2])
                elif op[0] == "update":
                    state[op[2]] = {**state[op[2]], **op[3]}
                elif op[0] == "delete":
                    state.pop(op[2], None)
        # initial load
        for i in range(1, 9):
            row = {"id": i, "g": rng.choice(["a", "b", None]), "x": rng.choice([1, 2, 3, None])}
            state[i] = dict(row)
        e.apply_batch([("insert", "t", dict(r)) for r in state.values()])
        view, spec = make_view()
        e.create_view(view, spec)
        rows = list(state.values())
        assert_multiset_equal(self, e, view, cols_out, oracle_fn(rows))
        for _ in range(steps):
            ops = []
            for _ in range(1):
                action = rng.random()
                if action < 0.4 or not state:
                    nid = rng.randint(20, 40)
                    if nid in state:
                        continue
                    row = {"id": nid, "g": rng.choice(["a", "b", None]), "x": rng.choice([1, 2, 3, None])}
                    ops.append(("insert", "t", row))
                elif action < 0.7:
                    pk = rng.choice(list(state))
                    ops.append(("update", "t", pk, {"x": rng.choice([1, 2, 3, None])}))
                else:
                    pk = rng.choice(list(state))
                    ops.append(("delete", "t", pk))
            if not ops:
                continue
            apply_ops(ops)
            assert_multiset_equal(self, e, view, cols_out, oracle_fn(list(state.values())))
        return e

    def test_random_filter(self):
        self._run_random(
            lambda: ("v", {"op": "filter", "source": "t", "where": [("x", ">=", 2)]}),
            lambda rows: [r for r in rows if r["x"] is not None and r["x"] >= 2],
            ["id", "g", "x"], seed=1)

    def test_random_project(self):
        self._run_random(
            lambda: ("v", {"op": "project", "source": "t", "columns": {"id": "id", "y": ("add", "x", ("lit", 1)), "g2": ("coalesce", "g", ("lit", "z"))}}),
            lambda rows: [{"id": r["id"], "y": None if r["x"] is None else r["x"] + 1, "g2": r["g"] if r["g"] is not None else "z"} for r in rows],
            ["id", "y", "g2"], seed=2)

    def test_random_distinct(self):
        # distinct on full row is identity (pk unique); test via project->distinct chain instead
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        state = {1: {"id": 1, "x": 1}, 2: {"id": 2, "x": 1}, 3: {"id": 3, "x": 2}}
        e.apply_batch([("insert", "t", dict(r)) for r in state.values()])
        e.create_view("p", {"op": "project", "source": "t", "columns": {"x": "x"}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        self.assertEqual(len(e.query_view("d")), 2)
        e.apply_batch([("delete", "t", 2)])
        self.assertEqual(len(e.query_view("d")), 2)

    def _distinct_oracle(self, rows):
        seen = {}
        for r in rows:
            seen[sig(r, ["id", "g", "x"])] = r
        return list(seen.values())

    def test_random_aggregate(self):
        def oracle(rows):
            groups = {}
            for r in rows:
                groups.setdefault(r["g"], []).append(r)
            out = []
            for g, rs in groups.items():
                vals = [r["x"] for r in rs if r["x"] is not None]
                out.append({"g": g, "cnt": len(rs), "s": sum(vals) if vals else None, "mn": min(vals) if vals else None, "mx": max(vals) if vals else None})
            return out
        self._run_random(
            lambda: ("v", {"op": "aggregate", "source": "t", "group_by": ["g"], "aggs": {"cnt": ("COUNT", "*"), "s": ("SUM", "x"), "mn": ("MIN", "x"), "mx": ("MAX", "x")}}),
            oracle, ["g", "cnt", "s", "mn", "mx"], seed=4)

    def test_random_window(self):
        def oracle(rows):
            groups = {}
            for r in rows:
                groups.setdefault(r["g"], []).append(r)
            out = []
            for rs in groups.values():
                rs = sorted(rs, key=cmp_to_key(row_cmp_factory([("x", "ASC")], ["id", "g", "x"])))
                for i, r in enumerate(rs):
                    out.append({**r, "rn": i + 1, "rsum": sum(x for x in [q["x"] for q in rs[: i + 1]] if x is not None) if any(q["x"] is not None for q in rs[: i + 1]) else None})
            return out
        self._run_random(
            lambda: ("v", {"op": "window", "source": "t", "partition_by": ["g"], "order_by": [("x", "ASC")], "windows": {"rn": ("ROW_NUMBER", None), "rsum": ("RUNNING_SUM", "x")}}),
            oracle, ["id", "g", "x", "rn", "rsum"], seed=5)

    def test_random_topk(self):
        def oracle(rows):
            groups = {}
            for r in rows:
                groups.setdefault(r["g"], []).append(r)
            out = []
            for rs in groups.values():
                out.extend(sorted(rs, key=cmp_to_key(row_cmp_factory([("x", "DESC")], ["id", "g", "x"])))[:2])
            return out
        self._run_random(
            lambda: ("v", {"op": "top_k", "source": "t", "partition_by": ["g"], "order_by": [("x", "DESC")], "k": 2}),
            oracle, ["id", "g", "x"], seed=6)

    def test_random_join(self):
        rng = random.Random(7)
        e = IVMEngine()
        e.create_table("l", ["id", "k", "v"], "id")
        e.create_table("r", ["id", "k", "w"], "id")
        L, R = {}, {}
        for i in range(1, 7):
            row = {"id": i, "k": rng.choice([1, 2, None]), "v": i}
            L[i] = row
        for i in range(10, 16):
            row = {"id": i, "k": rng.choice([1, 2, None]), "w": i}
            R[i] = row
        e.apply_batch([("insert", "l", dict(r)) for r in L.values()])
        e.apply_batch([("insert", "r", dict(r)) for r in R.values()])
        for how in ("inner", "left", "semi", "anti"):
            e.create_view(f"j_{how}", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": how, "left_prefix": "l_", "right_prefix": "r_"})
            out_cols = ["l_id", "l_k", "l_v"] + ([] if how in ("semi", "anti") else ["r_id", "r_k", "r_w"])
            expected = []
            for lr in L.values():
                matches = [rr for rr in R.values() if lr["k"] is not None and rr["k"] is not None and lr["k"] == rr["k"]]
                if how == "inner":
                    expected += [{**{f"l_{c}": lr[c] for c in ("id", "k", "v")}, **{f"r_{c}": rr[c] for c in ("id", "k", "w")}} for rr in matches]
                elif how == "left":
                    if matches:
                        expected += [{**{f"l_{c}": lr[c] for c in ("id", "k", "v")}, **{f"r_{c}": rr[c] for c in ("id", "k", "w")}} for rr in matches]
                    else:
                        expected.append({**{f"l_{c}": lr[c] for c in ("id", "k", "v")}, "r_id": None, "r_k": None, "r_w": None})
                elif how == "semi" and matches:
                    expected.append({f"l_{c}": lr[c] for c in ("id", "k", "v")})
                elif how == "anti" and not matches:
                    expected.append({f"l_{c}": lr[c] for c in ("id", "k", "v")})
            assert_multiset_equal(self, e, f"j_{how}", out_cols, expected)
        # one mutation: delete a right row
        e.apply_batch([("delete", "r", 10)])
        del R[10]
        # inner should drop accordingly (re-check inner only, semi/anti may change)
        expected = []
        for lr in L.values():
            for rr in R.values():
                if lr["k"] is not None and rr["k"] is not None and lr["k"] == rr["k"]:
                    expected.append({**{f"l_{c}": lr[c] for c in ("id", "k", "v")}, **{f"r_{c}": rr[c] for c in ("id", "k", "w")}})
        assert_multiset_equal(self, e, "j_inner", ["l_id", "l_k", "l_v", "r_id", "r_k", "r_w"], expected)

    def test_random_union_and_recursive(self):
        e = IVMEngine()
        e.create_table("a", ["id", "x"], "id")
        e.create_table("b", ["id", "x"], "id")
        e.apply_batch([("insert", "a", {"id": 1, "x": 1}), ("insert", "b", {"id": 1, "x": 1})])
        e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        self.assertEqual(len(e.query_view("u")), 2)
        e.apply_batch([("delete", "a", 1)])
        self.assertEqual(len(e.query_view("u")), 1)
        # recursive chain A->B->C
        e2 = IVMEngine()
        e2.create_table("base", ["node"], "node")
        e2.create_table("edges", ["id", "src", "dst"], "id")
        e2.apply_batch([("insert", "base", {"node": "A"}), ("insert", "edges", {"id": 1, "src": "A", "dst": "B"}), ("insert", "edges", {"id": 2, "src": "B", "dst": "C"})])
        e2.create_view("reach", {"op": "recursive_union", "base": "base", "step_right": "edges", "on": [("node", "src")], "project": {"node": ("col", "step_dst")}})
        self.assertEqual({r["node"] for r in e2.query_view("reach")}, {"A", "B", "C"})
        e2.apply_batch([("delete", "edges", 1)])
        self.assertEqual({r["node"] for r in e2.query_view("reach")}, {"A"})


class TestPerformance(unittest.TestCase):
    def test_filter_project_distinct_and_minmax_scale(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x", "y"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i % 100, "y": i % 7}) for i in range(50000)])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">=", 50)]})
        e.create_view("p", {"op": "project", "source": "f", "columns": {"id": "id", "z": ("mul", "x", ("lit", 2))}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        e.create_view("agg", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {"mn": ("MIN", "x"), "mx": ("MAX", "x"), "cnt": ("COUNT", "*")}})
        start = time.time()
        for i in range(200):
            e.apply_batch([("delete", "t", i)])  # deletes include current MIN candidates
            e.apply_batch([("insert", "t", {"id": 100000 + i, "x": 42, "y": 1})])
        elapsed = time.time() - start
        self.assertLess(elapsed, 10.0)
        self.assertEqual(e.query_view("agg")[0]["cnt"], 50000)

    def test_join_scale(self):
        e = IVMEngine()
        e.create_table("l", ["id", "k", "v"], "id")
        e.create_table("r", ["id", "k", "w"], "id")
        e.apply_batch([("insert", "l", {"id": i, "k": i % 1000, "v": i}) for i in range(30000)])
        e.apply_batch([("insert", "r", {"id": i, "k": i % 1000, "w": i}) for i in range(30000)])
        e.create_view("j", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": "inner", "left_prefix": "l_", "right_prefix": "r_"})
        start = time.time()
        for i in range(100):
            e.apply_batch([("delete", "r", i)])
            e.apply_batch([("insert", "r", {"id": 90000 + i, "k": i % 1000, "w": i})])
        self.assertLess(time.time() - start, 10.0)

    def test_topk_delete_number_one(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(30000)])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("x", "DESC")], "k": 10})
        self.assertEqual({r["id"] for r in e.query_view("tk")}, set(range(29990, 30000)))
        start = time.time()
        for i in range(200):
            top = max(r["id"] for r in e.query_view("tk"))
            e.apply_batch([("delete", "t", top)])
        self.assertLess(time.time() - start, 10.0)
        self.assertEqual(len(e.query_view("tk")), 10)

    def test_window_and_recursive_scale(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "g": i % 500, "x": i}) for i in range(20000)])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["g"], "order_by": [("x", "ASC")], "windows": {"rn": ("ROW_NUMBER", None), "rs": ("RUNNING_SUM", "x")}})
        start = time.time()
        for i in range(100):
            e.apply_batch([("delete", "t", i)])
            e.apply_batch([("insert", "t", {"id": 50000 + i, "g": i % 500, "x": 99999})])
        self.assertLess(time.time() - start, 10.0)
        # recursive 2000-node chain
        e2 = IVMEngine()
        e2.create_table("base", ["node"], "node")
        e2.create_table("edges", ["id", "src", "dst"], "id")
        e2.apply_batch([("insert", "base", {"node": 0})])
        e2.apply_batch([("insert", "edges", {"id": i, "src": i, "dst": i + 1}) for i in range(2000)])
        e2.create_view("reach", {"op": "recursive_union", "base": "base", "step_right": "edges", "on": [("node", "src")], "project": {"node": ("col", "step_dst")}})
        self.assertEqual(len(e2.query_view("reach")), 2001)
        start = time.time()
        for i in range(50):
            e2.apply_batch([("delete", "edges", i)])
            e2.apply_batch([("insert", "edges", {"id": 10000 + i, "src": i, "dst": i + 1})])
        self.assertLess(time.time() - start, 10.0)
        self.assertEqual(len(e2.query_view("reach")), 2001)


if __name__ == "__main__":
    unittest.main()
