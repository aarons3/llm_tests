import copy
import functools
import random
import time
import unittest
from collections import Counter

from ivm_engine import (
    IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError,
)


def tc(v):
    if v is None:
        return (0,)
    if isinstance(v, bool):
        return (1, v)
    if isinstance(v, (int, float)):
        return (2, 0.0 if isinstance(v, float) and v == 0.0 else v)
    return (3, v)


def canon_row(vals):
    return tuple(tc(v) for v in vals)


def counter_of(engine, name):
    cols = engine.view_columns(name)
    return Counter(tuple(tc(d[c]) for c in cols) for d in engine.query_view(name))


def counter_of_rows(cols, rows):
    # rows: list of tuples in cols order
    return Counter(canon_row(r) for r in rows)


def assert_view(engine, name, expected_dicts, test):
    cols = engine.view_columns(name)
    exp = Counter(tuple(tc(d[c]) for c in cols) for d in expected_dicts)
    got = counter_of(engine, name)
    test.assertEqual(got, exp, f"{name}: got {got} expected {exp}")


# ---------------- Oracle (naive recomputation) ----------------

def o_value_equal(a, b):
    if a is None or b is None:
        return False
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    return type(a) == type(b) and a == b


def o_eval_pred(value, op, val):
    if op == "IS NULL":
        return value is None
    if op == "IS NOT NULL":
        return value is not None
    if value is None:
        return False
    if op == "IN":
        return any(o_value_equal(value, c) for c in val)
    if val is None:
        return False
    if op == "=":
        return o_value_equal(value, val)
    if op == "!=":
        return not o_value_equal(value, val)
    try:
        if op == "<":
            return value < val
        if op == "<=":
            return value <= val
        if op == ">":
            return value > val
        if op == ">=":
            return value >= val
    except Exception:
        return False
    return False


def o_eval_expr(expr, row_dict):
    if isinstance(expr, str):
        return row_dict[expr]
    op = expr[0]
    if op == "col":
        return row_dict[expr[1]]
    if op == "lit":
        return copy.deepcopy(expr[1])
    if op in ("add", "sub", "mul", "div"):
        a = o_eval_expr(expr[1], row_dict)
        b = o_eval_expr(expr[2], row_dict)
        if a is None or b is None:
            return None
        try:
            if op == "add":
                return a + b
            if op == "sub":
                return a - b
            if op == "mul":
                return a * b
            if b == 0:
                return None
            return float(a / b)
        except Exception:
            return None
    if op == "coalesce":
        for sub in expr[1:]:
            v = o_eval_expr(sub, row_dict)
            if v is not None:
                return v
        return None
    raise AssertionError(expr)


def cmp_rows(schema, order_by):
    order_idxs = [(schema.index(c), d.upper()) for c, d in order_by]
    used = {c for c, _ in order_by}
    tie_idxs = [i for i, c in enumerate(schema) if c not in used]

    def cmp(a, b):
        for idx, direction in order_idxs:
            av, bv = a[idx], b[idx]
            if av is None and bv is None:
                continue
            if av is None:
                return 1 if direction == "ASC" else -1
            if bv is None:
                return -1 if direction == "ASC" else 1
            if av < bv:
                return 1 if direction == "DESC" else -1
            if av > bv:
                return -1 if direction == "DESC" else 1
        for idx in tie_idxs:
            av, bv = a[idx], b[idx]
            if av is None and bv is None:
                continue
            if av is None:
                return 1
            if bv is None:
                return -1
            if av < bv:
                return -1
            if av > bv:
                return 1
        # deterministic final tie-break by canon
        if canon_row(a) < canon_row(b):
            return -1
        if canon_row(a) > canon_row(b):
            return 1
        return 0

    return cmp


class Oracle:
    def __init__(self):
        self.tables = {}  # name -> (cols, pk, {pk: tuple})
        self.view_specs = {}  # name -> spec
        self.view_schemas = {}

    def create_table(self, name, columns, pk):
        self.tables[name] = (list(columns), pk, {})

    def apply(self, ops):
        for op in ops:
            if op[0] == "insert":
                _, name, row = op
                cols, pk, rows = self.tables[name]
                rows[row[pk]] = tuple(row.get(c) for c in cols)
            elif op[0] == "update":
                _, name, pk_val, updates = op
                cols, pk, rows = self.tables[name]
                old = list(rows[pk_val])
                for k, v in updates.items():
                    old[cols.index(k)] = v
                rows[pk_val] = tuple(old)
            elif op[0] == "delete":
                _, name, pk_val = op
                self.tables[name][2].pop(pk_val)

    def source_bag(self, name, cache):
        """returns dict canon_row -> (mult, row)"""
        if name in self.tables:
            cols, pk, rows = self.tables[name]
            out = {}
            for r in rows.values():
                out[canon_row(r)] = (1, r)
            return out
        return self.compute_view(name, cache)

    def schema_of(self, name):
        if name in self.tables:
            return self.tables[name][0]
        return self.view_schemas[name]

    def compute_view(self, name, cache=None):
        if cache is None:
            cache = {}
        if name in cache:
            return cache[name]
        spec = self.view_specs[name]
        op = spec["op"]
        result = {}
        def add(row, mult):
            if mult == 0:
                return
            sig = canon_row(row)
            if sig in result:
                result[sig] = (result[sig][0] + mult, result[sig][1])
            else:
                result[sig] = (mult, row)
        if op == "filter":
            bag = self.source_bag(spec["source"], cache)
            cols = self.schema_of(spec["source"])
            for mult, row in bag.values():
                if all(o_eval_pred(row[cols.index(c)], o, v) for c, o, v in spec["where"]):
                    add(row, mult)
        elif op == "project":
            bag = self.source_bag(spec["source"], cache)
            cols = self.schema_of(spec["source"])
            for mult, row in bag.values():
                rd = dict(zip(cols, row))
                add(tuple(o_eval_expr(e, rd) for e in spec["columns"].values()), mult)
        elif op == "distinct":
            bag = self.source_bag(spec["source"], cache)
            for mult, row in bag.values():
                if mult >= 1:
                    add(row, 1)
        elif op == "join":
            lb = self.source_bag(spec["left"], cache)
            rb = self.source_bag(spec["right"], cache)
            lcols, rcols = self.schema_of(spec["left"]), self.schema_of(spec["right"])
            how = spec.get("how", "inner")
            for lmult, lrow in lb.values():
                matches = []
                for rmult, rrow in rb.values():
                    ok = True
                    for lc, rc in spec["on"]:
                        lv, rv = lrow[lcols.index(lc)], rrow[rcols.index(rc)]
                        if lv is None or rv is None or not o_value_equal(lv, rv):
                            ok = False
                            break
                    if ok:
                        matches.append((rmult, rrow))
                if how == "inner":
                    for rmult, rrow in matches:
                        add(lrow + rrow, lmult * rmult)
                elif how == "left":
                    if matches:
                        for rmult, rrow in matches:
                            add(lrow + rrow, lmult * rmult)
                    else:
                        add(lrow + (None,) * len(rcols), lmult)
                elif how == "semi":
                    if matches:
                        add(lrow, lmult)
                elif how == "anti":
                    if not matches:
                        add(lrow, lmult)
        elif op == "aggregate":
            bag = self.source_bag(spec["source"], cache)
            cols = self.schema_of(spec["source"])
            groups = {}
            for mult, row in bag.values():
                key = tuple(tc(row[cols.index(c)]) for c in spec["group_by"])
                groups.setdefault(key, []).append((row, mult))
            if not spec["group_by"]:
                groups.setdefault((), [])
            for key, items in groups.items():
                if spec["group_by"] and not items:
                    continue
                # representative group values from first item, or None handling
                if items:
                    gv = tuple(items[0][0][cols.index(c)] for c in spec["group_by"])
                else:
                    gv = ()
                out_vals = list(gv)
                for out_col, (func, col) in spec["aggs"].items():
                    if func.upper() == "COUNT" and col == "*":
                        out_vals.append(sum(m for _, m in items))
                    elif func.upper() == "COUNT":
                        out_vals.append(sum(m for r, m in items if r[cols.index(col)] is not None))
                    elif func.upper() == "SUM":
                        vals = [r[cols.index(col)] for r, m in items for _ in range(m) if r[cols.index(col)] is not None]
                        out_vals.append(sum(vals) if vals else None)
                    elif func.upper() == "AVG":
                        vals = [r[cols.index(col)] for r, m in items for _ in range(m) if r[cols.index(col)] is not None]
                        out_vals.append(sum(vals) / len(vals) if vals else None)
                    elif func.upper() == "MIN":
                        vals = [r[cols.index(col)] for r, m in items for _ in range(m) if r[cols.index(col)] is not None]
                        out_vals.append(min(vals) if vals else None)
                    elif func.upper() == "MAX":
                        vals = [r[cols.index(col)] for r, m in items for _ in range(m) if r[cols.index(col)] is not None]
                        out_vals.append(max(vals) if vals else None)
                out_row = tuple(out_vals)
                if spec.get("having"):
                    out_cols = spec["group_by"] + list(spec["aggs"].keys())
                    if all(o_eval_pred(out_row[out_cols.index(c)], o, v) for c, o, v in spec["having"]):
                        add(out_row, 1)
                else:
                    add(out_row, 1)
        elif op == "union_all":
            for s in spec["sources"]:
                for mult, row in self.source_bag(s, cache).values():
                    add(row, mult)
        elif op == "window":
            bag = self.source_bag(spec["source"], cache)
            cols = self.schema_of(spec["source"])
            parts = {}
            for mult, row in bag.values():
                k = tuple(tc(row[cols.index(c)]) for c in spec["partition_by"])
                parts.setdefault(k, []).extend([row] * mult)
            for rows in parts.values():
                rows.sort(key=functools.cmp_to_key(cmp_rows(cols, spec["order_by"])))
                for i, r in enumerate(rows):
                    vals = []
                    for out_col, (func, col) in spec["windows"].items():
                        if func.upper() == "ROW_NUMBER":
                            vals.append(i + 1)
                        elif func.upper() == "RANK":
                            # rank of peer group
                            rank = 1
                            for j in range(i):
                                if tuple(tc(rows[j][cols.index(c)]) for c, _ in spec["order_by"]) != tuple(tc(r[cols.index(c)]) for c, _ in spec["order_by"]):
                                    rank += 1
                            vals.append(rank)
                        elif func.upper() == "DENSE_RANK":
                            vals.append(len({tuple(tc(x[cols.index(c)]) for c, _ in spec["order_by"]) for x in rows[:i + 1]}))
                        elif func.upper() == "RUNNING_SUM":
                            vals_so_far = [x[cols.index(col)] for x in rows[:i + 1] if x[cols.index(col)] is not None]
                            vals.append(sum(vals_so_far) if vals_so_far else None)
                        elif func.upper() == "LAG":
                            vals.append(rows[i - 1][cols.index(col)] if i > 0 else None)
                        elif func.upper() == "LEAD":
                            vals.append(rows[i + 1][cols.index(col)] if i + 1 < len(rows) else None)
                    add(tuple(r) + tuple(vals), 1)
        elif op == "top_k":
            bag = self.source_bag(spec["source"], cache)
            cols = self.schema_of(spec["source"])
            parts = {}
            for mult, row in bag.values():
                k = tuple(tc(row[cols.index(c)]) for c in spec["partition_by"])
                parts.setdefault(k, []).extend([row] * mult)
            for rows in parts.values():
                rows.sort(key=functools.cmp_to_key(cmp_rows(cols, spec["order_by"])))
                for r in rows[:spec["k"]]:
                    add(r, 1)
        elif op == "recursive_union":
            base_bag = self.source_bag(spec["base"], cache)
            step_bag = self.source_bag(spec["step_right"], cache)
            base_cols, step_cols = self.schema_of(spec["base"]), self.schema_of(spec["step_right"])
            rec_prefix = spec.get("rec_prefix", "rec_")
            step_prefix = spec.get("step_prefix", "step_")
            R = {}
            queue = []
            for mult, row in base_bag.values():
                if canon_row(row) not in R:
                    R[canon_row(row)] = row
                    queue.append(row)
            while queue:
                r = queue.pop(0)
                for mult, s in step_bag.values():
                    if all(r[base_cols.index(rc)] is not None and s[step_cols.index(sc)] is not None
                           and o_value_equal(r[base_cols.index(rc)], s[step_cols.index(sc)]) for rc, sc in spec["on"]):
                        combined = {rec_prefix + c: v for c, v in zip(base_cols, r)}
                        combined.update({step_prefix + c: v for c, v in zip(step_cols, s)})
                        derived = tuple(o_eval_expr(e, combined) for e in spec["project"].values())
                        if canon_row(derived) not in R:
                            R[canon_row(derived)] = derived
                            queue.append(derived)
            for row in R.values():
                add(row, 1)
        else:
            raise AssertionError(op)
        cache[name] = result
        return result

    def expected_counter(self, name):
        bag = self.compute_view(name, {})
        return Counter({sig: mult for sig, (mult, row) in bag.items() if mult != 0})


class TestBasics(unittest.TestCase):
    def test_create_table_and_version(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        self.assertEqual(e.table_columns("t"), ["id", "x"])
        self.assertEqual(e.apply_batch([]), 1)
        self.assertEqual(e.apply_batch([("insert", "t", {"id": 1, "x": 5})]), 2)
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("", ["id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("u", [], "id")
        with self.assertRaises(SchemaError):
            e.create_table("u", ["id", "id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("u", ["id"], "missing")
        with self.assertRaises(SchemaError):
            e.table_columns("nope")

    def test_insert_defaults_and_errors(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x", "y"], "id")
        e.apply_batch([("insert", "t", {"id": 1})])
        e.create_view("all", {"op": "distinct", "source": "t"})
        assert_view(e, "all", [{"id": 1, "x": None, "y": None}], self)
        with self.assertRaises(SchemaError):
            e.apply_batch([("insert", "t", {"id": 2, "zz": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"x": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": None})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 1, "x": 9})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("bogus", "t", 1)])

    def test_update_delete(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 99, {"x": 2})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("delete", "t", 99)])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 1, {"id": 2})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("update", "t", 1, {"zz": 1})])
        # updating pk to same value is allowed
        e.apply_batch([("update", "t", 1, {"id": 1, "x": 42})])
        e.create_view("all", {"op": "distinct", "source": "t"})
        assert_view(e, "all", [{"id": 1, "x": 42}], self)

    def test_atomic_rollback(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 1})])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
        events = []
        e.subscribe("f", lambda n, d: events.append((n, d)))
        v = e.apply_batch([("insert", "t", {"id": 2, "x": 2})])
        self.assertEqual(len(events), 1)
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 3, "x": 3}), ("delete", "t", 99)])
        self.assertEqual(len(events), 1)  # no notification
        assert_view(e, "f", [{"id": 1, "x": 1}, {"id": 2, "x": 2}], self)
        # version unchanged by failed batch: next successful returns v+1
        self.assertEqual(e.apply_batch([]), v + 1)

    def test_intra_batch_net_zero(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
        events = []
        e.subscribe("f", lambda n, d: events.append(d))
        e.apply_batch([("insert", "t", {"id": 1, "x": 5}), ("update", "t", 1, {"x": 6}), ("delete", "t", 1)])
        self.assertEqual(events, [])
        self.assertEqual(e.query_view("f"), [])

    def test_defensive_copying(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        row = {"id": 1, "x": 5}
        e.apply_batch([("insert", "t", row)])
        row["x"] = 999
        e.create_view("all", {"op": "distinct", "source": "t"})
        assert_view(e, "all", [{"id": 1, "x": 5}], self)
        got = e.query_view("all")
        got[0]["x"] = 12345
        assert_view(e, "all", [{"id": 1, "x": 5}], self)


class TestFilterProjectDistinct(unittest.TestCase):
    def test_filter_null_semantics(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": None}), ("insert", "t", {"id": 2, "x": 5}), ("insert", "t", {"id": 3, "x": 10})])
        e.create_view("ne", {"op": "filter", "source": "t", "where": [("x", "!=", 5)]})
        assert_view(e, "ne", [{"id": 3, "x": 10}], self)
        e.create_view("isnull", {"op": "filter", "source": "t", "where": [("x", "IS NULL", None)]})
        assert_view(e, "isnull", [{"id": 1, "x": None}], self)
        e.create_view("inn", {"op": "filter", "source": "t", "where": [("x", "IN", [5, 10])]})
        assert_view(e, "inn", [{"id": 2, "x": 5}, {"id": 3, "x": 10}], self)
        e.create_view("eqnone", {"op": "filter", "source": "t", "where": [("x", "=", None)]})
        self.assertEqual(e.query_view("eqnone"), [])
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "filter", "source": "t", "where": [("x", "~~", 1)]})
        with self.assertRaises(SchemaError):
            e.create_view("bad2", {"op": "filter", "source": "t", "where": [("x", "IN", 42)]})

    def test_type_safe_equality(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": True}), ("insert", "t", {"id": 2, "x": 1}), ("insert", "t", {"id": 3, "x": 1.0})])
        e.create_view("eq1", {"op": "filter", "source": "t", "where": [("x", "=", 1)]})
        assert_view(e, "eq1", [{"id": 2, "x": 1}, {"id": 3, "x": 1.0}], self)

    def test_project_expressions(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x", "y"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 10, "y": 2}), ("insert", "t", {"id": 2, "x": 20, "y": None}), ("insert", "t", {"id": 3, "x": 8, "y": 0})])
        e.create_view("p", {"op": "project", "source": "t", "columns": {
            "id": "id", "dbl": ("mul", ("col", "x"), ("lit", 2)),
            "s": ("add", ("col", "x"), ("col", "y")),
            "c": ("coalesce", ("col", "y"), ("lit", 99)),
            "d": ("div", ("col", "x"), ("col", "y")),
        }})
        assert_view(e, "p", [
            {"id": 1, "dbl": 20, "s": 12, "c": 2, "d": 5.0},
            {"id": 2, "dbl": 40, "s": None, "c": 99, "d": None},
            {"id": 3, "dbl": 16, "s": 8, "c": 0, "d": None},
        ], self)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "project", "source": "t", "columns": {"z": ("col", "nope")}})

    def test_distinct_collapse_and_revival(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 7}), ("insert", "t", {"id": 2, "x": 7})])
        e.create_view("px", {"op": "project", "source": "t", "columns": {"x": ("col", "x")}})
        e.create_view("dx", {"op": "distinct", "source": "px"})
        assert_view(e, "dx", [{"x": 7}], self)
        e.apply_batch([("delete", "t", 1)])
        assert_view(e, "dx", [{"x": 7}], self)
        e.apply_batch([("delete", "t", 2)])
        self.assertEqual(e.query_view("dx"), [])


class TestJoins(unittest.TestCase):
    def setUp(self):
        self.e = IVMEngine()
        self.e.create_table("L", ["id", "k", "v"], "id")
        self.e.create_table("R", ["id", "k", "w"], "id")
        self.e.apply_batch([
            ("insert", "L", {"id": 1, "k": 10, "v": "a"}),
            ("insert", "L", {"id": 2, "k": 20, "v": "b"}),
            ("insert", "L", {"id": 3, "k": None, "v": "c"}),
            ("insert", "R", {"id": 1, "k": 10, "w": "x"}),
            ("insert", "R", {"id": 2, "k": 30, "w": "y"}),
        ])

    def test_all_join_types(self):
        e = self.e
        for how, expected in [
            ("inner", [{"l_id": 1, "l_k": 10, "l_v": "a", "r_id": 1, "r_k": 10, "r_w": "x"}]),
            ("left", [{"l_id": 1, "l_k": 10, "l_v": "a", "r_id": 1, "r_k": 10, "r_w": "x"},
                      {"l_id": 2, "l_k": 20, "l_v": "b", "r_id": None, "r_k": None, "r_w": None},
                      {"l_id": 3, "l_k": None, "l_v": "c", "r_id": None, "r_k": None, "r_w": None}]),
            ("semi", [{"l_id": 1, "l_k": 10, "l_v": "a"}]),
            ("anti", [{"l_id": 2, "l_k": 20, "l_v": "b"}, {"l_id": 3, "l_k": None, "l_v": "c"}]),
        ]:
            e.create_view(f"j_{how}", {"op": "join", "left": "L", "right": "R", "on": [("k", "k")],
                                       "how": how, "left_prefix": "l_", "right_prefix": "r_"})
            assert_view(e, f"j_{how}", expected, self)

    def test_left_padding_flip_and_semi_anti_flip(self):
        e = self.e
        e.create_view("lj", {"op": "join", "left": "L", "right": "R", "on": [("k", "k")], "how": "left",
                             "left_prefix": "l_", "right_prefix": "r_"})
        e.create_view("semi", {"op": "join", "left": "L", "right": "R", "on": [("k", "k")], "how": "semi", "left_prefix": "l_"})
        e.apply_batch([("delete", "R", 1)])
        assert_view(e, "lj", [
            {"l_id": 1, "l_k": 10, "l_v": "a", "r_id": None, "r_k": None, "r_w": None},
            {"l_id": 2, "l_k": 20, "l_v": "b", "r_id": None, "r_k": None, "r_w": None},
            {"l_id": 3, "l_k": None, "l_v": "c", "r_id": None, "r_k": None, "r_w": None},
        ], self)
        self.assertEqual(e.query_view("semi"), [])
        e.apply_batch([("insert", "R", {"id": 5, "k": 20, "w": "z"})])
        assert_view(e, "semi", [{"l_id": 2, "l_k": 20, "l_v": "b"}], self)

    def test_join_multiplicity_and_both_sides_batch(self):
        e = self.e
        e.create_view("j", {"op": "join", "left": "L", "right": "R", "on": [("k", "k")],
                            "left_prefix": "l_", "right_prefix": "r_"})
        e.apply_batch([("insert", "L", {"id": 4, "k": 10, "v": "d"}), ("insert", "R", {"id": 3, "k": 10, "w": "q"})])
        self.assertEqual(len(e.query_view("j")), 4)  # 2 L x 2 R
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "join", "left": "L", "right": "R", "on": [("k", "k")]})

    def test_self_join(self):
        e = IVMEngine()
        e.create_table("t", ["id", "k"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "k": 10}), ("insert", "t", {"id": 2, "k": 10}), ("insert", "t", {"id": 3, "k": 20})])
        e.create_view("sj", {"op": "join", "left": "t", "right": "t", "on": [("k", "k")], "left_prefix": "l_", "right_prefix": "r_"})
        self.assertEqual(len(e.query_view("sj")), 5)
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(len(e.query_view("sj")), 2)


class TestAggregateUnion(unittest.TestCase):
    def test_grouped_and_global_and_having(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "g": None, "x": 10}), ("insert", "t", {"id": 2, "g": None, "x": 20}), ("insert", "t", {"id": 3, "g": "a", "x": 5})])
        e.create_view("a", {"op": "aggregate", "source": "t", "group_by": ["g"],
                            "aggs": {"cnt": ("COUNT", "*"), "c2": ("COUNT", "x"), "s": ("SUM", "x"), "avg": ("AVG", "x"), "mn": ("MIN", "x"), "mx": ("MAX", "x")}})
        assert_view(e, "a", [
            {"g": None, "cnt": 2, "c2": 2, "s": 30, "avg": 15.0, "mn": 10, "mx": 20},
            {"g": "a", "cnt": 1, "c2": 1, "s": 5, "avg": 5.0, "mn": 5, "mx": 5},
        ], self)
        e.create_view("h", {"op": "aggregate", "source": "t", "group_by": ["g"], "aggs": {"cnt": ("COUNT", "*")}, "having": [("cnt", ">=", 2)]})
        assert_view(e, "h", [{"g": None, "cnt": 2}], self)
        e.apply_batch([("insert", "t", {"id": 4, "g": "a", "x": 7})])
        assert_view(e, "h", [{"g": None, "cnt": 2}, {"g": "a", "cnt": 2}], self)
        e.apply_batch([("delete", "t", 1), ("delete", "t", 2)])
        # None group is gone; group 'a' still has cnt 2
        assert_view(e, "h", [{"g": "a", "cnt": 2}], self)

    def test_global_empty(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.create_view("g", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {"cnt": ("COUNT", "*"), "s": ("SUM", "x"), "mn": ("MIN", "x")}})
        assert_view(e, "g", [{"cnt": 0, "s": None, "mn": None}], self)
        e.apply_batch([("insert", "t", {"id": 1, "x": 7})])
        assert_view(e, "g", [{"cnt": 1, "s": 7, "mn": 7}], self)
        e.apply_batch([("delete", "t", 1)])
        assert_view(e, "g", [{"cnt": 0, "s": None, "mn": None}], self)

    def test_min_max_extreme_deletion(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(10)])
        e.create_view("g", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {"mn": ("MIN", "x"), "mx": ("MAX", "x")}})
        e.apply_batch([("delete", "t", 0)])
        assert_view(e, "g", [{"mn": 1, "mx": 9}], self)
        e.apply_batch([("delete", "t", 9)])
        assert_view(e, "g", [{"mn": 1, "mx": 8}], self)

    def test_union_all(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 5}), ("insert", "t", {"id": 2, "x": 20})])
        e.create_view("f1", {"op": "filter", "source": "t", "where": [("x", ">=", 0)]})
        e.create_view("f2", {"op": "filter", "source": "t", "where": [("x", ">=", 10)]})
        e.create_view("u", {"op": "union_all", "sources": ["f1", "f2"]})
        got = counter_of(e, "u")
        self.assertEqual(got[((2, 1), (2, 5))], 1)
        self.assertEqual(got[((2, 2), (2, 20))], 2)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "union_all", "sources": ["f1"]})
        e.create_view("px", {"op": "project", "source": "t", "columns": {"x": ("col", "x")}})
        with self.assertRaises(SchemaError):
            e.create_view("bad2", {"op": "union_all", "sources": ["f1", "px"]})


class TestWindowTopK(unittest.TestCase):
    def test_window_ranks_running_lag_lead(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "p": "a", "x": x}) for i, x in enumerate([10, 10, 20, 30], 1)])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"], "order_by": [("x", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None), "rk": ("RANK", None), "dr": ("DENSE_RANK", None),
                                        "rs": ("RUNNING_SUM", "x"), "lag": ("LAG", "x"), "lead": ("LEAD", "x")}})
        assert_view(e, "w", [
            {"id": 1, "p": "a", "x": 10, "rn": 1, "rk": 1, "dr": 1, "rs": 10, "lag": None, "lead": 10},
            {"id": 2, "p": "a", "x": 10, "rn": 2, "rk": 1, "dr": 1, "rs": 20, "lag": 10, "lead": 20},
            {"id": 3, "p": "a", "x": 20, "rn": 3, "rk": 3, "dr": 2, "rs": 40, "lag": 10, "lead": 30},
            {"id": 4, "p": "a", "x": 30, "rn": 4, "rk": 4, "dr": 3, "rs": 70, "lag": 20, "lead": None},
        ], self)
        e.apply_batch([("delete", "t", 1)])
        # remaining: 10(id2),20,30
        assert_view(e, "w", [
            {"id": 2, "p": "a", "x": 10, "rn": 1, "rk": 1, "dr": 1, "rs": 10, "lag": None, "lead": 20},
            {"id": 3, "p": "a", "x": 20, "rn": 2, "rk": 2, "dr": 2, "rs": 30, "lag": 10, "lead": 30},
            {"id": 4, "p": "a", "x": 30, "rn": 3, "rk": 3, "dr": 3, "rs": 60, "lag": 20, "lead": None},
        ], self)

    def test_window_partition_isolation(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "p": "a", "x": 1}), ("insert", "t", {"id": 2, "p": "b", "x": 2})])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"], "order_by": [("x", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None)}})
        events = []
        e.subscribe("w", lambda n, d: events.append(d))
        e.apply_batch([("insert", "t", {"id": 3, "p": "b", "x": 3})])
        # only partition b changes
        self.assertEqual(len(events), 1)
        self.assertTrue(all(d["p"] == "b" for _, d in events[0]))

    def test_top_k_promotion(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(1, 21)])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("x", "DESC")], "k": 3})
        assert_view(e, "tk", [{"id": 20, "x": 20}, {"id": 19, "x": 19}, {"id": 18, "x": 18}], self)
        e.apply_batch([("delete", "t", 20)])  # #1 deleted -> 17 promoted
        assert_view(e, "tk", [{"id": 19, "x": 19}, {"id": 18, "x": 18}, {"id": 17, "x": 17}], self)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("x", "ASC")], "k": -1})
        with self.assertRaises(SchemaError):
            e.create_view("bad2", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("x", "ASC")], "k": 1.5})

    def test_query_ordering_and_limit(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": None}), ("insert", "t", {"id": 2, "x": 5}), ("insert", "t", {"id": 3, "x": 1})])
        e.create_view("all", {"op": "distinct", "source": "t"})
        self.assertEqual([d["id"] for d in e.query_view("all", order_by=[("x", "ASC")])], [3, 2, 1])  # None last ASC
        self.assertEqual([d["id"] for d in e.query_view("all", order_by=[("x", "DESC")])], [1, 2, 3])  # None first DESC
        self.assertEqual(len(e.query_view("all", limit=2)), 2)
        with self.assertRaises(SchemaError):
            e.query_view("all", limit=-1)
        with self.assertRaises(SchemaError):
            e.query_view("all", order_by=[("nope", "ASC")])
        with self.assertRaises(SchemaError):
            e.query_view("unknown")


class TestRecursive(unittest.TestCase):
    def make_engine(self):
        e = IVMEngine()
        e.create_table("base", ["node"], "node")
        e.create_table("edges", ["eid", "frm", "to"], "eid")
        return e

    def test_cycle_delete_base_retracts_all(self):
        e = self.make_engine()
        e.apply_batch([("insert", "base", {"node": "A"}), ("insert", "edges", {"eid": 1, "frm": "A", "to": "B"}),
                       ("insert", "edges", {"eid": 2, "frm": "B", "to": "A"}), ("insert", "edges", {"eid": 3, "frm": "B", "to": "C"})])
        e.create_view("reach", {"op": "recursive_union", "base": "base", "step_right": "edges",
                                "on": [("node", "frm")], "project": {"node": ("col", "step_to")}})
        assert_view(e, "reach", [{"node": n} for n in ["A", "B", "C"]], self)
        e.apply_batch([("delete", "base", "A")])
        self.assertEqual(e.query_view("reach"), [])
        e.apply_batch([("insert", "base", {"node": "A"})])
        assert_view(e, "reach", [{"node": n} for n in ["A", "B", "C"]], self)

    def test_alternate_path_keeps_node(self):
        e = self.make_engine()
        e.apply_batch([("insert", "base", {"node": "A"}), ("insert", "base", {"node": "B"}),
                       ("insert", "edges", {"eid": 1, "frm": "A", "to": "B"}), ("insert", "edges", {"eid": 2, "frm": "B", "to": "C"})])
        e.create_view("reach", {"op": "recursive_union", "base": "base", "step_right": "edges",
                                "on": [("node", "frm")], "project": {"node": ("col", "step_to")}})
        e.apply_batch([("delete", "base", "A")])
        assert_view(e, "reach", [{"node": n} for n in ["B", "C"]], self)
        # delete edge A->B shouldn't matter; delete B->C retracts C
        e.apply_batch([("delete", "edges", 2)])
        assert_view(e, "reach", [{"node": "B"}], self)

    def test_self_loop_and_edge_deletion(self):
        e = self.make_engine()
        e.apply_batch([("insert", "base", {"node": "A"}), ("insert", "edges", {"eid": 1, "frm": "A", "to": "A"})])
        e.create_view("reach", {"op": "recursive_union", "base": "base", "step_right": "edges",
                                "on": [("node", "frm")], "project": {"node": ("col", "step_to")}})
        assert_view(e, "reach", [{"node": "A"}], self)
        e.apply_batch([("insert", "edges", {"eid": 2, "frm": "A", "to": "B"})])
        assert_view(e, "reach", [{"node": n} for n in ["A", "B"]], self)
        e.apply_batch([("delete", "edges", 2)])
        assert_view(e, "reach", [{"node": "A"}], self)

    def test_recursive_schema_validation(self):
        e = self.make_engine()
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "recursive_union", "base": "base", "step_right": "edges",
                                  "on": [("node", "frm")], "project": {"wrong": ("col", "step_to")}})


class TestSubscriptionsDrop(unittest.TestCase):
    def test_diamond_coalesced_notifications(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.create_view("a", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
        e.create_view("b", {"op": "filter", "source": "t", "where": [("x", ">", 10)]})
        e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        order = []
        e.subscribe("a", lambda n, d: order.append((n, d)))
        e.subscribe("b", lambda n, d: order.append((n, d)))
        e.subscribe("u", lambda n, d: order.append((n, d)))
        e.apply_batch([("insert", "t", {"id": 1, "x": 20})])
        self.assertEqual([n for n, _ in order], ["a", "b", "u"])
        # u coalesced: weight 2, single entry
        self.assertEqual(order[2][1], [(2, {"id": 1, "x": 20})])
        # no notification when delta empty
        order.clear()
        e.apply_batch([("insert", "t", {"id": 2, "x": -1})])
        self.assertEqual(order, [])

    def test_unsubscribe_and_drop(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
        sid = e.subscribe("f", lambda n, d: None)
        e.unsubscribe(sid)
        with self.assertRaises(KeyError):
            e.unsubscribe(sid)
        e.create_view("g", {"op": "filter", "source": "f", "where": [("x", ">", 10)]})
        with self.assertRaises(DependencyError):
            e.drop_view("f")
        with self.assertRaises(SchemaError):
            e.drop_view("unknown")
        e.drop_view("g")
        e.drop_view("f")
        with self.assertRaises(SchemaError):
            e.view_columns("f")


class TestCreateAfterDataAndChains(unittest.TestCase):
    def test_views_created_after_data(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "p": "a", "x": i * 10}) for i in range(1, 6)])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"], "order_by": [("x", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None)}})
        self.assertEqual([d["rn"] for d in e.query_view("w", order_by=[("rn", "ASC")])], [1, 2, 3, 4, 5])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("x", "DESC")], "k": 2})
        assert_view(e, "tk", [{"id": 5, "p": "a", "x": 50}, {"id": 4, "p": "a", "x": 40}], self)
        e.create_view("g", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {"mx": ("MAX", "x"), "cnt": ("COUNT", "*")}})
        assert_view(e, "g", [{"mx": 50, "cnt": 5}], self)

    def test_three_way_join(self):
        e = IVMEngine()
        for n in ("A", "B", "C"):
            e.create_table(n, ["id", "k"], "id")
        e.apply_batch([("insert", "A", {"id": 1, "k": 10}), ("insert", "B", {"id": 1, "k": 10}),
                       ("insert", "C", {"id": 1, "k": 10}), ("insert", "C", {"id": 2, "k": 20})])
        e.create_view("ab", {"op": "join", "left": "A", "right": "B", "on": [("k", "k")], "left_prefix": "a_", "right_prefix": "b_"})
        e.create_view("abc", {"op": "join", "left": "ab", "right": "C", "on": [("a_k", "k")], "left_prefix": "", "right_prefix": "c_"})
        assert_view(e, "abc", [{"a_id": 1, "a_k": 10, "b_id": 1, "b_k": 10, "c_id": 1, "c_k": 10}], self)

    def test_window_over_duplicate_multiplicity(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": 10}) for i in range(1, 4)])
        e.create_view("px", {"op": "project", "source": "t", "columns": {"x": ("col", "x")}})
        e.create_view("w", {"op": "window", "source": "px", "partition_by": [], "order_by": [("x", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None), "rk": ("RANK", None)}})
        self.assertEqual(sorted(d["rn"] for d in e.query_view("w")), [1, 2, 3])
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(sorted(d["rn"] for d in e.query_view("w")), [1, 2])

    def test_subscriber_dict_mutation_does_not_corrupt(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
        e.subscribe("f", lambda n, d: d[0][1].update({"x": 999}))
        e.apply_batch([("insert", "t", {"id": 1, "x": 5})])
        assert_view(e, "f", [{"id": 1, "x": 5}], self)


class TestRandomOracle(unittest.TestCase):
    def test_randomized_differential_all_operators(self):
        rng = random.Random(12345)
        engine = IVMEngine()
        oracle = Oracle()
        tables = [
            ("t1", ["id", "a", "grp"], "id"),
            ("t2", ["id", "a", "c"], "id"),
            ("base", ["node"], "node"),
            ("edges", ["eid", "frm", "to"], "eid"),
        ]
        for name, cols, pk in tables:
            engine.create_table(name, cols, pk)
            oracle.create_table(name, cols, pk)

        specs = {
            "f1": {"op": "filter", "source": "t1", "where": [("a", ">=", 2)]},
            "p1": {"op": "project", "source": "t1", "columns": {"id": ("col", "id"), "a2": ("mul", ("col", "a"), ("lit", 2)), "grp": ("col", "grp")}},
            "pa": {"op": "project", "source": "t1", "columns": {"a": ("col", "a")}},
            "da": {"op": "distinct", "source": "pa"},
            "jin": {"op": "join", "left": "t1", "right": "t2", "on": [("a", "a")], "how": "inner", "left_prefix": "l_", "right_prefix": "r_"},
            "jleft": {"op": "join", "left": "t1", "right": "t2", "on": [("a", "a")], "how": "left", "left_prefix": "l_", "right_prefix": "r_"},
            "jsemi": {"op": "join", "left": "t1", "right": "t2", "on": [("a", "a")], "how": "semi", "left_prefix": "l_"},
            "janti": {"op": "join", "left": "t1", "right": "t2", "on": [("a", "a")], "how": "anti", "left_prefix": "l_"},
            "agg_g": {"op": "aggregate", "source": "t1", "group_by": ["grp"], "aggs": {"cnt": ("COUNT", "*"), "s": ("SUM", "a"), "mn": ("MIN", "a"), "mx": ("MAX", "a"), "av": ("AVG", "a")}},
            "agg_all": {"op": "aggregate", "source": "t2", "group_by": [], "aggs": {"cnt": ("COUNT", "*"), "s": ("SUM", "c"), "mn": ("MIN", "c")}},
            "f2": {"op": "filter", "source": "t1", "where": [("a", ">=", 0)]},
            "u1": {"op": "union_all", "sources": ["f1", "f2"]},
            "win": {"op": "window", "source": "t1", "partition_by": ["grp"], "order_by": [("a", "ASC")],
                    "windows": {"rn": ("ROW_NUMBER", None), "rk": ("RANK", None), "rs": ("RUNNING_SUM", "a"), "lag": ("LAG", "a")}},
            "tk": {"op": "top_k", "source": "t1", "partition_by": ["grp"], "order_by": [("a", "DESC")], "k": 2},
            "reach": {"op": "recursive_union", "base": "base", "step_right": "edges", "on": [("node", "frm")],
                      "project": {"node": ("col", "step_to")}},
            "chain_f": {"op": "filter", "source": "p1", "where": [("a2", ">=", 4)]},
            "chain_agg": {"op": "aggregate", "source": "jin", "group_by": ["l_grp"], "aggs": {"cnt": ("COUNT", "*"), "s": ("SUM", "l_a")}},
        }
        # oracle schema inference for views: compute from spec order (simplified: use engine after creation)
        for name, spec in specs.items():
            engine.create_view(name, copy.deepcopy(spec))
            oracle.view_specs[name] = copy.deepcopy(spec)
        for name in specs:
            oracle.view_schemas[name] = engine.view_columns(name)

        # initial data
        ops = []
        for i in range(1, 13):
            ops.append(("insert", "t1", {"id": i, "a": rng.choice([0, 1, 2, 3, 4, 5, None]), "grp": rng.choice(["x", "y", None])}))
            ops.append(("insert", "t2", {"id": i, "a": rng.choice([0, 1, 2, 3, 4, 5, None]), "c": rng.choice([0, 1, 2, 3, None])}))
        for n in [0, 1, 2]:
            ops.append(("insert", "base", {"node": n}))
        for eid, (frm, to) in enumerate([(0, 1), (1, 2), (2, 0), (1, 3), (3, 2)], 1):
            ops.append(("insert", "edges", {"eid": eid, "frm": frm, "to": to}))
        engine.apply_batch(ops)
        oracle.apply(ops)
        for name in specs:
            self.assertEqual(counter_of(engine, name), oracle.expected_counter(name), f"initial {name}")

        next_t1 = 100
        next_t2 = 100
        next_eid = 100
        for step in range(120):
            kind = rng.choice(["t1_ins", "t1_del", "t1_upd", "t2_ins", "t2_del", "t2_upd", "base", "edge"])
            op = None
            if kind == "t1_ins":
                next_t1 += 1
                op = ("insert", "t1", {"id": next_t1, "a": rng.choice([0, 1, 2, 3, 4, 5, None]), "grp": rng.choice(["x", "y", None])})
            elif kind == "t2_ins":
                next_t2 += 1
                op = ("insert", "t2", {"id": next_t2, "a": rng.choice([0, 1, 2, 3, 4, 5, None]), "c": rng.choice([0, 1, 2, 3, None])})
            elif kind in ("t1_del", "t1_upd"):
                rows = oracle.tables["t1"][2]
                if not rows:
                    continue
                pk = rng.choice(list(rows))
                if kind == "t1_del":
                    op = ("delete", "t1", pk)
                else:
                    op = ("update", "t1", pk, {"a": rng.choice([0, 1, 2, 3, 4, 5, None]), "grp": rng.choice(["x", "y", None])})
            elif kind in ("t2_del", "t2_upd"):
                rows = oracle.tables["t2"][2]
                if not rows:
                    continue
                pk = rng.choice(list(rows))
                if kind == "t2_del":
                    op = ("delete", "t2", pk)
                else:
                    op = ("update", "t2", pk, {"a": rng.choice([0, 1, 2, 3, 4, 5, None]), "c": rng.choice([0, 1, 2, 3, None])})
            elif kind == "base":
                nodes = oracle.tables["base"][2]
                if nodes and rng.random() < 0.5:
                    op = ("delete", "base", rng.choice(list(nodes)))
                else:
                    cand = [n for n in range(6) if n not in nodes]
                    if not cand:
                        continue
                    op = ("insert", "base", {"node": rng.choice(cand)})
            elif kind == "edge":
                erows = oracle.tables["edges"][2]
                if erows and rng.random() < 0.5:
                    op = ("delete", "edges", rng.choice(list(erows)))
                else:
                    next_eid += 1
                    op = ("insert", "edges", {"eid": next_eid, "frm": rng.randrange(6), "to": rng.randrange(6)})
            if op is None:
                continue
            engine.apply_batch([op])
            oracle.apply([op])
            for name in specs:
                self.assertEqual(counter_of(engine, name), oracle.expected_counter(name),
                                 f"step {step} op {op} view {name}")


class TestPerformance(unittest.TestCase):
    def test_perf_filter_project_distinct_50k(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x", "y"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i % 100, "y": i}) for i in range(50000)])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">=", 50)]})
        e.create_view("p", {"op": "project", "source": "f", "columns": {"x": ("col", "x")}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        t0 = time.time()
        for i in range(200):
            e.apply_batch([("delete", "t", i)])
        self.assertLess(time.time() - t0, 5.0)
        self.assertEqual(len(e.query_view("d")), 50)

    def test_perf_global_min_max_deletions(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(50000)])
        e.create_view("g", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {"mn": ("MIN", "x"), "mx": ("MAX", "x")}})
        t0 = time.time()
        for i in range(200):
            e.apply_batch([("delete", "t", i)])
        self.assertLess(time.time() - t0, 5.0)
        assert_view(e, "g", [{"mn": 200, "mx": 49999}], self)

    def test_perf_join_30k(self):
        e = IVMEngine()
        e.create_table("L", ["id", "k"], "id")
        e.create_table("R", ["id", "k"], "id")
        e.apply_batch([("insert", "L", {"id": i, "k": i}) for i in range(30000)] +
                      [("insert", "R", {"id": i, "k": i}) for i in range(30000)])
        e.create_view("j", {"op": "join", "left": "L", "right": "R", "on": [("k", "k")], "left_prefix": "l_", "right_prefix": "r_"})
        t0 = time.time()
        for i in range(200):
            e.apply_batch([("delete", "L", i)])
        self.assertLess(time.time() - t0, 5.0)
        self.assertEqual(len(e.query_view("j")), 29800)

    def test_perf_topk_deleting_number_one(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(30000)])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("x", "DESC")], "k": 10})
        t0 = time.time()
        for i in range(29999, 29899, -1):
            e.apply_batch([("delete", "t", i)])
        self.assertLess(time.time() - t0, 5.0)
        self.assertEqual(len(e.query_view("tk")), 10)
        self.assertEqual(max(d["x"] for d in e.query_view("tk")), 29899)

    def test_perf_window_partitions(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "p": i % 500, "x": i}) for i in range(20000)])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"], "order_by": [("x", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None), "rs": ("RUNNING_SUM", "x")}})
        t0 = time.time()
        for i in range(200):
            e.apply_batch([("delete", "t", i)])
        self.assertLess(time.time() - t0, 5.0)

    def test_perf_recursive_2000(self):
        e = IVMEngine()
        e.create_table("base", ["node"], "node")
        e.create_table("edges", ["eid", "frm", "to"], "eid")
        e.apply_batch([("insert", "base", {"node": 0})] +
                      [("insert", "edges", {"eid": i, "frm": i, "to": i + 1}) for i in range(1999)])
        e.create_view("reach", {"op": "recursive_union", "base": "base", "step_right": "edges",
                                "on": [("node", "frm")], "project": {"node": ("col", "step_to")}})
        self.assertEqual(len(e.query_view("reach")), 2000)
        t0 = time.time()
        for i in range(100):
            e.apply_batch([("delete", "edges", i)])
        self.assertLess(time.time() - t0, 5.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
