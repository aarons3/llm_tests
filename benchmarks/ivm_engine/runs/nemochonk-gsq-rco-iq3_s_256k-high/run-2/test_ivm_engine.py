"""Standard-library verification suite for ivm_engine.py."""

import random
import time
import unittest
from collections import Counter
from functools import cmp_to_key

from ivm_engine import (
    IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError,
)


def value_key(value):
    if value is None:
        return (0,)
    if isinstance(value, bool):
        return (1, value)
    if isinstance(value, (int, float)):
        return (2, value)
    return (3, value)


def row_key(row, columns):
    return tuple(value_key(row.get(c)) for c in columns)


def bag(rows, columns):
    return Counter(row_key(row, columns) for row in rows)


def assert_bag(test, engine, view, expected, columns):
    test.assertEqual(bag(engine.query_view(view), columns), bag(expected, columns))


def compare_values(a, b, direction="ASC"):
    if a is None or b is None:
        if a is None and b is None:
            return 0
        if a is None:
            return 1 if direction == "ASC" else -1
        return -1 if direction == "ASC" else 1
    if value_key(a) == value_key(b):
        return 0
    try:
        if a < b:
            return -1 if direction == "ASC" else 1
        if a > b:
            return 1 if direction == "ASC" else -1
    except Exception:
        pass
    return -1 if repr(a) < repr(b) else 1


def compare_rows(a, b, columns, order_by):
    explicit = {c for c, _ in order_by}
    for col, direction in order_by:
        result = compare_values(a.get(col), b.get(col), direction)
        if result:
            return result
    for col in columns:
        if col not in explicit:
            result = compare_values(a.get(col), b.get(col), "ASC")
            if result:
                return result
    return 0


def ordered(rows, columns, order_by):
    return sorted(rows, key=cmp_to_key(
        lambda a, b: compare_rows(a, b, columns, order_by)
    ))


class IVMEngineTests(unittest.TestCase):
    def test_schema_constraints_and_atomic_batches(self):
        e = IVMEngine()
        with self.assertRaises(SchemaError):
            e.create_table("", ["id"], "id")
        e.create_table("t", ["id", "x"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("u", [], "id")
        with self.assertRaises(SchemaError):
            e.create_table("u", ["id", "id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("u", ["id"], "x")
        self.assertEqual(e.apply_batch([]), 1)
        e.apply_batch([("insert", "t", {"id": 1, "x": 10})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"x": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": None})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 99, {"x": 2})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 1, {"id": 2})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("insert", "t", {"id": 2, "bad": 1})])
        e.create_view("v", {"op": "project", "source": "t",
                            "columns": {"id": "id", "x": "x"}})
        notifications = []
        e.subscribe("v", lambda name, delta: notifications.append((name, delta)))
        before = e.query_view("v")
        with self.assertRaises(ConstraintError):
            e.apply_batch([
                ("update", "t", 1, {"x": 20}),
                ("insert", "t", {"id": 2, "x": 30}),
                ("delete", "t", 999),
            ])
        self.assertEqual(e.version, 2)
        self.assertEqual(e.query_view("v"), before)
        self.assertEqual(notifications, [])
        # A batch which has no net relational change still commits a version.
        self.assertEqual(e.apply_batch([
            ("insert", "t", {"id": 2, "x": 30}),
            ("update", "t", 2, {"x": 40}),
            ("delete", "t", 2),
        ]), 3)
        self.assertEqual(notifications, [])
        # Defensive copies at both API boundaries.
        row = {"id": 3, "x": [1]}
        e.apply_batch([("insert", "t", row)])
        row["x"].append(2)
        result = e.query_view("v")
        result[0]["x"] = [99]
        self.assertEqual(e.query_view("v")[-1]["x"], [1])

    def test_filter_project_distinct_and_union(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([
            ("insert", "t", {"id": 1, "x": 0}),
            ("insert", "t", {"id": 2, "x": 1}),
            ("insert", "t", {"id": 3, "x": None}),
            ("insert", "t", {"id": 4, "x": 2}),
        ])
        e.create_view("f", {"op": "filter", "source": "t",
                            "where": [("x", ">=", 1)]})
        e.create_view("p", {"op": "project", "source": "f", "columns": {
            "x": "x", "z": ("coalesce", "x", ("lit", 9)),
            "half": ("div", "x", ("lit", 2)),
        }})
        e.create_view("d", {"op": "distinct", "source": "p"})
        e.create_view("u", {"op": "union_all", "sources": ["p", "d"]})
        assert_bag(self, e, "f", [{"id": 2, "x": 1}, {"id": 4, "x": 2}], ["id", "x"])
        assert_bag(self, e, "d", [{"x": 1, "z": 1, "half": .5},
                                  {"x": 2, "z": 2, "half": 1.0}], ["x", "z", "half"])
        self.assertEqual(len(e.query_view("u")), 4)
        e.apply_batch([("delete", "t", 2), ("insert", "t", {"id": 5, "x": 1})])
        assert_bag(self, e, "d", [{"x": 1, "z": 1, "half": .5},
                                  {"x": 2, "z": 2, "half": 1.0}], ["x", "z", "half"])
        # Generator IN values are valid; scalar values are not.
        e.create_view("g", {"op": "filter", "source": "t",
                            "where": [("x", "IN", (x for x in [1, 2]))]})
        self.assertEqual(len(e.query_view("g")), 2)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "filter", "source": "t",
                                  "where": [("x", "IN", 1)]})

    def test_join_modes_nulls_and_self_join(self):
        for how in ("inner", "left", "semi", "anti"):
            e = IVMEngine()
            e.create_table("l", ["id", "k"], "id")
            e.create_table("r", ["id", "k"], "id")
            e.apply_batch([
                ("insert", "l", {"id": 1, "k": 1}),
                ("insert", "l", {"id": 2, "k": None}),
                ("insert", "r", {"id": 10, "k": 1}),
                ("insert", "r", {"id": 11, "k": 1}),
            ])
            e.create_view("j", {"op": "join", "left": "l", "right": "r",
                                "on": [("k", "k")], "how": how,
                                "left_prefix": "l_", "right_prefix": "r_"})
            if how == "inner":
                self.assertEqual(len(e.query_view("j")), 2)
            elif how == "left":
                self.assertEqual(len(e.query_view("j")), 3)
                self.assertIn({"l_id": 2, "l_k": None, "r_id": None, "r_k": None},
                              e.query_view("j"))
            elif how == "semi":
                self.assertEqual(e.query_view("j"), [{"l_id": 1, "l_k": 1}])
            else:
                self.assertEqual(e.query_view("j"), [{"l_id": 2, "l_k": None}])
            e.apply_batch([("delete", "r", 10)])
            if how == "inner":
                self.assertEqual(len(e.query_view("j")), 1)
            elif how == "left":
                self.assertEqual(len(e.query_view("j")), 2)
            elif how == "semi":
                self.assertEqual(len(e.query_view("j")), 1)
            else:
                self.assertEqual(len(e.query_view("j")), 1)
        # Self join with distinct prefixes, including a simultaneous two-sided delta.
        e = IVMEngine()
        e.create_table("t", ["id", "k"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "k": 1}),
                       ("insert", "t", {"id": 2, "k": 1})])
        e.create_view("j", {"op": "join", "left": "t", "right": "t",
                            "on": [("k", "k")], "left_prefix": "l_",
                            "right_prefix": "r_"})
        self.assertEqual(len(e.query_view("j")), 4)
        e.apply_batch([("delete", "t", 2)])
        self.assertEqual(len(e.query_view("j")), 1)

    def test_aggregate_empty_groups_having_and_extremes(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "x"], "id")
        e.create_view("global", {"op": "aggregate", "source": "t", "group_by": [],
                                 "aggs": {"n": ("COUNT", "*"), "s": ("SUM", "x"),
                                          "avg": ("AVG", "x"), "min": ("MIN", "x"),
                                          "max": ("MAX", "x")}})
        self.assertEqual(e.query_view("global"),
                         [{"n": 0, "s": None, "avg": None, "min": None, "max": None}])
        e.apply_batch([("insert", "t", {"id": 1, "g": "a", "x": 5}),
                       ("insert", "t", {"id": 2, "g": "a", "x": None}),
                       ("insert", "t", {"id": 3, "g": "b", "x": 2})])
        e.create_view("grouped", {"op": "aggregate", "source": "t", "group_by": ["g"],
                                  "aggs": {"n": ("count", "*"), "s": ("sum", "x"),
                                           "min": ("min", "x"), "max": ("max", "x")},
                                  "having": [("n", ">=", 1)]})
        self.assertEqual(len(e.query_view("grouped")), 2)
        self.assertEqual(e.query_view("global")[0]["n"], 3)
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(e.query_view("global")[0]["min"], 2)
        e.apply_batch([("delete", "t", 2), ("delete", "t", 3)])
        self.assertEqual(e.query_view("grouped"), [])
        self.assertEqual(e.query_view("global")[0]["n"], 0)

    def test_recursive_cycles_and_alternate_paths(self):
        def make(base, edges):
            e = IVMEngine()
            e.create_table("base", ["node"], "node")
            e.create_table("edges", ["id", "src", "dst"], "id")
            e.apply_batch([("insert", "base", {"node": x}) for x in base] +
                          [("insert", "edges", {"id": i, "src": a, "dst": b})
                           for i, (a, b) in enumerate(edges)])
            e.create_view("r", {"op": "recursive_union", "base": "base",
                                "step_right": "edges", "on": [("node", "src")],
                                "project": {"node": ("col", "step_dst")},
                                "max_iterations": 10000})
            return e
        e = make(["A"], [("A", "B"), ("B", "A")])
        self.assertEqual({r["node"] for r in e.query_view("r")}, {"A", "B"})
        e.apply_batch([("delete", "base", "A")])
        self.assertEqual(e.query_view("r"), [])
        e = make(["A", "C"], [("A", "B"), ("B", "A"), ("C", "B")])
        e.apply_batch([("delete", "base", "A")])
        # C -> B -> A is an alternate valid derivation path.
        self.assertEqual({r["node"] for r in e.query_view("r")}, {"A", "B", "C"})
        e = make(["A"], [("A", "B"), ("B", "A")])
        e.apply_batch([("delete", "edges", 0)])
        self.assertEqual({r["node"] for r in e.query_view("r")}, {"A"})

    def test_window_functions_and_partitions(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "p": i % 2, "x": x})
                       for i, x in enumerate([2, 1, 1, None, 3, 0])])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"],
                            "order_by": [("x", "ASC")], "windows": {
                                "rn": ("ROW_NUMBER", None), "r": ("RANK", None),
                                "dr": ("DENSE_RANK", None),
                                "sum": ("RUNNING_SUM", "x"),
                                "lag": ("LAG", "x"), "lead": ("LEAD", "x")}})
        rows = e.query_view("w")
        self.assertEqual(len(rows), 6)
        p0 = [r for r in rows if r["p"] == 0]
        p0.sort(key=lambda r: r["rn"])
        self.assertEqual([r["rn"] for r in p0], [1, 2, 3])
        self.assertEqual([r["r"] for r in p0], [1, 2, 3])
        self.assertEqual(p0[-1]["sum"], 6)
        e.apply_batch([("delete", "t", 0)])
        self.assertEqual(len(e.query_view("w")), 5)
        # Updating a partition does not alter another partition's rows.
        before = {r["id"]: r for r in e.query_view("w") if r["p"] == 0}
        e.apply_batch([("update", "t", 1, {"x": 4})])
        after = {r["id"]: r for r in e.query_view("w") if r["p"] == 0}
        self.assertEqual(before, after)

    def test_top_k_promotion_and_multiplicity(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(100)])
        e.create_view("k", {"op": "top_k", "source": "t", "partition_by": [],
                            "order_by": [("x", "ASC")], "k": 10})
        self.assertEqual([r["id"] for r in e.query_view("k")], list(range(10)))
        for i in range(20):
            e.apply_batch([("delete", "t", i)])
        self.assertEqual([r["id"] for r in e.query_view("k")], list(range(20, 30)))
        # A constant projection creates a bag with multiplicity 100.
        e.create_view("p", {"op": "project", "source": "t", "columns": {"x": ("lit", 1)}})
        e.create_view("kp", {"op": "top_k", "source": "p", "partition_by": [],
                             "order_by": [("x", "ASC")], "k": 3})
        self.assertEqual(len(e.query_view("kp")), 3)
        e.apply_batch([("delete", "t", i) for i in range(20, 78)])
        self.assertEqual(len(e.query_view("kp")), 3)
        e.apply_batch([("delete", "t", i) for i in range(78, 98)])
        self.assertEqual(len(e.query_view("kp")), 2)

    def test_diamond_notifications_and_dependencies(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 2})])
        e.create_view("a", {"op": "project", "source": "t",
                            "columns": {"id": "id", "x": "x"}})
        e.create_view("b", {"op": "project", "source": "t",
                            "columns": {"id": "id", "x": ("mul", "x", ("lit", 2))}})
        e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        log = []
        for name in ("a", "b", "u"):
            e.subscribe(name, lambda n, d, log=log: log.append((n, d)))
        e.apply_batch([("update", "t", 1, {"x": 3})])
        self.assertEqual([x[0] for x in log], ["a", "b", "u"])
        for name, delta in log:
            signatures = [row_key(row, e.view_columns(name)) for _, row in delta]
            self.assertEqual(len(signatures), len(set(signatures)))
            self.assertTrue(all(weight for weight, _ in delta))
        with self.assertRaises(DependencyError):
            e.drop_view("a")
        e.drop_view("u")
        e.drop_view("a")
        e.drop_view("b")

    def test_randomized_differential_all_operators(self):
        """Brute-force oracle checks for all nine operators."""
        random.seed(1234)
        # Filters/projects/distinct/union/aggregate/window/top_k share a base.
        for trial in range(20):
            e = IVMEngine()
            e.create_table("t", ["id", "g", "x"], "id")
            rows = []
            for i in range(random.randrange(0, 9)):
                row = {"id": i, "g": random.choice([None, "a", "b"]),
                       "x": random.choice([None, 0, 1, 2])}
                rows.append(row)
            e.apply_batch([("insert", "t", row) for row in rows])
            e.create_view("f", {"op": "filter", "source": "t",
                                "where": [("x", ">=", 1)]})
            e.create_view("p", {"op": "project", "source": "f",
                                "columns": {"x": "x", "z": ("coalesce", "x", ("lit", 9))}})
            e.create_view("d", {"op": "distinct", "source": "p"})
            e.create_view("u", {"op": "union_all", "sources": ["p", "d"]})
            e.create_view("a", {"op": "aggregate", "source": "t", "group_by": ["g"],
                                "aggs": {"n": ("COUNT", "*"), "s": ("SUM", "x"),
                                         "mn": ("MIN", "x"), "mx": ("MAX", "x")}})
            e.create_view("w", {"op": "window", "source": "t", "partition_by": ["g"],
                                "order_by": [("x", "ASC")], "windows": {
                                    "rn": ("ROW_NUMBER", None), "r": ("RANK", None),
                                    "dr": ("DENSE_RANK", None),
                                    "sum": ("RUNNING_SUM", "x"),
                                    "lag": ("LAG", "x"), "lead": ("LEAD", "x")}})
            e.create_view("k", {"op": "top_k", "source": "t", "partition_by": ["g"],
                                "order_by": [("x", "ASC")], "k": 3})
            source_cols = ["id", "g", "x"]
            window_cols = source_cols + ["rn", "r", "dr", "sum", "lag", "lead"]
            for step in range(12):
                if rows and random.random() < .55:
                    i = random.randrange(len(rows))
                    op = ("delete", "t", rows[i]["id"])
                    del rows[i]
                elif rows and random.random() < .35:
                    i = random.randrange(len(rows))
                    column = random.choice(["g", "x"])
                    if column == "g":
                        value = random.choice([None, "a", "b"])
                    else:
                        value = random.choice([None, 0, 1, 2])
                    updates = {column: value}
                    rows[i].update(updates)
                    op = ("update", "t", rows[i]["id"], updates)
                else:
                    used = {r["id"] for r in rows}
                    i = next((i for i in range(30) if i not in used), None)
                    if i is None:
                        continue
                    row = {"id": i, "g": random.choice([None, "a", "b"]),
                           "x": random.choice([None, 0, 1, 2])}
                    rows.append(row)
                    op = ("insert", "t", row)
                e.apply_batch([op])
                filtered = [r for r in rows if r["x"] is not None and r["x"] >= 1]
                projected = [{"x": r["x"], "z": r["x"]} for r in filtered]
                seen = set()
                distinct = []
                for row in projected:
                    key = row_key(row, ["x", "z"])
                    if key not in seen:
                        seen.add(key)
                        distinct.append(row)
                assert_bag(self, e, "f", filtered, source_cols)
                assert_bag(self, e, "p", projected, ["x", "z"])
                assert_bag(self, e, "d", distinct, ["x", "z"])
                assert_bag(self, e, "u", projected + distinct, ["x", "z"])
                # Aggregate oracle.
                groups = {}
                for row in rows:
                    groups.setdefault(value_key(row["g"]), []).append(row)
                expected = []
                for group_rows in groups.values():
                    vals = [r["x"] for r in group_rows if r["x"] is not None]
                    expected.append({"g": group_rows[0]["g"], "n": len(group_rows),
                                     "s": sum(vals) if vals else None,
                                     "mn": min(vals) if vals else None,
                                     "mx": max(vals) if vals else None})
                assert_bag(self, e, "a", expected, ["g", "n", "s", "mn", "mx"])
                # Window and Top-K oracles use the same explicit ordering rule.
                expected_window = []
                expected_top = []
                for group_rows in groups.values():
                    ordered_rows = ordered(group_rows, source_cols, [("x", "ASC")])
                    expected_top.extend(ordered_rows[:3])
                    ranks = []
                    dense = []
                    previous = None
                    dense_number = 0
                    for i, row in enumerate(ordered_rows):
                        key = value_key(row["x"])
                        if i == 0 or key != previous:
                            dense_number += 1
                            ranks.append(i + 1)
                            dense.append(dense_number)
                            previous = key
                        else:
                            ranks.append(ranks[-1])
                            dense.append(dense[-1])
                    for i, row in enumerate(ordered_rows):
                        out = dict(row)
                        out["rn"] = i + 1
                        out["r"] = ranks[i]
                        out["dr"] = dense[i]
                        vals = [q["x"] for q in ordered_rows[:i + 1] if q["x"] is not None]
                        out["sum"] = sum(vals) if vals else None
                        out["lag"] = ordered_rows[i - 1]["x"] if i else None
                        out["lead"] = ordered_rows[i + 1]["x"] if i + 1 < len(ordered_rows) else None
                        expected_window.append(out)
                assert_bag(self, e, "w", expected_window, window_cols)
                assert_bag(self, e, "k", expected_top, source_cols)
        # Joins, including all four modes, are checked independently.
        for how in ("inner", "left", "semi", "anti"):
            for trial in range(10):
                e = IVMEngine()
                e.create_table("l", ["id", "k"], "id")
                e.create_table("r", ["id", "k"], "id")
                left, right = [], []
                for i in range(random.randrange(0, 7)):
                    row = {"id": i, "k": random.choice([None, 0, 1, 2])}
                    left.append(row)
                for i in range(random.randrange(0, 7)):
                    row = {"id": i, "k": random.choice([None, 0, 1, 2])}
                    right.append(row)
                e.apply_batch([("insert", "l", r) for r in left] +
                              [("insert", "r", r) for r in right])
                e.create_view("j", {"op": "join", "left": "l", "right": "r",
                                    "on": [("k", "k")], "how": how,
                                    "left_prefix": "l_", "right_prefix": "r_"})
                expected = []
                for l in left:
                    matches = [r for r in right if l["k"] is not None and r["k"] is not None
                               and value_key(l["k"]) == value_key(r["k"])]
                    if how in ("inner", "left") and matches:
                        for r in matches:
                            expected.append({"l_id": l["id"], "l_k": l["k"],
                                             "r_id": r["id"], "r_k": r["k"]})
                    elif how == "left":
                        expected.append({"l_id": l["id"], "l_k": l["k"],
                                         "r_id": None, "r_k": None})
                    elif how == "semi" and matches:
                        expected.append({"l_id": l["id"], "l_k": l["k"]})
                    elif how == "anti" and not matches:
                        expected.append({"l_id": l["id"], "l_k": l["k"]})
                cols = (["l_id", "l_k", "r_id", "r_k"] if how in ("inner", "left")
                        else ["l_id", "l_k"])
                assert_bag(self, e, "j", expected, cols)
                if left:
                    row = left.pop(random.randrange(len(left)))
                    e.apply_batch([("delete", "l", row["id"])])
                    expected = [r for r in expected if not (
                        how in ("inner", "left") and r["l_id"] == row["id"])]
                    if how in ("semi", "anti"):
                        expected = [r for r in expected if r["l_id"] != row["id"]]
                    # Recompute rather than trying to patch join deltas in the oracle.
                    expected = []
                    for l in left:
                        matches = [r for r in right if l["k"] is not None and r["k"] is not None
                                   and value_key(l["k"]) == value_key(r["k"])]
                        if how in ("inner", "left") and matches:
                            for r in matches:
                                expected.append({"l_id": l["id"], "l_k": l["k"],
                                                 "r_id": r["id"], "r_k": r["k"]})
                        elif how == "left":
                            expected.append({"l_id": l["id"], "l_k": l["k"], "r_id": None, "r_k": None})
                        elif how == "semi" and matches:
                            expected.append({"l_id": l["id"], "l_k": l["k"]})
                        elif how == "anti" and not matches:
                            expected.append({"l_id": l["id"], "l_k": l["k"]})
                    assert_bag(self, e, "j", expected, cols)
        # Recursive union with cycles and alternate paths.
        for trial in range(20):
            e = IVMEngine()
            e.create_table("base", ["node"], "node")
            e.create_table("edges", ["id", "src", "dst"], "id")
            nodes = list("ABC")
            base = set(random.sample(nodes, random.randrange(0, 4)))
            edges = []
            possible = [(a, b) for a in nodes for b in nodes]
            random.shuffle(possible)
            for i, (a, b) in enumerate(possible[:random.randrange(0, 7)]):
                edges.append((i, a, b))
            e.apply_batch([("insert", "base", {"node": x}) for x in base] +
                          [("insert", "edges", {"id": i, "src": a, "dst": b})
                           for i, a, b in edges])
            e.create_view("r", {"op": "recursive_union", "base": "base",
                                "step_right": "edges", "on": [("node", "src")],
                                "project": {"node": ("col", "step_dst")},
                                "max_iterations": 10000})
            for step in range(10):
                actions = []
                if base:
                    actions.append(("delete", "base", random.choice(tuple(base))))
                if edges:
                    actions.append(("delete", "edges", random.choice(edges)[0]))
                if len(base) < len(nodes):
                    x = random.choice(tuple(set(nodes) - base))
                    actions.append(("insert", "base", {"node": x}))
                used = {x[0] for x in edges}
                available = [(i, a, b) for i, (a, b) in enumerate(possible) if i not in used]
                if available:
                    i, a, b = random.choice(available)
                    actions.append(("insert", "edges", {"id": i, "src": a, "dst": b}))
                if not actions:
                    continue
                op = random.choice(actions)
                if op[0] == "delete" and op[1] == "base":
                    base.remove(op[2])
                elif op[0] == "delete":
                    edges = [x for x in edges if x[0] != op[2]]
                elif op[1] == "base":
                    base.add(op[2]["node"])
                else:
                    edges.append((op[2]["id"], op[2]["src"], op[2]["dst"]))
                e.apply_batch([op])
                reachable = set(base)
                while True:
                    old = len(reachable)
                    for _, a, b in edges:
                        if a in reachable:
                            reachable.add(b)
                    if len(reachable) == old:
                        break
                self.assertEqual({r["node"] for r in e.query_view("r")}, reachable)

    def test_scale_benchmarks(self):
        # These are deliberately large enough to catch accidental full-view
        # recomputation on single-row batches, while keeping unittest quick.
        n = 5000
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i % 100}) for i in range(n)])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">=", 0)]})
        e.create_view("p", {"op": "project", "source": "f",
                            "columns": {"id": "id", "x": "x"}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        e.create_view("a", {"op": "aggregate", "source": "t", "group_by": [],
                            "aggs": {"min": ("MIN", "x"), "max": ("MAX", "x")}})
        start = time.perf_counter()
        for i in range(1000):
            e.apply_batch([("delete", "t", i)])
        elapsed = time.perf_counter() - start
        self.assertEqual(len(e.query_view("d")), n - 1000)
        self.assertLess(elapsed, 10.0)
        print("scale filter/project/distinct/global aggregate: %.4fs" % elapsed)

        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(3000)])
        e.create_view("k", {"op": "top_k", "source": "t", "partition_by": [],
                            "order_by": [("x", "ASC")], "k": 10})
        start = time.perf_counter()
        for i in range(1000):
            e.apply_batch([("delete", "t", i)])
        elapsed = time.perf_counter() - start
        self.assertEqual([r["id"] for r in e.query_view("k")], list(range(1000, 1010)))
        self.assertLess(elapsed, 10.0)
        print("scale global top-k: %.4fs" % elapsed)

        # Join maintenance is output-sensitive; use a modest key fan-out so the
        # benchmark remains quick while exercising all four join modes.
        e = IVMEngine()
        e.create_table("l", ["id", "k"], "id")
        e.create_table("r", ["id", "k"], "id")
        e.apply_batch([("insert", "l", {"id": i, "k": i % 100}) for i in range(3000)] +
                      [("insert", "r", {"id": i, "k": i % 100}) for i in range(3000)])
        for how in ("inner", "left", "semi", "anti"):
            e.create_view(how, {"op": "join", "left": "l", "right": "r",
                                "on": [("k", "k")], "how": how,
                                "left_prefix": "l_", "right_prefix": "r_"})
        start = time.perf_counter()
        for i in range(1000):
            e.apply_batch([("delete", "l", i)])
        elapsed = time.perf_counter() - start
        self.assertLess(elapsed, 10.0)
        print("scale four joins: %.4fs" % elapsed)

        e = IVMEngine()
        e.create_table("t", ["id", "p", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "p": i % 500, "x": i % 100})
                       for i in range(2000)])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"],
                            "order_by": [("x", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "sum": ("RUNNING_SUM", "x")}})
        start = time.perf_counter()
        for i in range(1000):
            e.apply_batch([("delete", "t", i)])
        elapsed = time.perf_counter() - start
        self.assertEqual(len(e.query_view("w")), 1000)
        self.assertLess(elapsed, 10.0)
        print("scale partitioned window: %.4fs" % elapsed)

        # A long chain exercises recursive propagation without a full-view
        # recomputation on each edge mutation.
        e = IVMEngine()
        e.create_table("base", ["node"], "node")
        e.create_table("edges", ["id", "src", "dst"], "id")
        e.apply_batch([("insert", "base", {"node": "n0"})] +
                      [("insert", "edges", {"id": i, "src": "n%d" % i,
                                            "dst": "n%d" % (i + 1)})
                       for i in range(299)])
        e.create_view("r", {"op": "recursive_union", "base": "base",
                            "step_right": "edges", "on": [("node", "src")],
                            "project": {"node": ("col", "step_dst")},
                            "max_iterations": 10000})
        start = time.perf_counter()
        for i in range(100):
            e.apply_batch([("delete", "edges", i)])
            e.apply_batch([("insert", "edges", {"id": i, "src": "n%d" % i,
                                                 "dst": "n%d" % (i + 1)})])
        elapsed = time.perf_counter() - start
        self.assertEqual(len(e.query_view("r")), 300)
        self.assertLess(elapsed, 10.0)
        print("scale recursive chain: %.4fs" % elapsed)


if __name__ == "__main__":
    unittest.main(verbosity=2)
