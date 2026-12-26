import copy
import random
import time
import unittest

from ivm_engine import (
    IVMEngine,
    IVMError,
    SchemaError,
    ConstraintError,
    DependencyError,
)


def canonical(rows):
    """Type-aware, order-independent representation for differential tests."""
    result = []
    for row in rows:
        result.append(tuple((key, type(value).__name__, value) for key, value in row.items()))
    return sorted(result, key=repr)


def assert_view(test, engine, name, expected):
    test.assertEqual(canonical(engine.query_view(name)), canonical(expected))


class IVMEngineTests(unittest.TestCase):
    def test_schema_constraints_and_type_safe_keys(self):
        e = IVMEngine()
        with self.assertRaises(SchemaError):
            e.create_table("", ["id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", [], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id", "id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id", "x"], "missing")
        e.create_table("t", ["id", "x"], "id")
        self.assertEqual(e.table_columns("t"), ["id", "x"])
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id"], "id")
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"x": 1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": None})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("insert", "t", {"id": 1, "bad": 2})])
        e.apply_batch([("insert", "t", {"id": 1})])
        # Missing non-PK values are materialized as None.
        e.create_view("all", {"op": "distinct", "source": "t"})
        self.assertEqual(e.query_view("all"), [{"id": 1, "x": None}])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 1, "x": 2})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 999, {"x": 2})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("delete", "t", 999)])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 1, {"id": 2})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("unknown", "t")])
        # bool and numeric PKs are different; int/float numeric PKs are the same.
        e.apply_batch([("insert", "t", {"id": True, "x": 0})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 1.0})])
        self.assertEqual(len(e.query_view("all")), 2)

    def test_atomicity_net_zero_empty_batches_and_defensive_copying(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 1})])
        e.create_view("v", {"op": "filter", "source": "t", "where": [("x", "=", 1)]})
        notifications = []
        e.subscribe("v", lambda name, payload: notifications.append((name, payload)))
        row = {"id": 2, "x": 2}
        e.apply_batch([
            ("insert", "t", row),
            ("update", "t", 2, {"x": 3}),
            ("delete", "t", 2),
        ])
        self.assertEqual(e.version, 2)
        self.assertEqual(e.query_view("v"), [{"id": 1, "x": 1}])
        self.assertEqual(notifications, [])
        row["x"] = 999
        returned = e.query_view("v")
        returned[0]["x"] = 888
        self.assertEqual(e.query_view("v"), [{"id": 1, "x": 1}])
        before = e.query_view("v")
        with self.assertRaises(ConstraintError):
            e.apply_batch([
                ("insert", "t", {"id": 3, "x": 3}),
                ("delete", "t", 12345),
            ])
        self.assertEqual(e.version, 2)
        self.assertEqual(e.query_view("v"), before)
        self.assertEqual(notifications, [])
        self.assertEqual(e.apply_batch([]), 3)
        self.assertEqual(notifications, [])
        # A callback receives copies, not internal row dictionaries.
        def callback(name, payload):
            payload[0][1]["x"] = -1
            notifications.append((name, payload))
        e.subscribe("v", callback)
        e.apply_batch([("insert", "t", {"id": 4, "x": 1})])
        self.assertEqual(e.query_view("v"), [{"id": 1, "x": 1}, {"id": 4, "x": 1}])
        self.assertEqual(notifications[-1][1][0][1]["x"], -1)

    def test_filter_project_distinct_and_null_semantics(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x", "y"], "id")
        e.apply_batch([
            ("insert", "t", {"id": 1, "x": 1, "y": None}),
            ("insert", "t", {"id": 2, "x": 2, "y": "a"}),
            ("insert", "t", {"id": 3, "x": None, "y": "b"}),
            ("insert", "t", {"id": 4, "x": True, "y": "c"}),
        ])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", "!=", 1)]})
        assert_view(self, e, "f", [{"id": 2, "x": 2, "y": "a"}, {"id": 4, "x": True, "y": "c"}])
        e.create_view("nulls", {"op": "filter", "source": "t", "where": [("x", "IS NULL", None)]})
        assert_view(self, e, "nulls", [{"id": 3, "x": None, "y": "b"}])
        e.create_view("in", {"op": "filter", "source": "t", "where": [("x", "IN", [1, 2, None])]})
        assert_view(self, e, "in", [{"id": 1, "x": 1, "y": None}, {"id": 2, "x": 2, "y": "a"}])
        e.create_view("p", {"op": "project", "source": "t", "columns": {
            "id": "id",
            "z": ("add", ("col", "x"), ("lit", 1)),
            "q": ("coalesce", ("col", "y"), ("lit", "fallback")),
            "d": ("div", ("col", "x"), ("lit", 0)),
        }})
        e.create_view("d", {"op": "distinct", "source": "p"})
        self.assertEqual(e.view_columns("p"), ["id", "z", "q", "d"])
        self.assertEqual(len(e.query_view("p")), 4)
        self.assertEqual(len(e.query_view("d")), 4)
        e.apply_batch([("update", "t", 2, {"x": 1})])
        # The project chain, rather than just the base table, must update.
        self.assertEqual(e.query_view("p", order_by=[("id", "ASC")])[1]["z"], 2)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "filter", "source": "t", "where": [("x", "IN", 1)]})

    def test_join_types_null_padding_and_self_join(self):
        e = IVMEngine()
        e.create_table("l", ["id", "k"], "id")
        e.create_table("r", ["id", "k", "v"], "id")
        e.apply_batch([
            ("insert", "l", {"id": 1, "k": 1}),
            ("insert", "l", {"id": 2, "k": None}),
            ("insert", "l", {"id": 3, "k": 2}),
            ("insert", "r", {"id": 10, "k": 1, "v": "a"}),
            ("insert", "r", {"id": 11, "k": 1, "v": "b"}),
        ])
        specs = {}
        for how in ("inner", "left", "semi", "anti"):
            spec = {"op": "join", "left": "l", "right": "r", "on": [("k", "k")],
                    "how": how, "left_prefix": "l_", "right_prefix": "r_"}
            specs[how] = spec
            e.create_view(how, spec)
        self.assertEqual(len(e.query_view("inner")), 2)
        self.assertEqual(len(e.query_view("left")), 4)
        self.assertEqual(e.query_view("semi"), [{"l_id": 1, "l_k": 1}])
        self.assertEqual(canonical(e.query_view("anti")), canonical([
            {"l_id": 2, "l_k": None}, {"l_id": 3, "l_k": 2}
        ]))
        e.apply_batch([("insert", "r", {"id": 12, "k": 2, "v": "c"})])
        self.assertEqual(len(e.query_view("inner")), 3)
        self.assertEqual(len(e.query_view("left")), 4)
        self.assertEqual(len(e.query_view("semi")), 2)
        self.assertEqual(len(e.query_view("anti")), 1)
        e.apply_batch([("delete", "r", 10), ("delete", "r", 11)])
        padded = [r for r in e.query_view("left") if r["l_id"] == 1]
        self.assertEqual(padded, [{"l_id": 1, "l_k": 1, "r_id": None, "r_k": None, "r_v": None}])
        # Self joins are legal with non-colliding prefixes.
        e.create_view("self", {"op": "join", "left": "l", "right": "l", "on": [("k", "k")],
                              "left_prefix": "a_", "right_prefix": "b_"})
        self.assertEqual(len(e.query_view("self")), 2)  # non-NULL k=1 and k=2 each match

    def test_aggregate_global_empty_having_and_extremes(self):
        e = IVMEngine()
        e.create_table("t", ["id", "g", "x"], "id")
        e.apply_batch([
            ("insert", "t", {"id": 1, "g": "a", "x": 2}),
            ("insert", "t", {"id": 2, "g": "a", "x": None}),
            ("insert", "t", {"id": 3, "g": "b", "x": 4}),
        ])
        e.create_view("a", {"op": "aggregate", "source": "t", "group_by": ["g"], "aggs": {
            "n": ("COUNT", "*"), "c": ("COUNT", "x"), "s": ("SUM", "x"),
            "avg": ("AVG", "x"), "mn": ("MIN", "x"), "mx": ("MAX", "x"),
        }})
        assert_view(self, e, "a", [
            {"g": "a", "n": 2, "c": 1, "s": 2, "avg": 2.0, "mn": 2, "mx": 2},
            {"g": "b", "n": 1, "c": 1, "s": 4, "avg": 4.0, "mn": 4, "mx": 4},
        ])
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual(e.query_view("a")[0], {"g": "a", "n": 1, "c": 0, "s": None, "avg": None, "mn": None, "mx": None})
        e.create_view("global", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {
            "n": ("COUNT", "*"), "s": ("SUM", "x")
        }})
        self.assertEqual(e.query_view("global"), [{"n": 2, "s": 4}])
        e.apply_batch([("delete", "t", 2), ("delete", "t", 3)])
        self.assertEqual(e.query_view("global"), [{"n": 0, "s": None}])
        e.create_view("having", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {
            "n": ("COUNT", "*")
        }, "having": [("n", ">", 0)]})
        self.assertEqual(e.query_view("having"), [])
        # Reinsert a value after it had left a group to exercise heap regeneration.
        e.apply_batch([("insert", "t", {"id": 4, "g": "a", "x": 7}),
                       ("insert", "t", {"id": 5, "g": "a", "x": 7}),
                       ("delete", "t", 4)])
        self.assertEqual(e.query_view("a")[0]["mn"], 7)

    def test_union_diamond_notifications_and_drop(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 1}), ("insert", "t", {"id": 2, "x": 2})])
        e.create_view("p", {"op": "project", "source": "t", "columns": {"id": "id", "x": "x"}})
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">", 1)]})
        e.create_view("u", {"op": "union_all", "sources": ["p", "f"]})
        log = []
        e.subscribe("p", lambda n, p: log.append(("p", p)))
        e.subscribe("f", lambda n, p: log.append(("f", p)))
        e.subscribe("u", lambda n, p: log.append(("u", p)))
        e.apply_batch([("update", "t", 2, {"x": 3})])
        self.assertEqual([x[0] for x in log], ["p", "f", "u"])
        self.assertEqual(len(log[2][1]), 2)  # old and new row signatures
        self.assertEqual(sorted(weight for weight, _ in log[2][1]), [-2, 2])
        self.assertEqual(len({tuple(sorted(r.items())) for _, r in log[2][1]}), 2)
        with self.assertRaises(DependencyError):
            e.drop_view("p")
        # p has a dependent u; dropping u then p is clean.
        e.drop_view("u")
        e.drop_view("p")
        with self.assertRaises(KeyError):
            e.unsubscribe(1)  # p's subscription was removed with the view
        e.unsubscribe(2)
        with self.assertRaises(SchemaError):
            e.create_view("bad_union", {"op": "union_all", "sources": ["f", "missing"]})

    def test_window_functions_partitions_ties_and_multiplicity(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "x"], "id")
        e.apply_batch([
            ("insert", "t", {"id": 1, "p": "a", "x": 2}),
            ("insert", "t", {"id": 2, "p": "a", "x": 2}),
            ("insert", "t", {"id": 3, "p": "a", "x": None}),
            ("insert", "t", {"id": 4, "p": "b", "x": 5}),
        ])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"],
                            "order_by": [("x", "ASC")], "windows": {
                                "rn": ("ROW_NUMBER", None), "rank": ("RANK", None),
                                "dr": ("DENSE_RANK", None), "rs": ("RUNNING_SUM", "x"),
                                "lag": ("LAG", "x"), "lead": ("LEAD", "x"),
                            }})
        rows = e.query_view("w", order_by=[("p", "ASC"), ("rn", "ASC")])
        self.assertEqual([r["rn"] for r in rows], [1, 2, 3, 1])
        self.assertEqual([r["rank"] for r in rows], [1, 1, 3, 1])
        self.assertEqual([r["dr"] for r in rows], [1, 1, 2, 1])
        self.assertEqual([r["rs"] for r in rows], [2, 4, 4, 5])
        self.assertEqual([r["lag"] for r in rows], [None, 2, 2, None])
        self.assertEqual([r["lead"] for r in rows], [2, None, None, None])
        e.apply_batch([("delete", "t", 1)])
        rows = e.query_view("w", order_by=[("p", "ASC"), ("rn", "ASC")])
        self.assertEqual([r["rn"] for r in rows], [1, 2, 1])
        self.assertEqual([r["rs"] for r in rows], [2, 2, 5])
        # DESC puts NULL first; query tie-breaking is deterministic.
        e.create_view("desc", {"op": "window", "source": "t", "partition_by": [],
                               "order_by": [("x", "DESC")], "windows": {"rn": ("ROW_NUMBER", None)}})
        self.assertIsNone(e.query_view("desc", order_by=[("rn", "ASC")])[0]["x"])

    def test_top_k_promotion_and_bag_multiplicity(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(1, 13)])
        e.create_view("k", {"op": "top_k", "source": "t", "partition_by": [],
                            "order_by": [("x", "ASC")], "k": 10})
        self.assertEqual([r["id"] for r in e.query_view("k")], list(range(1, 11)))
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual([r["id"] for r in e.query_view("k")], list(range(2, 12)))
        e.create_view("zero", {"op": "top_k", "source": "t", "partition_by": [],
                               "order_by": [("x", "ASC")], "k": 0})
        self.assertEqual(e.query_view("zero"), [])
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "top_k", "source": "t", "partition_by": [],
                                  "order_by": [("x", "ASC")], "k": -1})

    @staticmethod
    def recursive_engine(base_rows, edge_rows):
        e = IVMEngine()
        e.create_table("base", ["id"], "id")
        e.create_table("edges", ["eid", "src", "dst"], "eid")
        e.apply_batch(
            [("insert", "base", {"id": i}) for i in base_rows]
            + [("insert", "edges", {"eid": i, "src": a, "dst": b}) for i, (a, b) in edge_rows.items()]
        )
        e.create_view("R", {"op": "recursive_union", "base": "base", "step_right": "edges",
                            "on": [("id", "src")], "project": {"id": ("col", "step_dst")}})
        return e

    def test_recursive_cycles_dred_and_alternate_paths(self):
        e = self.recursive_engine([1], {1: (1, 2), 2: (2, 3), 3: (3, 1)})
        self.assertEqual({r["id"] for r in e.query_view("R")}, {1, 2, 3})
        e.apply_batch([("delete", "base", 1)])
        self.assertEqual(e.query_view("R"), [])
        # A second base path keeps the cycle alive after the first is removed.
        e = self.recursive_engine([1, 4], {1: (1, 2), 2: (2, 3), 3: (3, 1), 4: (4, 2)})
        e.apply_batch([("delete", "base", 1)])
        self.assertEqual({r["id"] for r in e.query_view("R")}, {1, 2, 3, 4})
        e.apply_batch([("delete", "base", 4)])
        self.assertEqual(e.query_view("R"), [])
        # Deleting one of two derivations must not retract the alternate path.
        e = self.recursive_engine([1], {1: (1, 2), 2: (2, 3), 3: (3, 1), 4: (1, 4), 5: (4, 2)})
        e.apply_batch([("delete", "edges", 1)])
        self.assertEqual({r["id"] for r in e.query_view("R")}, {1, 2, 3, 4})
        e.apply_batch([("delete", "edges", 4)])
        self.assertEqual({r["id"] for r in e.query_view("R")}, {1})

    def test_randomized_differential_all_nine_operators(self):
        # The fresh engine is a full-recompute oracle.  The incremental engine
        # is compared after every mixed batch, including multi-level DAGs.
        specs = [
            ("f", {"op": "filter", "source": "a", "where": [("x", ">=", 1), ("y", "IS NOT NULL", None)]}),
            ("p", {"op": "project", "source": "a", "columns": {
                "id": "id", "z": ("add", ("col", "x"), ("lit", 1)),
                "q": ("coalesce", ("col", "y"), ("lit", 7))}}),
            ("d", {"op": "distinct", "source": "p"}),
            ("db", {"op": "distinct", "source": "a"}),
            ("ji", {"op": "join", "left": "a", "right": "b", "on": [("k", "k")],
                    "how": "inner", "left_prefix": "l_", "right_prefix": "r_"}),
            ("jl", {"op": "join", "left": "a", "right": "b", "on": [("k", "k")],
                    "how": "left", "left_prefix": "l_", "right_prefix": "r_"}),
            ("js", {"op": "join", "left": "a", "right": "b", "on": [("k", "k")],
                    "how": "semi", "left_prefix": "l_"}),
            ("ja", {"op": "join", "left": "a", "right": "b", "on": [("k", "k")],
                    "how": "anti", "left_prefix": "l_"}),
            ("ag", {"op": "aggregate", "source": "a", "group_by": ["k"], "aggs": {
                "n": ("COUNT", "*"), "s": ("SUM", "x"), "mn": ("MIN", "x"), "mx": ("MAX", "x")}}),
            ("u", {"op": "union_all", "sources": ["a", "b"]}),
            ("w", {"op": "window", "source": "a", "partition_by": ["k"], "order_by": [("x", "ASC")],
                   "windows": {"rn": ("ROW_NUMBER", None), "rank": ("RANK", None),
                               "dr": ("DENSE_RANK", None), "rs": ("RUNNING_SUM", "x"),
                               "lag": ("LAG", "x"), "lead": ("LEAD", "x")}}),
            ("tk", {"op": "top_k", "source": "a", "partition_by": ["k"],
                    "order_by": [("x", "DESC")], "k": 3}),
        ]

        def make_engine(a_rows, b_rows, rbase, redges):
            e = IVMEngine()
            e.create_table("a", ["id", "k", "x", "y"], "id")
            e.create_table("b", ["id", "k", "x", "y"], "id")
            e.create_table("rbase", ["id"], "id")
            e.create_table("redges", ["eid", "src", "dst"], "eid")
            ops = ([("insert", "a", r) for r in a_rows.values()]
                   + [("insert", "b", r) for r in b_rows.values()]
                   + [("insert", "rbase", {"id": i}) for i in rbase]
                   + [("insert", "redges", {"eid": i, "src": a, "dst": b}) for i, (a, b) in redges.items()])
            if ops:
                e.apply_batch(ops)
            for name, spec in specs:
                e.create_view(name, copy.deepcopy(spec))
            e.create_view("R", {"op": "recursive_union", "base": "rbase", "step_right": "redges",
                                "on": [("id", "src")], "project": {"id": ("col", "step_dst")}})
            return e

        def snapshot(e):
            return {name: canonical(e.query_view(name)) for name, _ in specs} | {"R": canonical(e.query_view("R"))}

        random.seed(2024)
        a, b = {}, {}
        for i in range(12):
            a[i] = {"id": i, "k": random.choice([None, 0, 1, 2]),
                    "x": random.choice([None, 0, 1, 2, 3]), "y": random.choice([None, "u", "v"])}
        for i in range(12, 24):
            b[i] = {"id": i, "k": random.choice([None, 0, 1, 2]),
                    "x": random.choice([None, 0, 1, 2, 3]), "y": random.choice([None, "u", "v"])}
        rbase = {1}
        redges = {i: (random.randrange(6), random.randrange(6)) for i in range(8)}
        e = make_engine(a, b, rbase, redges)
        for step in range(35):
            ops = []
            for _ in range(random.randint(1, 4)):
                which = random.choice(["a", "b", "rbase", "redges"])
                if which in ("a", "b"):
                    rows = a if which == "a" else b
                    kind = random.choice(["insert", "delete", "update"])
                    if kind == "insert":
                        i = random.randrange(60)
                        if i not in rows:
                            row = {"id": i, "k": random.choice([None, 0, 1, 2]),
                                   "x": random.choice([None, 0, 1, 2, 3]), "y": random.choice([None, "u", "v"])}
                            rows[i] = row
                            ops.append(("insert", which, row))
                    elif kind == "delete" and rows:
                        i = random.choice(tuple(rows))
                        del rows[i]
                        ops.append(("delete", which, i))
                    elif kind == "update" and rows:
                        i = random.choice(tuple(rows))
                        updates = {"x": random.choice([None, 0, 1, 2, 3]), "k": random.choice([None, 0, 1, 2])}
                        rows[i].update(updates)
                        ops.append(("update", which, i, updates))
                elif which == "rbase":
                    kind = random.choice(["insert", "delete"])
                    i = random.randrange(6)
                    if kind == "insert" and i not in rbase:
                        rbase.add(i)
                        ops.append(("insert", "rbase", {"id": i}))
                    elif kind == "delete" and i in rbase:
                        rbase.remove(i)
                        ops.append(("delete", "rbase", i))
                else:
                    kind = random.choice(["insert", "delete", "update"])
                    i = random.randrange(30)
                    if kind == "insert" and i not in redges:
                        value = (random.randrange(6), random.randrange(6))
                        redges[i] = value
                        ops.append(("insert", "redges", {"eid": i, "src": value[0], "dst": value[1]}))
                    elif kind == "delete" and i in redges:
                        del redges[i]
                        ops.append(("delete", "redges", i))
                    elif kind == "update" and i in redges:
                        value = (random.randrange(6), random.randrange(6))
                        redges[i] = value
                        ops.append(("update", "redges", i, {"src": value[0], "dst": value[1]}))
            if ops:
                e.apply_batch(ops)
            oracle = make_engine(a, b, rbase, redges)
            self.assertEqual(snapshot(e), snapshot(oracle), "differential failure at step %d" % step)

    def test_scale_benchmarks(self):
        # These are deliberately large enough to catch full-table recomputation
        # while keeping the unit suite reasonably short.
        start = time.perf_counter()
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i % 1000}) for i in range(50000)])
        e.create_view("p", {"op": "project", "source": "t", "columns": {"id": "id", "x": "x"}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        e.create_view("extreme", {"op": "aggregate", "source": "t", "group_by": [],
                                  "aggs": {"mn": ("MIN", "x"), "mx": ("MAX", "x")}})
        for i in range(1000):
            e.apply_batch([("delete", "t", i)])
        self.assertEqual(len(e.query_view("d")), 49000)
        self.assertEqual(e.query_view("extreme"), [{"mn": 0, "mx": 999}])
        filter_elapsed = time.perf_counter() - start

        start = time.perf_counter()
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(30000)])
        e.create_view("k", {"op": "top_k", "source": "t", "partition_by": [],
                            "order_by": [("x", "ASC")], "k": 10})
        for i in range(1000):
            e.apply_batch([("delete", "t", i)])
        self.assertEqual([r["id"] for r in e.query_view("k")], list(range(1000, 1010)))
        top_elapsed = time.perf_counter() - start

        start = time.perf_counter()
        e = IVMEngine()
        e.create_table("t", ["id", "p", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "p": i % 500, "x": i % 100}) for i in range(20000)])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"],
                            "order_by": [("x", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None), "rs": ("RUNNING_SUM", "x"),
                                        "lag": ("LAG", "x")}})
        for i in range(1000):
            e.apply_batch([("update", "t", i, {"x": (i + 1) % 100})])
        self.assertEqual(len(e.query_view("w")), 20000)
        window_elapsed = time.perf_counter() - start

        start = time.perf_counter()
        e = self.recursive_engine([1], {i: (i, i + 1) for i in range(1, 2000)})
        for _ in range(150):
            e.apply_batch([("delete", "edges", 1000)])
            e.apply_batch([("insert", "edges", {"eid": 1000, "src": 1000, "dst": 1001})])
        self.assertEqual(len(e.query_view("R")), 2000)
        recursive_elapsed = time.perf_counter() - start

        # Generous ceilings avoid flaky timing assertions while still catching
        # accidental quadratic/full-view recomputation on these workloads.
        self.assertLess(filter_elapsed, 20.0)
        self.assertLess(top_elapsed, 10.0)
        self.assertLess(window_elapsed, 20.0)
        self.assertLess(recursive_elapsed, 20.0)
        print("scale timings: filter=%.3fs top_k=%.3fs window=%.3fs recursive=%.3fs" %
              (filter_elapsed, top_elapsed, window_elapsed, recursive_elapsed))


if __name__ == "__main__":
    unittest.main(verbosity=2)
