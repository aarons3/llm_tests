"""Standard-library verification suite for ivm_engine.

The randomized test uses a fresh engine with full materialization as an
independent oracle after every batch.  The scale tests are deliberately
correctness-first; their timings are printed as benchmarks rather than used as
brittle unit-test assertions.
"""

from collections import Counter
import random
import time
import unittest

from ivm_engine import (
    IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError,
)


def frozen(value):
    if value is None:
        return ("null",)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        return ("number", value)
    return (type(value).__name__, value)


def bag(rows):
    """Order-independent, type-safe bag representation for oracle comparisons."""
    return Counter(tuple((key, frozen(value)) for key, value in sorted(row.items()))
                   for row in rows)


def assert_bag(test, actual, expected):
    test.assertEqual(bag(actual), bag(expected))


class EngineTestCase(unittest.TestCase):
    def make_table(self, engine, name="t", columns=("id", "x"), pk="id"):
        engine.create_table(name, list(columns), pk)

    def test_schema_constraints_atomicity_and_defensive_copying(self):
        e = IVMEngine()
        with self.assertRaises(SchemaError):
            e.create_table("", ["id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", [], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id", "id"], "id")
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id", "x"], "missing")
        self.make_table(e)
        with self.assertRaises(SchemaError):
            e.create_table("t", ["id"], "id")
        self.assertEqual(e.apply_batch([]), 1)
        self.assertEqual(e.apply_batch([("insert", "t", {"id": 1, "x": 10})]), 2)
        e.create_view("v", {"op": "project", "source": "t",
                            "columns": {"id": "id", "x": "x"}})
        log = []
        e.subscribe("v", lambda name, delta: log.append((name, delta)))

        # A valid operation followed by an invalid one must not leak the first.
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 2, "x": 20}),
                           ("delete", "t", 999)])
        self.assertEqual(e.version, 2)
        self.assertEqual(log, [])
        assert_bag(self, e.query_view("v"), [{"id": 1, "x": 10}])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 2, "x": 20}),
                           ("insert", "t", {"id": 2, "x": 21})])
        self.assertEqual(e.version, 2)

        # Sequential intra-batch operations have a zero net transition.
        self.assertEqual(e.apply_batch([("insert", "t", {"id": 2, "x": 20}),
                                        ("update", "t", 2, {"x": 21}),
                                        ("delete", "t", 2)]), 3)
        self.assertEqual(log, [])
        assert_bag(self, e.query_view("v"), [{"id": 1, "x": 10}])

        # Input and result dictionaries are detached from internal state.
        source = {"id": 3, "x": 30}
        e.apply_batch([("insert", "t", source)])
        source["x"] = 999
        result = e.query_view("v")
        result[0]["x"] = 888
        assert_bag(self, e.query_view("v"),
                   [{"id": 1, "x": 10}, {"id": 3, "x": 30}])

        # Primary-key type safety and same-key updates.
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 1.0, "x": 1})])
        e.apply_batch([("insert", "t", {"id": True, "x": 1})])
        e.apply_batch([("update", "t", 1, {"id": 1.0, "x": 11})])
        assert_bag(self, e.query_view("v"),
                   [{"id": 1.0, "x": 11}, {"id": 3, "x": 30}, {"id": True, "x": 1}])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update", "t", 1, {"id": True})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"x": 1})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("insert", "t", {"id": 8, "unknown": 1})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("unknown", "t", 1)])

    def test_filter_project_distinct_and_null_semantics(self):
        e = IVMEngine()
        self.make_table(e, columns=("id", "x"))
        e.apply_batch([("insert", "t", {"id": 1, "x": None}),
                       ("insert", "t", {"id": 2, "x": 1}),
                       ("insert", "t", {"id": 3, "x": 2}),
                       ("insert", "t", {"id": 4, "x": True}),
                       ("insert", "t", {"id": 5, "x": 0})])
        e.create_view("nulls", {"op": "filter", "source": "t",
                                "where": [("x", "IS NULL", None)]})
        e.create_view("notnull", {"op": "filter", "source": "t",
                                  "where": [("x", "IS NOT NULL", None)]})
        e.create_view("eq", {"op": "filter", "source": "t", "where": [("x", "=", 1)]})
        e.create_view("ne", {"op": "filter", "source": "t", "where": [("x", "!=", 1)]})
        e.create_view("in", {"op": "filter", "source": "t", "where": [("x", "IN", [1, None])]})
        assert_bag(self, e.query_view("nulls"), [{"id": 1, "x": None}])
        self.assertEqual(len(e.query_view("notnull")), 4)
        assert_bag(self, e.query_view("eq"), [{"id": 2, "x": 1}])
        assert_bag(self, e.query_view("ne"),
                   [{"id": 3, "x": 2}, {"id": 4, "x": True}, {"id": 5, "x": 0}])
        assert_bag(self, e.query_view("in"), [{"id": 2, "x": 1}])
        with self.assertRaises(SchemaError):
            e.create_view("bad_in", {"op": "filter", "source": "t",
                                     "where": [("x", "IN", 1)]})

        e.create_view("p", {"op": "project", "source": "t", "columns": {
            "id": "id",
            "add": ("add", ("col", "x"), ("lit", 2)),
            "sub": ("sub", ("col", "x"), ("lit", 1)),
            "mul": ("mul", ("col", "x"), ("lit", 3)),
            "div": ("div", ("col", "x"), ("lit", 0)),
            "co": ("coalesce", ("col", "x"), ("lit", 7)),
        }})
        rows = {row["id"]: row for row in e.query_view("p")}
        self.assertIsNone(rows[1]["add"])
        self.assertEqual(rows[2]["add"], 3)
        self.assertEqual(rows[2]["sub"], 0)
        self.assertEqual(rows[2]["mul"], 3)
        self.assertIsNone(rows[2]["div"])
        self.assertEqual(rows[1]["co"], 7)
        self.assertEqual(rows[4]["co"], True)

        e.create_view("u", {"op": "union_all", "sources": ["t", "t"]})
        e.create_view("d", {"op": "distinct", "source": "u"})
        self.assertEqual(len(e.query_view("u")), 10)
        self.assertEqual(len(e.query_view("d")), 5)
        e.apply_batch([("delete", "t", 2)])
        self.assertEqual(len(e.query_view("u")), 8)
        self.assertEqual(len(e.query_view("d")), 4)

    def test_join_types_null_padding_and_self_join(self):
        e = IVMEngine()
        self.make_table(e, "l", ("id", "x"))
        self.make_table(e, "r", ("id", "y"))
        e.apply_batch([("insert", "l", {"id": 1, "x": 1}),
                       ("insert", "l", {"id": 2, "x": None}),
                       ("insert", "l", {"id": 3, "x": 2}),
                       ("insert", "r", {"id": 10, "y": 1}),
                       ("insert", "r", {"id": 11, "y": 1})])
        specs = {}
        for how in ("inner", "left", "semi", "anti"):
            spec = {"op": "join", "left": "l", "right": "r", "on": [("x", "y")],
                    "how": how, "left_prefix": "l_", "right_prefix": "r_"}
            specs[how] = spec
            e.create_view(how, spec)
        self.assertEqual(len(e.query_view("inner")), 2)
        assert_bag(self, e.query_view("left"), [
            {"l_id": 1, "l_x": 1, "r_id": 10, "r_y": 1},
            {"l_id": 1, "l_x": 1, "r_id": 11, "r_y": 1},
            {"l_id": 2, "l_x": None, "r_id": None, "r_y": None},
            {"l_id": 3, "l_x": 2, "r_id": None, "r_y": None},
        ])
        assert_bag(self, e.query_view("semi"), [{"l_id": 1, "l_x": 1}])
        assert_bag(self, e.query_view("anti"),
                   [{"l_id": 2, "l_x": None}, {"l_id": 3, "l_x": 2}])

        # Both sides change in one batch; NULL-padding flips are coalesced.
        e.apply_batch([("update", "l", 1, {"x": 2}),
                       ("update", "r", 10, {"y": 2}),
                       ("delete", "r", 11)])
        assert_bag(self, e.query_view("inner"),
                   [{"l_id": 1, "l_x": 2, "r_id": 10, "r_y": 2},
                    {"l_id": 3, "l_x": 2, "r_id": 10, "r_y": 2}])
        assert_bag(self, e.query_view("semi"),
                   [{"l_id": 1, "l_x": 2}, {"l_id": 3, "l_x": 2}])
        assert_bag(self, e.query_view("anti"), [{"l_id": 2, "l_x": None}])

        # A self-join may use different left and right key columns.
        self.make_table(e, "s", ("id", "a", "b"))
        e.apply_batch([("insert", "s", {"id": 1, "a": 1, "b": 2}),
                       ("insert", "s", {"id": 2, "a": 2, "b": 1}),
                       ("insert", "s", {"id": 3, "a": 1, "b": 1})])
        e.create_view("self", {"op": "join", "left": "s", "right": "s",
                               "on": [("a", "b")], "left_prefix": "l_",
                               "right_prefix": "r_"})
        self.assertEqual(len(e.query_view("self")), 5)
        e.apply_batch([("update", "s", 1, {"a": 2})])
        self.assertEqual(len(e.query_view("self")), 4)

    def test_aggregate_union_having_and_empty_groups(self):
        e = IVMEngine()
        self.make_table(e, columns=("id", "g", "x"))
        e.create_view("global", {"op": "aggregate", "source": "t", "group_by": [],
                                 "aggs": {"n": ("COUNT", "*"), "c": ("COUNT", "x"),
                                          "s": ("SUM", "x"), "a": ("AVG", "x"),
                                          "mn": ("MIN", "x"), "mx": ("MAX", "x")}})
        assert_bag(self, e.query_view("global"),
                   [{"n": 0, "c": 0, "s": None, "a": None, "mn": None, "mx": None}])
        e.apply_batch([("insert", "t", {"id": 1, "g": None, "x": None}),
                       ("insert", "t", {"id": 2, "g": None, "x": 2}),
                       ("insert", "t", {"id": 3, "g": 1, "x": 4})])
        assert_bag(self, e.query_view("global"),
                   [{"n": 3, "c": 2, "s": 6, "a": 3.0, "mn": 2, "mx": 4}])
        e.create_view("grouped", {"op": "aggregate", "source": "t", "group_by": ["g"],
                                  "aggs": {"n": ("count", "*"), "s": ("sum", "x")},
                                  "having": [("n", ">=", 2)]})
        assert_bag(self, e.query_view("grouped"), [{"g": None, "n": 2, "s": 2}])
        e.apply_batch([("delete", "t", 1), ("delete", "t", 2)])
        self.assertEqual(e.query_view("grouped"), [])
        assert_bag(self, e.query_view("global"),
                   [{"n": 1, "c": 1, "s": 4, "a": 4.0, "mn": 4, "mx": 4}])
        e.apply_batch([("delete", "t", 3)])
        assert_bag(self, e.query_view("global"),
                   [{"n": 0, "c": 0, "s": None, "a": None, "mn": None, "mx": None}])

        e.create_view("u", {"op": "union_all", "sources": ["t", "t"]})
        e.create_view("gu", {"op": "aggregate", "source": "u", "group_by": [],
                             "aggs": {"n": ("COUNT", "*")}})
        # The table is empty now, but union still has the correct empty bag.
        self.assertEqual(e.query_view("gu"), [{"n": 0}])
        with self.assertRaises(SchemaError):
            e.create_view("bad_union", {"op": "union_all", "sources": ["t", "global"]})

    def test_recursive_dred_cycles_and_alternate_paths(self):
        e = IVMEngine()
        self.make_table(e, "nodes", ("id",))
        e.create_table("edges", ["eid", "src", "dst"], "eid")
        spec = {"op": "recursive_union", "base": "nodes", "step_right": "edges",
                "on": [("id", "src")], "project": {"id": ("col", "step_dst")},
                "max_iterations": 50}
        e.apply_batch([("insert", "nodes", {"id": 1}),
                       ("insert", "edges", {"eid": 1, "src": 1, "dst": 2}),
                       ("insert", "edges", {"eid": 2, "src": 2, "dst": 1})])
        e.create_view("reach", spec)
        assert_bag(self, e.query_view("reach"), [{"id": 1}, {"id": 2}])
        # A self-supporting cycle must be completely retracted with its base.
        e.apply_batch([("delete", "nodes", 1)])
        self.assertEqual(e.query_view("reach"), [])

        # An alternate base/path keeps the cycle alive after the first base goes.
        e.apply_batch([("insert", "nodes", {"id": 1}),
                       ("insert", "nodes", {"id": 3}),
                       ("insert", "edges", {"eid": 3, "src": 3, "dst": 2})])
        assert_bag(self, e.query_view("reach"),
                   [{"id": 1}, {"id": 2}, {"id": 3}])
        e.apply_batch([("delete", "nodes", 1)])
        assert_bag(self, e.query_view("reach"),
                   [{"id": 1}, {"id": 2}, {"id": 3}])
        e.apply_batch([("delete", "edges", 3)])
        assert_bag(self, e.query_view("reach"), [{"id": 3}])

        # A self-loop alone does not create unsupported facts.
        e.apply_batch([("insert", "edges", {"eid": 4, "src": 3, "dst": 3})])
        assert_bag(self, e.query_view("reach"), [{"id": 3}])
        e.apply_batch([("delete", "nodes", 3)])
        self.assertEqual(e.query_view("reach"), [])

    def test_partitioned_window_functions(self):
        e = IVMEngine()
        self.make_table(e, columns=("id", "p", "x"))
        e.apply_batch([
            ("insert", "t", {"id": 1, "p": 0, "x": None}),
            ("insert", "t", {"id": 2, "p": 0, "x": 1}),
            ("insert", "t", {"id": 3, "p": 0, "x": 1}),
            ("insert", "t", {"id": 4, "p": 0, "x": 2}),
            ("insert", "t", {"id": 5, "p": 1, "x": 10}),
            ("insert", "t", {"id": 6, "p": None, "x": 5}),
        ])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"],
                            "order_by": [("x", "ASC")], "windows": {
                                "rn": ("ROW_NUMBER", None), "rank": ("RANK", None),
                                "dense": ("DENSE_RANK", None),
                                "sum": ("RUNNING_SUM", "x"), "lag": ("LAG", "x"),
                                "lead": ("LEAD", "x")}})
        rows = {row["id"]: row for row in e.query_view("w", [("rn", "ASC")])}
        # Partition zero is ordered by x, with NULL last; ids break the x=1 tie.
        self.assertEqual(rows[2]["rn"], 1)
        self.assertEqual(rows[3]["rn"], 2)
        self.assertEqual(rows[2]["rank"], rows[3]["rank"])
        self.assertEqual(rows[2]["dense"], rows[3]["dense"])
        self.assertEqual(rows[4]["sum"], 4)
        self.assertEqual(rows[4]["lag"], 1)
        self.assertEqual(rows[1]["sum"], 4)
        self.assertEqual(rows[5]["rn"], 1)
        self.assertEqual(rows[6]["rn"], 1)

        before = {row["id"]: row for row in e.query_view("w")}
        e.apply_batch([("update", "t", 4, {"x": 3})])
        after = {row["id"]: row for row in e.query_view("w")}
        self.assertEqual(before[5], after[5])
        self.assertEqual(before[6], after[6])
        self.assertEqual(after[4]["sum"], 5)

        # Bag multiplicity is preserved and duplicate rows get consecutive
        # ROW_NUMBERs but share RANK/DENSE_RANK.
        e.create_view("u", {"op": "union_all", "sources": ["t", "t"]})
        e.create_view("wu", {"op": "window", "source": "u", "partition_by": [],
                             "order_by": [("id", "ASC")],
                             "windows": {"rn": ("ROW_NUMBER", None),
                                         "rank": ("RANK", None)}})
        self.assertEqual(len(e.query_view("wu")), 12)
        duplicate_ranks = [row for row in e.query_view("wu") if row["id"] == 2]
        self.assertEqual(len(duplicate_ranks), 2)
        self.assertEqual(duplicate_ranks[0]["rank"], duplicate_ranks[1]["rank"])
        self.assertNotEqual(duplicate_ranks[0]["rn"], duplicate_ranks[1]["rn"])

    def test_top_k_promotion_partitions_and_multiplicity(self):
        e = IVMEngine()
        self.make_table(e, columns=("id", "p", "x"))
        e.apply_batch([("insert", "t", {"id": i, "p": i % 2, "x": i})
                       for i in range(20)])
        e.create_view("k", {"op": "top_k", "source": "t", "partition_by": [],
                            "order_by": [("x", "ASC")], "k": 3})
        self.assertEqual([row["id"] for row in e.query_view("k", [("x", "ASC")])], [0, 1, 2])
        for i in range(5):
            e.apply_batch([("delete", "t", i)])
        self.assertEqual([row["id"] for row in e.query_view("k", [("x", "ASC")])], [5, 6, 7])
        e.create_view("kp", {"op": "top_k", "source": "t", "partition_by": ["p"],
                             "order_by": [("x", "DESC")], "k": 2})
        self.assertEqual(len(e.query_view("kp")), 4)
        e.create_view("u", {"op": "union_all", "sources": ["t", "t"]})
        e.create_view("ku", {"op": "top_k", "source": "u", "partition_by": [],
                             "order_by": [("x", "ASC")], "k": 4})
        self.assertEqual([row["id"] for row in e.query_view("ku", [("x", "ASC")])], [5, 5, 6, 6])
        e.apply_batch([("delete", "t", 5)])
        # Both references in union_all observe the base-table deletion.
        self.assertEqual([row["id"] for row in e.query_view("ku", [("x", "ASC")])], [6, 6, 7, 7])

    def test_subscriptions_topological_coalescing_and_dependencies(self):
        e = IVMEngine()
        self.make_table(e)
        e.apply_batch([("insert", "t", {"id": 1, "x": 1})])
        e.create_view("a", {"op": "project", "source": "t",
                            "columns": {"id": "id", "x": "x"}})
        e.create_view("b", {"op": "project", "source": "t",
                            "columns": {"id": "id", "x": "x"}})
        e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        e.create_view("v", {"op": "project", "source": "u",
                            "columns": {"id": "id", "x": "x"}})
        events = []
        e.subscribe("a", lambda name, delta: events.append(("a", delta)))
        e.subscribe("v", lambda name, delta: events.append(("v", delta)))
        e.apply_batch([("update", "t", 1, {"x": 2})])
        self.assertEqual([name for name, _ in events], ["a", "v"])
        downstream = events[1][1]
        self.assertEqual(len(downstream), 2)
        self.assertEqual({weight for weight, _ in downstream}, {-2, 2})
        self.assertEqual(len({tuple(sorted(row.items())) for _, row in downstream}), 2)
        events.clear()
        e.apply_batch([("insert", "t", {"id": 2, "x": 2}), ("delete", "t", 2)])
        self.assertEqual(events, [])
        with self.assertRaises(DependencyError):
            e.drop_view("a")
        e.drop_view("v")
        e.drop_view("u")
        e.drop_view("b")
        e.drop_view("a")
        with self.assertRaises(SchemaError):
            e.drop_view("a")

    def test_randomized_differential_oracle_all_operators(self):
        # Each iteration compares the incremental engine with a newly created
        # engine whose views are fully materialized from the final base rows.
        for seed in range(12):
            random.seed(seed)
            e = IVMEngine()
            e.create_table("t", ["id", "x", "g"], "id")
            e.create_table("r", ["id", "y"], "id")
            e.create_table("nodes", ["id"], "id")
            e.create_table("edges", ["eid", "src", "dst"], "eid")
            specs = [
                ("f", {"op": "filter", "source": "t", "where": [("x", ">=", 0)]}),
                ("p", {"op": "project", "source": "f", "columns": {
                    "id": "id", "x": "x", "z": ("add", ("col", "x"), ("lit", 1))}}),
                ("d", {"op": "distinct", "source": "p"}),
                ("a", {"op": "aggregate", "source": "t", "group_by": ["g"],
                       "aggs": {"n": ("COUNT", "*"), "s": ("SUM", "x"),
                                "mn": ("MIN", "x"), "mx": ("MAX", "x")}}),
                ("ag", {"op": "aggregate", "source": "t", "group_by": [],
                        "aggs": {"n": ("COUNT", "*"), "s": ("SUM", "x")}}),
                ("u", {"op": "union_all", "sources": ["t", "t"]}),
            ]
            for how in ("inner", "left", "semi", "anti"):
                specs.append(("j" + how, {"op": "join", "left": "t", "right": "r",
                                           "on": [("x", "y")], "how": how,
                                           "left_prefix": "l_", "right_prefix": "r_"}))
            specs.extend([
                ("sj", {"op": "join", "left": "t", "right": "t", "on": [("x", "x")],
                        "left_prefix": "l_", "right_prefix": "r_"}),
                ("w", {"op": "window", "source": "t", "partition_by": ["g"],
                       "order_by": [("x", "ASC")], "windows": {
                           "rn": ("ROW_NUMBER", None), "rank": ("RANK", None),
                           "sum": ("RUNNING_SUM", "x"), "lag": ("LAG", "x")}}),
                ("k", {"op": "top_k", "source": "t", "partition_by": ["g"],
                       "order_by": [("x", "DESC")], "k": 3}),
                ("rec", {"op": "recursive_union", "base": "nodes", "step_right": "edges",
                         "on": [("id", "src")], "project": {"id": ("col", "step_dst")},
                         "max_iterations": 100}),
            ])
            for name, spec in specs:
                e.create_view(name, spec)
            tables = {"t": {}, "r": {}, "nodes": {}, "edges": {}}
            next_id = 1
            next_edge = 1
            for step in range(18):
                ops = []
                for _ in range(random.randint(1, 4)):
                    table = random.choice(list(tables))
                    current = tables[table]
                    action = random.choice(("insert", "update", "delete"))
                    if action == "insert" or not current:
                        if table == "edges":
                            row = {"eid": next_edge, "src": random.randrange(7),
                                   "dst": random.randrange(7)}
                            next_edge += 1
                        elif table == "nodes":
                            choices = [i for i in range(7) if i not in current]
                            if not choices:
                                continue
                            row = {"id": random.choice(choices)}
                        elif table == "t":
                            row = {"id": next_id, "x": random.choice((None, -1, 0, 1, 2, True, 1.0)),
                                   "g": random.choice((None, 0, 1, 2))}
                            next_id += 1
                        else:
                            row = {"id": next_id, "y": random.choice((None, -1, 0, 1, 2, True, 1.0))}
                            next_id += 1
                        ops.append(("insert", table, row))
                        current[row["id"] if table != "edges" else row["eid"]] = row
                    elif action == "update" and table != "nodes":
                        key = random.choice(list(current))
                        if table == "t":
                            col = random.choice(("x", "g"))
                            value = random.choice((None, -1, 0, 1, 2, True, 1.0)) if col == "x" else random.choice((None, 0, 1, 2))
                        elif table == "r":
                            col, value = "y", random.choice((None, -1, 0, 1, 2, True, 1.0))
                        else:
                            col, value = random.choice(("src", "dst")), random.randrange(7)
                        ops.append(("update", table, key, {col: value}))
                        current[key] = dict(current[key])
                        current[key][col] = value
                    elif action == "delete":
                        key = random.choice(list(current))
                        ops.append(("delete", table, key))
                        del current[key]
                e.apply_batch(ops)

                fresh = IVMEngine()
                fresh.create_table("t", ["id", "x", "g"], "id")
                fresh.create_table("r", ["id", "y"], "id")
                fresh.create_table("nodes", ["id"], "id")
                fresh.create_table("edges", ["eid", "src", "dst"], "eid")
                fresh_ops = []
                for table, rows in tables.items():
                    for row in rows.values():
                        fresh_ops.append(("insert", table, row))
                fresh.apply_batch(fresh_ops)
                for name, spec in specs:
                    fresh.create_view(name, spec)
                for name, _ in specs:
                    assert_bag(self, e.query_view(name), fresh.query_view(name))


class ScaleBenchmarkTests(unittest.TestCase):
    def test_scale_filter_aggregate_and_top_k(self):
        e = IVMEngine()
        e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i % 100}) for i in range(50000)])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">=", 0)]})
        e.create_view("p", {"op": "project", "source": "f", "columns": {"id": "id", "x": "x"}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        e.create_view("a", {"op": "aggregate", "source": "t", "group_by": [],
                            "aggs": {"mn": ("MIN", "x"), "mx": ("MAX", "x")}})
        e.create_view("k", {"op": "top_k", "source": "t", "partition_by": [],
                            "order_by": [("id", "ASC")], "k": 10})
        start = time.perf_counter()
        for i in range(1000):
            e.apply_batch([("delete", "t", i)])
        elapsed = time.perf_counter() - start
        self.assertEqual(len(e.query_view("d")), 49000)
        self.assertEqual([row["id"] for row in e.query_view("k", [("id", "ASC")])],
                         list(range(1000, 1010)))
        print("scale filter/aggregate/top-k mutations: %.3fs" % elapsed)

    def test_scale_window_and_join(self):
        e = IVMEngine()
        e.create_table("t", ["id", "p", "x"], "id")
        e.create_table("r", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "p": i % 500, "x": i % 100})
                       for i in range(20000)])
        e.apply_batch([("insert", "r", {"id": i, "x": i % 100}) for i in range(20000)])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["p"],
                            "order_by": [("x", "ASC")],
                            "windows": {"rn": ("ROW_NUMBER", None),
                                        "sum": ("RUNNING_SUM", "x")}})
        e.create_view("j", {"op": "join", "left": "t", "right": "r", "on": [("x", "x")],
                            "how": "semi", "left_prefix": "l_", "right_prefix": "r_"})
        start = time.perf_counter()
        for i in range(1000):
            e.apply_batch([("update", "t", i, {"x": i % 100 + 1})])
        elapsed = time.perf_counter() - start
        self.assertEqual(len(e.query_view("w")), 20000)
        print("scale window/join mutations: %.3fs" % elapsed)

    def test_scale_recursive_graph(self):
        e = IVMEngine()
        e.create_table("nodes", ["id"], "id")
        e.create_table("edges", ["eid", "src", "dst"], "eid")
        e.apply_batch([("insert", "nodes", {"id": i}) for i in range(2000)])
        e.apply_batch([("insert", "edges", {"eid": i, "src": i, "dst": (i + 1) % 2000})
                       for i in range(2000)])
        e.create_view("reach", {"op": "recursive_union", "base": "nodes", "step_right": "edges",
                                "on": [("id", "src")], "project": {"id": ("col", "step_dst")},
                                "max_iterations": 3000})
        start = time.perf_counter()
        for i in range(300):
            e.apply_batch([("delete", "edges", i)])
            e.apply_batch([("insert", "edges", {"eid": 3000 + i, "src": i, "dst": (i + 1) % 2000})])
        elapsed = time.perf_counter() - start
        self.assertEqual(len(e.query_view("reach")), 2000)
        print("scale recursive mutations: %.3fs" % elapsed)


if __name__ == "__main__":
    unittest.main(verbosity=2)
