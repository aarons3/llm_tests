#!/usr/bin/env python3
"""Hidden automated grader for Benchmark #1: Incremental View Maintenance (IVM) Engine (v2.1).

56 tests across 4 tiers:
  - Tier 1: Core Operators & Schemas (13 tests)
  - Tier 2: Adversarial Edge Cases & Interactions (18 tests)
  - Tier 3: Randomized Differential Oracle Fuzzing (14 tests)
  - Tier 4: Scale & O(Delta) Complexity Cliffs (11 tests)

Usage:
    python benchmarks/ivm_engine/grader.py --json <run_dir>
    python benchmarks/ivm_engine/grader.py <run_dir_1> [<run_dir_2> ...]
"""

from __future__ import annotations

import argparse
import importlib
import json
import math
import os
import random
import sys
import time
import traceback
import unittest
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any


# ---------------------------------------------------------------------------
# Strict value helpers & independent naive full-recompute oracle
# ---------------------------------------------------------------------------

def _is_num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _norm_key_val(v: Any) -> tuple[int, Any]:
    """Type-safe hashable key keeping bool distinct from int/float, while 1 == 1.0."""
    if v is None:
        return (0, None)
    if isinstance(v, bool):
        return (1, v)
    if _is_num(v):
        fv = float(v)
        if fv == 0.0:
            fv = 0.0  # normalize -0.0
        return (2, fv)
    return (3, v)


def _val_eq(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return False
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if _is_num(a) and _is_num(b):
        return float(a) == float(b)
    return type(a) is type(b) and a == b


def _eval_pred(row: dict[str, Any], pred: tuple[Any, ...]) -> bool:
    col, op, val = pred
    rv = row[col]
    if op == "IS NULL":
        return rv is None
    if op == "IS NOT NULL":
        return rv is not None
    if rv is None:
        return False
    if op == "IN":
        return any(_val_eq(rv, x) for x in val if x is not None)
    if val is None:
        return False
    if op == "=":
        return _val_eq(rv, val)
    if op == "!=":
        return not _val_eq(rv, val)
    if isinstance(rv, bool) or isinstance(val, bool):
        return False
    if op == "<":
        return rv < val
    if op == "<=":
        return rv <= val
    if op == ">":
        return rv > val
    if op == ">=":
        return rv >= val
    raise ValueError(f"Unknown op {op}")


def _eval_expr(row: dict[str, Any], expr: Any) -> Any:
    if isinstance(expr, str):
        return row[expr]
    tag = expr[0]
    if tag == "col":
        return row[expr[1]]
    if tag == "lit":
        return expr[1]
    if tag == "coalesce":
        for sub in expr[1:]:
            v = _eval_expr(row, sub)
            if v is not None:
                return v
        return None
    a = _eval_expr(row, expr[1])
    b = _eval_expr(row, expr[2])
    if a is None or b is None:
        return None
    if tag == "add":
        return a + b
    if tag == "sub":
        return a - b
    if tag == "mul":
        return a * b
    if tag == "div":
        if b == 0:
            return None
        return a / b
    raise ValueError(f"Unknown expr {expr}")


def _row_signature(row: dict[str, Any], cols: list[str]) -> tuple[Any, ...]:
    """Canonical hashable row signature with float rounding tolerance handled cleanly."""
    out = []
    for c in cols:
        v = row[c]
        if v is None:
            out.append((0, None))
        elif isinstance(v, bool):
            out.append((1, v))
        elif _is_num(v):
            fv = float(v)
            if fv == 0.0:
                fv = 0.0
            out.append((2, round(fv, 9)))
        else:
            out.append((3, v))
    return tuple(out)


class _NullSort:
    def __lt__(self, other: object) -> bool:
        return False
    def __eq__(self, other: object) -> bool:
        return isinstance(other, _NullSort)


class _FwdSort:
    __slots__ = ("v",)
    def __init__(self, v: Any) -> None:
        self.v = v
    def __lt__(self, other: _FwdSort) -> bool:
        return self.v < other.v


class _RevSort:
    __slots__ = ("v",)
    def __init__(self, v: Any) -> None:
        self.v = v
    def __lt__(self, other: _RevSort) -> bool:
        return self.v > other.v


def _sort_rows_std(rows: list[dict[str, Any]], cols: list[str], order_by: list[tuple[str, str]]) -> list[dict[str, Any]]:
    out = list(rows)
    spec: list[tuple[str, bool]] = []
    used = set()
    for c, d in order_by:
        spec.append((c, d.upper() == "DESC"))
        used.add(c)
    for c in cols:
        if c not in used:
            spec.append((c, False))
    for col, is_desc in reversed(spec):
        if is_desc:
            out.sort(key=lambda r, c=col: (0, _NullSort()) if r[c] is None else (1, _RevSort(r[c])))
        else:
            out.sort(key=lambda r, c=col: (1, _NullSort()) if r[c] is None else (0, _FwdSort(r[c])))
    return out


class NaiveOracle:
    """Completely independent, dead-simple full-recompute oracle."""

    def __init__(self) -> None:
        self.tables: dict[str, dict[str, Any]] = {}
        self.views: dict[str, dict[str, Any]] = {}
        self.view_order: list[str] = []

    def create_table(self, name: str, columns: list[str], primary_key: str) -> None:
        self.tables[name] = {
            "columns": list(columns),
            "pk": primary_key,
            "rows": {},  # pk -> dict
        }

    def create_view(self, name: str, spec: dict[str, Any]) -> None:
        self.views[name] = spec
        self.view_order.append(name)

    def drop_view(self, name: str) -> None:
        del self.views[name]
        self.view_order.remove(name)

    def apply_batch(self, ops: list[tuple[Any, ...]]) -> None:
        # Assume validated; apply on snapshot copy so rollback matches engine
        backup = {
            t: {k: dict(v) for k, v in info["rows"].items()}
            for t, info in self.tables.items()
        }
        try:
            for op in ops:
                kind = op[0]
                tname = op[1]
                tinfo = self.tables[tname]
                pk_col = tinfo["pk"]
                rows = tinfo["rows"]
                if kind == "insert":
                    raw = op[2]
                    row = {c: raw.get(c, None) for c in tinfo["columns"]}
                    pk = row[pk_col]
                    if pk is None or pk in rows:
                        raise RuntimeError("bad insert")
                    rows[pk] = row
                elif kind == "update":
                    pk, upd = op[2], op[3]
                    if pk not in rows:
                        raise RuntimeError("bad update")
                    if pk_col in upd and upd[pk_col] != pk:
                        raise RuntimeError("pk change")
                    row = dict(rows[pk])
                    row.update(upd)
                    rows[pk] = row
                elif kind == "delete":
                    pk = op[2]
                    if pk not in rows:
                        raise RuntimeError("bad delete")
                    del rows[pk]
                else:
                    raise RuntimeError("bad op")
        except Exception:
            for t, b in backup.items():
                self.tables[t]["rows"] = b
            raise

    def columns_of(self, name: str) -> list[str]:
        if name in self.tables:
            return list(self.tables[name]["columns"])
        spec = self.views[name]
        op = spec["op"]
        if op in ("filter", "distinct", "top_k"):
            return self.columns_of(spec["source"])
        if op == "project":
            return list(spec["columns"].keys())
        if op == "join":
            lp = spec.get("left_prefix", "")
            rp = spec.get("right_prefix", "")
            how = spec.get("how", "inner")
            if how in ("semi", "anti"):
                return [lp + c for c in self.columns_of(spec["left"])]
            return [lp + c for c in self.columns_of(spec["left"])] + [
                rp + c for c in self.columns_of(spec["right"])
            ]
        if op == "aggregate":
            return list(spec["group_by"]) + list(spec["aggs"].keys())
        if op == "union_all":
            return self.columns_of(spec["sources"][0])
        if op == "recursive_union":
            return self.columns_of(spec["base"])
        if op == "window":
            return self.columns_of(spec["source"]) + list(spec["windows"].keys())
        raise ValueError(op)

    def eval_source(self, name: str) -> list[dict[str, Any]]:
        if name in self.tables:
            return [dict(r) for r in self.tables[name]["rows"].values()]
        return self.eval_view(name)

    def eval_view(self, name: str) -> list[dict[str, Any]]:
        spec = self.views[name]
        op = spec["op"]
        if op == "filter":
            src = self.eval_source(spec["source"])
            where = spec.get("where") or []
            return [dict(r) for r in src if all(_eval_pred(r, p) for p in where)]
        if op == "project":
            src = self.eval_source(spec["source"])
            cols = spec["columns"]
            return [{k: _eval_expr(r, e) for k, e in cols.items()} for r in src]
        if op == "distinct":
            src = self.eval_source(spec["source"])
            cols = self.columns_of(name)
            seen = set()
            out = []
            for r in src:
                sig = _row_signature(r, cols)
                if sig not in seen:
                    seen.add(sig)
                    out.append(dict(r))
            return out
        if op == "join":
            lrows = self.eval_source(spec["left"])
            rrows = self.eval_source(spec["right"])
            lcols = self.columns_of(spec["left"])
            rcols = self.columns_of(spec["right"])
            lp = spec.get("left_prefix", "")
            rp = spec.get("right_prefix", "")
            how = spec.get("how", "inner")
            on = spec["on"]
            # Index right by normalized join keys
            rindex: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
            for rr in rrows:
                if all(rr[rc] is not None for _, rc in on):
                    k = tuple(_norm_key_val(rr[rc]) for _, rc in on)
                    rindex[k].append(rr)
            out = []
            for lr in lrows:
                if all(lr[lc] is not None for lc, _ in on):
                    k = tuple(_norm_key_val(lr[lc]) for lc, _ in on)
                    matches = rindex.get(k, [])
                else:
                    matches = []
                if how == "semi":
                    if matches:
                        out.append({lp + c: lr[c] for c in lcols})
                elif how == "anti":
                    if not matches:
                        out.append({lp + c: lr[c] for c in lcols})
                elif matches:
                    for rr in matches:
                        row = {lp + c: lr[c] for c in lcols}
                        for c in rcols:
                            row[rp + c] = rr[c]
                        out.append(row)
                elif how == "left":
                    row = {lp + c: lr[c] for c in lcols}
                    for c in rcols:
                        row[rp + c] = None
                    out.append(row)
            return out
        if op == "aggregate":
            src = self.eval_source(spec["source"])
            gb = spec["group_by"]
            aggs = spec["aggs"]
            having = spec.get("having") or []
            groups: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
            if not gb:
                groups[()] = src
            else:
                for r in src:
                    gk = tuple(_norm_key_val(r[c]) for c in gb)
                    groups[gk].append(r)
            out = []
            for gk, grows in groups.items():
                if gb and not grows:
                    continue
                res: dict[str, Any] = {}
                for i, c in enumerate(gb):
                    res[c] = grows[0][c]
                for out_c, (fn, col) in aggs.items():
                    fup = fn.upper()
                    if fup == "COUNT":
                        if col == "*":
                            res[out_c] = len(grows)
                        else:
                            res[out_c] = sum(1 for r in grows if r[col] is not None)
                    else:
                        vals = [r[col] for r in grows if r[col] is not None]
                        if not vals:
                            res[out_c] = None
                        elif fup == "SUM":
                            res[out_c] = sum(vals)
                        elif fup == "AVG":
                            res[out_c] = sum(vals) / len(vals)
                        elif fup == "MIN":
                            res[out_c] = min(vals)
                        elif fup == "MAX":
                            res[out_c] = max(vals)
                if all(_eval_pred(res, p) for p in having):
                    out.append(res)
            return out
        if op == "union_all":
            out = []
            for s in spec["sources"]:
                out.extend(self.eval_source(s))
            return out
        if op == "recursive_union":
            base_rows = self.eval_source(spec["base"])
            step_rows = self.eval_source(spec["step_right"])
            bcols = self.columns_of(spec["base"])
            scols = self.columns_of(spec["step_right"])
            rp = spec.get("rec_prefix", "rec_")
            sp = spec.get("step_prefix", "step_")
            on = spec["on"]
            proj = spec["project"]
            max_it = int(spec.get("max_iterations", 1000))
            sindex: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
            for sr in step_rows:
                if all(sr[sc] is not None for _, sc in on):
                    k = tuple(_norm_key_val(sr[sc]) for _, sc in on)
                    sindex[k].append(sr)
            known: dict[tuple[Any, ...], dict[str, Any]] = {}
            frontier: list[dict[str, Any]] = []
            for br in base_rows:
                sig = _row_signature(br, bcols)
                if sig not in known:
                    known[sig] = dict(br)
                    frontier.append(dict(br))
            for _ in range(max_it):
                if not frontier:
                    break
                nxt: list[dict[str, Any]] = []
                for rr in frontier:
                    if not all(rr[rc] is not None for rc, _ in on):
                        continue
                    k = tuple(_norm_key_val(rr[rc]) for rc, _ in on)
                    for sr in sindex.get(k, []):
                        comb = {rp + c: rr[c] for c in bcols}
                        for c in scols:
                            comb[sp + c] = sr[c]
                        derived = {oc: _eval_expr(comb, e) for oc, e in proj.items()}
                        sig = _row_signature(derived, bcols)
                        if sig not in known:
                            known[sig] = derived
                            nxt.append(derived)
                frontier = nxt
            return list(known.values())
        if op == "window":
            src = self.eval_source(spec["source"])
            scols = self.columns_of(spec["source"])
            pb = spec["partition_by"]
            ob = spec["order_by"]
            wins = spec["windows"]
            parts: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
            for r in src:
                pk = tuple(_norm_key_val(r[c]) for c in pb)
                parts[pk].append(r)
            out = []
            for prows in parts.values():
                ordered = _sort_rows_std(prows, scols, ob)
                n = len(ordered)
                ob_keys = [tuple(_norm_key_val(r[c]) for c, _ in ob) for r in ordered]
                # Precompute running sums per needed col
                rsums: dict[str, list[Any]] = {}
                for _, (fn, col) in wins.items():
                    if fn.upper() == "RUNNING_SUM" and col not in rsums:
                        acc = None
                        arr = []
                        for r in ordered:
                            v = r[col]
                            if v is not None:
                                acc = v if acc is None else acc + v
                            arr.append(acc)
                        rsums[col] = arr
                cur_rank = 1
                cur_dense = 0
                prev_ok = None
                for i, r in enumerate(ordered):
                    ok = ob_keys[i]
                    if i == 0 or ok != prev_ok:
                        cur_rank = i + 1
                        cur_dense += 1
                        prev_ok = ok
                    nr = dict(r)
                    for oc, (fn, col) in wins.items():
                        fu = fn.upper()
                        if fu == "ROW_NUMBER":
                            nr[oc] = i + 1
                        elif fu == "RANK":
                            nr[oc] = cur_rank
                        elif fu == "DENSE_RANK":
                            nr[oc] = cur_dense
                        elif fu == "RUNNING_SUM":
                            nr[oc] = rsums[col][i]
                        elif fu == "LAG":
                            nr[oc] = ordered[i - 1][col] if i > 0 else None
                        elif fu == "LEAD":
                            nr[oc] = ordered[i + 1][col] if i + 1 < n else None
                    out.append(nr)
            return out
        if op == "top_k":
            src = self.eval_source(spec["source"])
            scols = self.columns_of(spec["source"])
            pb = spec["partition_by"]
            ob = spec["order_by"]
            k = int(spec["k"])
            if k == 0:
                return []
            parts: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
            for r in src:
                pk = tuple(_norm_key_val(r[c]) for c in pb)
                parts[pk].append(r)
            out = []
            for prows in parts.values():
                ordered = _sort_rows_std(prows, scols, ob)
                out.extend(dict(r) for r in ordered[:k])
            return out
        raise ValueError(op)

    def bag_of(self, name: str) -> Counter:
        cols = self.columns_of(name)
        return Counter(_row_signature(r, cols) for r in self.eval_view(name))


def _load_module(target_dir: Path):
    mod_path = target_dir / "ivm_engine.py"
    if not mod_path.is_file():
        raise FileNotFoundError(f"ivm_engine.py not found in {target_dir}")
    for m in list(sys.modules):
        if m == "ivm_engine":
            del sys.modules[m]
    tstr = str(target_dir.resolve())
    if tstr in sys.path:
        sys.path.remove(tstr)
    sys.path.insert(0, tstr)
    importlib.invalidate_caches()
    return importlib.import_module("ivm_engine")


def _build_test_suite(mod: Any) -> tuple[unittest.TestSuite, dict[str, str]]:
    IVMEngine = mod.IVMEngine
    IVMError = mod.IVMError
    SchemaError = mod.SchemaError
    ConstraintError = mod.ConstraintError
    DependencyError = mod.DependencyError

    class BaseCase(unittest.TestCase):
        def assertBagEqual(self, actual: list[dict[str, Any]], expected: list[dict[str, Any]], cols: list[str], msg: str = "") -> None:
            ca = Counter(_row_signature(r, cols) for r in actual)
            ce = Counter(_row_signature(r, cols) for r in expected)
            self.assertEqual(ca, ce, msg or f"Bag mismatch:\nactual={actual[:8]}\nexpected={expected[:8]}")

        def assertMatchesOracle(self, eng: Any, oracle: NaiveOracle, view_names: list[str] | None = None, step_label: str = "") -> None:
            vnames = view_names if view_names is not None else list(oracle.view_order)
            for v in vnames:
                cols = oracle.columns_of(v)
                act = eng.query_view(v)
                exp = oracle.eval_view(v)
                self.assertBagEqual(act, exp, cols, f"View '{v}' mismatch at {step_label}")

    # ==================================================================
    # TIER 1: Core Operators & Schemas (10 tests)
    # ==================================================================
    class Tier1Core(BaseCase):
        def test_01_exports_and_schema_validation(self) -> None:
            self.assertTrue(issubclass(SchemaError, IVMError))
            self.assertTrue(issubclass(ConstraintError, IVMError))
            self.assertTrue(issubclass(DependencyError, IVMError))
            eng = IVMEngine()
            with self.assertRaises(SchemaError):
                eng.create_table("", ["id"], "id")
            with self.assertRaises(SchemaError):
                eng.create_table("t", [], "id")
            with self.assertRaises(SchemaError):
                eng.create_table("t", ["id", "id"], "id")
            with self.assertRaises(SchemaError):
                eng.create_table("t", ["a", "b"], "id")
            eng.create_table("t", ["id", "x"], "id")
            with self.assertRaises(SchemaError):
                eng.create_table("t", ["id"], "id")
            self.assertEqual(eng.table_columns("t"), ["id", "x"])
            with self.assertRaises(SchemaError):
                eng.table_columns("nope")

        def test_02_filter_all_ops_and_sql_nulls(self) -> None:
            eng = IVMEngine()
            eng.create_table("items", ["id", "cat", "price", "flag"], "id")
            eng.create_view("v_eq", {"op": "filter", "source": "items", "where": [("cat", "=", "a")]})
            eng.create_view("v_neq", {"op": "filter", "source": "items", "where": [("cat", "!=", "a")]})
            eng.create_view("v_null", {"op": "filter", "source": "items", "where": [("cat", "IS NULL", None)]})
            eng.create_view("v_notnull", {"op": "filter", "source": "items", "where": [("cat", "IS NOT NULL", None)]})
            eng.create_view("v_eq_none", {"op": "filter", "source": "items", "where": [("cat", "=", None)]})
            eng.create_view("v_in_none", {"op": "filter", "source": "items", "where": [("cat", "IN", ["a", None])]})
            eng.create_view("v_range", {"op": "filter", "source": "items", "where": [("price", ">=", 10), ("price", "<", 25)]})
            eng.create_view("v_bool", {"op": "filter", "source": "items", "where": [("price", "=", True)]})

            v1 = eng.apply_batch([
                ("insert", "items", {"id": 1, "cat": "a", "price": 10, "flag": True}),
                ("insert", "items", {"id": 2, "cat": "b", "price": 25, "flag": False}),
                ("insert", "items", {"id": 3, "cat": None, "price": 15, "flag": None}),
                ("insert", "items", {"id": 4, "cat": "a", "price": 1, "flag": True}),
            ])
            self.assertEqual(v1, 1)
            self.assertEqual([r["id"] for r in eng.query_view("v_eq", order_by=[("id", "ASC")])], [1, 4])
            # NULL must NOT match != "a"
            self.assertEqual([r["id"] for r in eng.query_view("v_neq")], [2])
            self.assertEqual([r["id"] for r in eng.query_view("v_null")], [3])
            self.assertEqual([r["id"] for r in eng.query_view("v_notnull", order_by=[("id", "ASC")])], [1, 2, 4])
            self.assertEqual(eng.query_view("v_eq_none"), [])
            self.assertEqual([r["id"] for r in eng.query_view("v_in_none", order_by=[("id", "ASC")])], [1, 4])
            self.assertEqual([r["id"] for r in eng.query_view("v_range", order_by=[("id", "ASC")])], [1, 3])
            # bool True != int 1
            self.assertEqual(eng.query_view("v_bool"), [])

        def test_03_project_expressions_and_bag_multiplicity(self) -> None:
            eng = IVMEngine()
            eng.create_table("sales", ["id", "qty", "unit", "disc"], "id")
            eng.create_view("v_proj", {
                "op": "project",
                "source": "sales",
                "columns": {
                    "net": ("sub", ("mul", ("col", "qty"), "unit"), ("coalesce", "disc", ("lit", 0))),
                    "ratio": ("div", "unit", "qty"),
                    "tag": ("lit", "ok"),
                },
            })
            eng.apply_batch([
                ("insert", "sales", {"id": 1, "qty": 2, "unit": 10, "disc": 3}),
                ("insert", "sales", {"id": 2, "qty": 2, "unit": 10, "disc": 3}),  # duplicate projection
                ("insert", "sales", {"id": 3, "qty": 0, "unit": 10, "disc": None}),
                ("insert", "sales", {"id": 4, "qty": None, "unit": 10, "disc": 1}),
            ])
            rows = eng.query_view("v_proj")
            self.assertEqual(len(rows), 4)
            expected = [
                {"net": 17, "ratio": 5.0, "tag": "ok"},
                {"net": 17, "ratio": 5.0, "tag": "ok"},
                {"net": 0, "ratio": None, "tag": "ok"},
                {"net": None, "ratio": None, "tag": "ok"},
            ]
            self.assertBagEqual(rows, expected, ["net", "ratio", "tag"])

        def test_04_distinct_reference_counting(self) -> None:
            eng = IVMEngine()
            eng.create_table("t", ["id", "k"], "id")
            eng.create_view("p", {"op": "project", "source": "t", "columns": {"k": "k"}})
            eng.create_view("d", {"op": "distinct", "source": "p"})
            eng.apply_batch([
                ("insert", "t", {"id": 1, "k": "x"}),
                ("insert", "t", {"id": 2, "k": "x"}),
                ("insert", "t", {"id": 3, "k": None}),
                ("insert", "t", {"id": 4, "k": None}),
            ])
            self.assertBagEqual(eng.query_view("d"), [{"k": "x"}, {"k": None}], ["k"])
            eng.apply_batch([("delete", "t", 1), ("delete", "t", 3)])
            self.assertBagEqual(eng.query_view("d"), [{"k": "x"}, {"k": None}], ["k"])
            eng.apply_batch([("delete", "t", 2)])
            self.assertBagEqual(eng.query_view("d"), [{"k": None}], ["k"])
            eng.apply_batch([("delete", "t", 4)])
            self.assertEqual(eng.query_view("d"), [])

        def test_05_inner_join_and_composite_keys(self) -> None:
            eng = IVMEngine()
            eng.create_table("a", ["id", "k1", "k2", "av"], "id")
            eng.create_table("b", ["id", "k1", "k2", "bv"], "id")
            with self.assertRaises(SchemaError):
                # Column collision without prefix
                eng.create_view("bad_j", {"op": "join", "left": "a", "right": "b", "on": [("k1", "k1")]})
            eng.create_view("j", {
                "op": "join",
                "left": "a",
                "right": "b",
                "on": [("k1", "k1"), ("k2", "k2")],
                "how": "inner",
                "left_prefix": "a_",
                "right_prefix": "b_",
            })
            eng.apply_batch([
                ("insert", "a", {"id": 1, "k1": 1, "k2": "x", "av": 10}),
                ("insert", "a", {"id": 2, "k1": 1, "k2": None, "av": 20}),
                ("insert", "b", {"id": 10, "k1": 1, "k2": "x", "bv": 100}),
                ("insert", "b", {"id": 11, "k1": 1, "k2": "x", "bv": 200}),
                ("insert", "b", {"id": 12, "k1": 1, "k2": None, "bv": 300}),
            ])
            rows = eng.query_view("j", order_by=[("b_id", "ASC")])
            self.assertEqual([(r["a_id"], r["b_id"]) for r in rows], [(1, 10), (1, 11)])

        def test_06_left_join_padding_and_retraction(self) -> None:
            eng = IVMEngine()
            eng.create_table("u", ["id", "dept"], "id")
            eng.create_table("d", ["id", "dept", "name"], "id")
            eng.create_view("lj", {
                "op": "join",
                "left": "u",
                "right": "d",
                "on": [("dept", "dept")],
                "how": "left",
                "left_prefix": "u_",
                "right_prefix": "d_",
            })
            eng.apply_batch([
                ("insert", "u", {"id": 1, "dept": "eng"}),
                ("insert", "u", {"id": 2, "dept": None}),
            ])
            rows = eng.query_view("lj", order_by=[("u_id", "ASC")])
            self.assertEqual(len(rows), 2)
            self.assertIsNone(rows[0]["d_name"])
            self.assertIsNone(rows[1]["d_name"])

            # Matching right row arrives -> NULL-padded row for u=1 must retract!
            eng.apply_batch([
                ("insert", "d", {"id": 10, "dept": "eng", "name": "Engineering"}),
                ("insert", "d", {"id": 11, "dept": None, "name": "Ghost"}),
            ])
            rows = eng.query_view("lj", order_by=[("u_id", "ASC")])
            self.assertEqual([(r["u_id"], r["d_name"]) for r in rows], [(1, "Engineering"), (2, None)])

            # Add second match for eng, delete first, then delete second -> NULL-padded returns
            eng.apply_batch([("insert", "d", {"id": 12, "dept": "eng", "name": "Eng2"})])
            self.assertEqual(len(eng.query_view("lj")), 3)
            eng.apply_batch([("delete", "d", 10)])
            rows = eng.query_view("lj", order_by=[("u_id", "ASC")])
            self.assertEqual([(r["u_id"], r["d_name"]) for r in rows], [(1, "Eng2"), (2, None)])
            eng.apply_batch([("delete", "d", 12)])
            rows = eng.query_view("lj", order_by=[("u_id", "ASC")])
            self.assertEqual([(r["u_id"], r["d_name"]) for r in rows], [(1, None), (2, None)])

        def test_07_grouped_aggregates_and_nulls(self) -> None:
            eng = IVMEngine()
            eng.create_table("m", ["id", "grp", "val"], "id")
            eng.create_view("agg", {
                "op": "aggregate",
                "source": "m",
                "group_by": ["grp"],
                "aggs": {
                    "c_all": ("COUNT", "*"),
                    "c_val": ("COUNT", "val"),
                    "s": ("SUM", "val"),
                    "a": ("AVG", "val"),
                    "lo": ("MIN", "val"),
                    "hi": ("MAX", "val"),
                },
            })
            eng.apply_batch([
                ("insert", "m", {"id": 1, "grp": "A", "val": 10}),
                ("insert", "m", {"id": 2, "grp": "A", "val": 20}),
                ("insert", "m", {"id": 3, "grp": "A", "val": None}),
                ("insert", "m", {"id": 4, "grp": None, "val": None}),
                ("insert", "m", {"id": 5, "grp": None, "val": None}),
            ])
            rows = eng.query_view("agg", order_by=[("grp", "ASC")])
            self.assertEqual(len(rows), 2)
            # ASC puts None LAST
            self.assertEqual(rows[0], {"grp": "A", "c_all": 3, "c_val": 2, "s": 30, "a": 15.0, "lo": 10, "hi": 20})
            self.assertEqual(rows[1], {"grp": None, "c_all": 2, "c_val": 0, "s": None, "a": None, "lo": None, "hi": None})
            # Deleting all rows in group None removes the group completely
            eng.apply_batch([("delete", "m", 4), ("delete", "m", 5)])
            self.assertEqual(len(eng.query_view("agg")), 1)

        def test_08_global_aggregate_empty_transitions(self) -> None:
            eng = IVMEngine()
            eng.create_table("n", ["id", "v"], "id")
            eng.create_view("g", {
                "op": "aggregate",
                "source": "n",
                "group_by": [],
                "aggs": {
                    "cnt": ("COUNT", "*"),
                    "cv": ("COUNT", "v"),
                    "s": ("SUM", "v"),
                    "mn": ("MIN", "v"),
                    "mx": ("MAX", "v"),
                    "av": ("AVG", "v"),
                },
            })
            self.assertEqual(eng.query_view("g"), [{"cnt": 0, "cv": 0, "s": None, "mn": None, "mx": None, "av": None}])
            eng.apply_batch([("insert", "n", {"id": 1, "v": 4}), ("insert", "n", {"id": 2, "v": 8})])
            self.assertEqual(eng.query_view("g"), [{"cnt": 2, "cv": 2, "s": 12, "mn": 4, "mx": 8, "av": 6.0}])
            eng.apply_batch([("delete", "n", 1), ("delete", "n", 2)])
            self.assertEqual(eng.query_view("g"), [{"cnt": 0, "cv": 0, "s": None, "mn": None, "mx": None, "av": None}])

        def test_09_having_threshold_crossing(self) -> None:
            eng = IVMEngine()
            eng.create_table("orders", ["id", "cust", "amt"], "id")
            eng.create_view("big_cust", {
                "op": "aggregate",
                "source": "orders",
                "group_by": ["cust"],
                "aggs": {"total": ("SUM", "amt"), "n": ("COUNT", "*")},
                "having": [("total", ">=", 100)],
            })
            eng.apply_batch([
                ("insert", "orders", {"id": 1, "cust": "c1", "amt": 60}),
                ("insert", "orders", {"id": 2, "cust": "c2", "amt": 120}),
            ])
            self.assertEqual(eng.query_view("big_cust"), [{"cust": "c2", "total": 120, "n": 1}])
            eng.apply_batch([
                ("insert", "orders", {"id": 3, "cust": "c1", "amt": 40}),
                ("update", "orders", 2, {"amt": 50}),
            ])
            self.assertEqual(eng.query_view("big_cust"), [{"cust": "c1", "total": 100, "n": 2}])

        def test_10_union_all_and_late_view_materialization(self) -> None:
            eng = IVMEngine()
            eng.create_table("t1", ["id", "v"], "id")
            eng.create_table("t2", ["id", "v"], "id")
            eng.apply_batch([
                ("insert", "t1", {"id": 1, "v": "a"}),
                ("insert", "t2", {"id": 1, "v": "a"}),
                ("insert", "t2", {"id": 2, "v": "b"}),
            ])
            # Create views AFTER data already exists
            eng.create_view("u", {"op": "union_all", "sources": ["t1", "t2", "t1"]})
            eng.create_view("u_agg", {
                "op": "aggregate",
                "source": "u",
                "group_by": ["v"],
                "aggs": {"cnt": ("COUNT", "*")},
            })
            self.assertBagEqual(
                eng.query_view("u_agg"),
                [{"v": "a", "cnt": 3}, {"v": "b", "cnt": 1}],
                ["v", "cnt"],
            )
            eng.apply_batch([("delete", "t1", 1)])
            self.assertBagEqual(
                eng.query_view("u_agg"),
                [{"v": "a", "cnt": 1}, {"v": "b", "cnt": 1}],
                ["v", "cnt"],
            )

        def test_10b_semi_and_anti_joins_with_nulls(self) -> None:
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("l", ["id", "k", "v"], "id")
                o.create_table("r", ["id", "k"], "id")
                o.create_view("sj", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": "semi", "left_prefix": "l_"})
                o.create_view("aj", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": "anti", "left_prefix": "l_"})
            self.assertEqual(eng.view_columns("sj"), ["l_id", "l_k", "l_v"])
            self.assertEqual(eng.view_columns("aj"), ["l_id", "l_k", "l_v"])
            for i, b in enumerate([
                [("insert", "l", {"id": 1, "k": "a", "v": 10}), ("insert", "l", {"id": 2, "k": None, "v": 20}), ("insert", "r", {"id": 1, "k": "a"}), ("insert", "r", {"id": 2, "k": "a"}), ("insert", "r", {"id": 3, "k": None})],
                [("delete", "r", 1)],  # still 1 match for "a" -> stays in semi, absent in anti
                [("delete", "r", 2)],  # 0 matches for "a" -> moves from semi to anti!
                [("insert", "r", {"id": 4, "k": "a"})],
            ]):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"semi_anti {i}")

        def test_10c_recursive_union_basic_reachability(self) -> None:
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("seeds", ["id", "node"], "id")
                o.create_table("edges", ["id", "src", "dst"], "id")
                o.create_view("seed_nodes", {"op": "project", "source": "seeds", "columns": {"node": "node"}})
                o.create_view("reach", {
                    "op": "recursive_union",
                    "base": "seed_nodes",
                    "step_right": "edges",
                    "on": [("node", "src")],
                    "project": {"node": "step_dst"},
                })
            for i, b in enumerate([
                [("insert", "seeds", {"id": 1, "node": "A"}), ("insert", "edges", {"id": 1, "src": "A", "dst": "B"}), ("insert", "edges", {"id": 2, "src": "B", "dst": "C"})],
                [("insert", "edges", {"id": 3, "src": "C", "dst": "D"})],
                [("delete", "edges", 2)],
            ]):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"reach {i}")

        def test_10d_window_and_top_k_basic(self) -> None:
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("scores", ["id", "team", "pts"], "id")
                o.create_view("win", {
                    "op": "window",
                    "source": "scores",
                    "partition_by": ["team"],
                    "order_by": [("pts", "DESC")],
                    "windows": {
                        "rn": ("ROW_NUMBER", None),
                        "rk": ("RANK", None),
                        "drk": ("DENSE_RANK", None),
                        "rsum": ("RUNNING_SUM", "pts"),
                        "prev_p": ("LAG", "pts"),
                        "next_p": ("LEAD", "pts"),
                    },
                })
                o.create_view("top2", {
                    "op": "top_k",
                    "source": "scores",
                    "partition_by": ["team"],
                    "order_by": [("pts", "DESC")],
                    "k": 2,
                })
            for i, b in enumerate([
                [
                    ("insert", "scores", {"id": 1, "team": "red", "pts": 100}),
                    ("insert", "scores", {"id": 2, "team": "red", "pts": 100}),
                    ("insert", "scores", {"id": 3, "team": "red", "pts": 80}),
                    ("insert", "scores", {"id": 4, "team": "blue", "pts": 50}),
                ],
                [("insert", "scores", {"id": 5, "team": "red", "pts": 120}), ("delete", "scores", 1)],
                [("update", "scores", 3, {"pts": 150})],
            ]):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"wintop {i}")

    # ==================================================================
    # TIER 2: Adversarial Edge Cases & Interactions (14 tests)
    # ==================================================================
    class Tier2Adversarial(BaseCase):
        def test_11_dual_side_simultaneous_join_no_double_count(self) -> None:
            """Classic IVM trap: mutating BOTH sides of a join in the SAME batch."""
            eng = IVMEngine()
            oracle = NaiveOracle()
            for o in (eng, oracle):
                o.create_table("a", ["id", "k", "av"], "id")
                o.create_table("b", ["id", "k", "bv"], "id")
                o.create_view("ij", {"op": "join", "left": "a", "right": "b", "on": [("k", "k")], "how": "inner", "left_prefix": "a_", "right_prefix": "b_"})
                o.create_view("lj", {"op": "join", "left": "a", "right": "b", "on": [("k", "k")], "how": "left", "left_prefix": "a_", "right_prefix": "b_"})

            batches = [
                # Insert matching rows on both sides in same batch
                [("insert", "a", {"id": 1, "k": 10, "av": "a1"}), ("insert", "b", {"id": 1, "k": 10, "bv": "b1"})],
                # Update BOTH sides to new matching key AND insert another pair on same key
                [
                    ("update", "a", 1, {"k": 20, "av": "a1b"}),
                    ("update", "b", 1, {"k": 20, "bv": "b1b"}),
                    ("insert", "a", {"id": 2, "k": 20, "av": "a2"}),
                    ("insert", "b", {"id": 2, "k": 20, "bv": "b2"}),
                ],
                # Delete one side while updating the other on same key
                [
                    ("delete", "b", 1),
                    ("delete", "b", 2),
                    ("update", "a", 2, {"av": "a2_unmatched"}),
                ],
                # Delete from both sides simultaneously after re-matching
                [
                    ("insert", "b", {"id": 3, "k": 20, "bv": "b3"}),
                ],
                [
                    ("delete", "a", 1),
                    ("delete", "b", 3),
                ],
            ]
            for i, b in enumerate(batches):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"batch {i}")

        def test_12_self_join_mutations(self) -> None:
            eng = IVMEngine()
            oracle = NaiveOracle()
            for o in (eng, oracle):
                o.create_table("emp", ["id", "mgr", "sal"], "id")
                o.create_view("pairs", {
                    "op": "join",
                    "left": "emp",
                    "right": "emp",
                    "on": [("mgr", "id")],
                    "how": "left",
                    "left_prefix": "e_",
                    "right_prefix": "m_",
                })
            batches = [
                [("insert", "emp", {"id": 1, "mgr": None, "sal": 100}), ("insert", "emp", {"id": 2, "mgr": 1, "sal": 80})],
                # Self-referencing cycle + salary update
                [("update", "emp", 1, {"mgr": 1, "sal": 120}), ("insert", "emp", {"id": 3, "mgr": 2, "sal": 60})],
                [("delete", "emp", 1), ("update", "emp", 2, {"mgr": 3})],
                [("delete", "emp", 2), ("delete", "emp", 3)],
            ]
            for i, b in enumerate(batches):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"selfjoin {i}")

        def test_13_diamond_dag_single_coalesced_notification(self) -> None:
            eng = IVMEngine()
            eng.create_table("base", ["id", "k", "v"], "id")
            eng.create_view("v1", {"op": "filter", "source": "base", "where": [("v", ">=", 10)]})
            eng.create_view("v2", {"op": "filter", "source": "base", "where": [("v", "<=", 20)]})
            eng.create_view("diamond_j", {
                "op": "join",
                "left": "v1",
                "right": "v2",
                "on": [("k", "k")],
                "left_prefix": "l_",
                "right_prefix": "r_",
            })
            eng.create_view("diamond_u", {"op": "union_all", "sources": ["v1", "v2"]})

            events: list[tuple[str, list[tuple[int, dict[str, Any]]]]] = []
            for vn in ("v1", "v2", "diamond_j", "diamond_u"):
                eng.subscribe(vn, lambda name, d: events.append((name, d)))

            eng.apply_batch([("insert", "base", {"id": 1, "k": "a", "v": 15})])
            names = [e[0] for e in events]
            # Each downstream view must fire AT MOST ONCE, and strictly AFTER both v1 & v2
            self.assertEqual(len(names), len(set(names)), f"Duplicate notifications in diamond: {names}")
            self.assertGreater(names.index("diamond_j"), names.index("v1"))
            self.assertGreater(names.index("diamond_j"), names.index("v2"))
            self.assertGreater(names.index("diamond_u"), names.index("v1"))
            self.assertGreater(names.index("diamond_u"), names.index("v2"))
            # Check net coalesced weight for diamond_u: id=1 is in both v1 and v2 -> weight +2
            du_deltas = dict(events)["diamond_u"]
            self.assertEqual(len(du_deltas), 1)
            self.assertEqual(du_deltas[0][0], 2)

            # Update id=1 from 15 -> 15 (no-op) must produce ZERO callbacks
            events.clear()
            eng.apply_batch([("update", "base", 1, {"v": 15})])
            self.assertEqual(events, [])

        def test_14_intra_batch_coalescing_net_zero(self) -> None:
            eng = IVMEngine()
            eng.create_table("t", ["id", "x"], "id")
            eng.create_view("v", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
            fired = []
            eng.subscribe("v", lambda n, d: fired.append(d))

            eng.apply_batch([
                ("insert", "t", {"id": 1, "x": 5}),
                ("update", "t", 1, {"x": 10}),
                ("delete", "t", 1),
            ])
            self.assertEqual(eng.query_view("v"), [])
            self.assertEqual(fired, [], "Net-zero intra-batch insert+update+delete should not fire subscriber")

            # Existing row updated then reverted to original in same batch -> net zero
            eng.apply_batch([("insert", "t", {"id": 2, "x": 7})])
            fired.clear()
            eng.apply_batch([
                ("update", "t", 2, {"x": 99}),
                ("update", "t", 2, {"x": 7}),
            ])
            self.assertEqual(eng.query_view("v"), [{"id": 2, "x": 7}])
            self.assertEqual(fired, [])

        def test_15_atomic_batch_rollback(self) -> None:
            eng = IVMEngine()
            eng.create_table("t", ["id", "v"], "id")
            eng.create_view("agg", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {"s": ("SUM", "v"), "c": ("COUNT", "*")}})
            v1 = eng.apply_batch([("insert", "t", {"id": 1, "v": 10})])
            self.assertEqual(v1, 1)

            fired = []
            eng.subscribe("agg", lambda n, d: fired.append(d))

            # Failing batch: op 1 succeeds, op 2 mutates PK (fails)
            with self.assertRaises(ConstraintError):
                eng.apply_batch([
                    ("insert", "t", {"id": 2, "v": 50}),
                    ("update", "t", 1, {"id": 99}),
                ])
            # Failing batch: duplicate PK
            with self.assertRaises(ConstraintError):
                eng.apply_batch([
                    ("delete", "t", 1),
                    ("insert", "t", {"id": 3, "v": 1}),
                    ("insert", "t", {"id": 3, "v": 2}),
                ])
            # Failing batch: unknown column
            with self.assertRaises(SchemaError):
                eng.apply_batch([
                    ("insert", "t", {"id": 5, "v": 5}),
                    ("update", "t", 1, {"nonexistent": 1}),
                ])

            self.assertEqual(fired, [])
            self.assertEqual(eng.query_view("agg"), [{"s": 10, "c": 1}])
            # Version must NOT have incremented on failed batches
            v2 = eng.apply_batch([])
            self.assertEqual(v2, 2)

        def test_16_minmax_repeated_extreme_deletes_and_ties(self) -> None:
            eng = IVMEngine()
            oracle = NaiveOracle()
            for o in (eng, oracle):
                o.create_table("s", ["id", "g", "v"], "id")
                o.create_view("mm", {
                    "op": "aggregate",
                    "source": "s",
                    "group_by": ["g"],
                    "aggs": {"lo": ("MIN", "v"), "hi": ("MAX", "v"), "cnt": ("COUNT", "v")},
                })
            ops = [
                ("insert", "s", {"id": 1, "g": "x", "v": 1}),
                ("insert", "s", {"id": 2, "g": "x", "v": 1}),   # duplicate min
                ("insert", "s", {"id": 3, "g": "x", "v": 5}),
                ("insert", "s", {"id": 4, "g": "x", "v": 10}),
                ("insert", "s", {"id": 5, "g": "x", "v": 10}),  # duplicate max
                ("insert", "s", {"id": 6, "g": "x", "v": None}),
            ]
            eng.apply_batch(ops)
            oracle.apply_batch(ops)
            self.assertMatchesOracle(eng, oracle, step_label="init")

            # Delete one min and one max -> min/max stay 1 and 10
            for step, batch in enumerate([
                [("delete", "s", 1), ("delete", "s", 4)],
                [("delete", "s", 2), ("delete", "s", 5)],  # now only 5 and None
                [("update", "s", 3, {"v": None})],         # now all None!
                [("update", "s", 6, {"v": -7})],           # non-None returns
                [("delete", "s", 3), ("delete", "s", 6)],  # group disappears
            ]):
                eng.apply_batch(batch)
                oracle.apply_batch(batch)
                self.assertMatchesOracle(eng, oracle, step_label=f"step {step}")

        def test_17_avg_and_sum_precision_and_null_transitions(self) -> None:
            eng = IVMEngine()
            eng.create_table("t", ["id", "g", "v"], "id")
            eng.create_view("a", {
                "op": "aggregate",
                "source": "t",
                "group_by": ["g"],
                "aggs": {"s": ("SUM", "v"), "av": ("AVG", "v"), "c": ("COUNT", "v")},
            })
            eng.apply_batch([
                ("insert", "t", {"id": 1, "g": 1, "v": 1e12}),
                ("insert", "t", {"id": 2, "g": 1, "v": 1.0}),
                ("insert", "t", {"id": 3, "g": 1, "v": 2.0}),
            ])
            # Delete 1e12: naive float subtraction can accumulate drift; check reasonable precision
            eng.apply_batch([("delete", "t", 1)])
            row = eng.query_view("a")[0]
            self.assertAlmostEqual(row["s"], 3.0, places=5)
            self.assertAlmostEqual(row["av"], 1.5, places=5)
            # Update all values to None
            eng.apply_batch([("update", "t", 2, {"v": None}), ("update", "t", 3, {"v": None})])
            row = eng.query_view("a")[0]
            self.assertIsNone(row["s"])
            self.assertIsNone(row["av"])
            self.assertEqual(row["c"], 0)

        def test_18_left_join_downstream_aggregate(self) -> None:
            """Left join feeding COUNT('*') vs COUNT(right_col) — classic NULL-padding interaction."""
            eng = IVMEngine()
            oracle = NaiveOracle()
            for o in (eng, oracle):
                o.create_table("depts", ["id", "name"], "id")
                o.create_table("emps", ["id", "dept_id", "sal"], "id")
                o.create_view("de", {
                    "op": "join",
                    "left": "depts",
                    "right": "emps",
                    "on": [("id", "dept_id")],
                    "how": "left",
                    "left_prefix": "d_",
                    "right_prefix": "e_",
                })
                o.create_view("dept_stats", {
                    "op": "aggregate",
                    "source": "de",
                    "group_by": ["d_id", "d_name"],
                    "aggs": {
                        "rows": ("COUNT", "*"),
                        "headcount": ("COUNT", "e_id"),
                        "payroll": ("SUM", "e_sal"),
                        "max_sal": ("MAX", "e_sal"),
                    },
                })
            batches = [
                [("insert", "depts", {"id": 1, "name": "Eng"}), ("insert", "depts", {"id": 2, "name": "HR"})],
                [("insert", "emps", {"id": 10, "dept_id": 1, "sal": 100}), ("insert", "emps", {"id": 11, "dept_id": 1, "sal": 150})],
                [("update", "emps", 10, {"dept_id": 2}), ("delete", "emps", 11)],
                [("delete", "emps", 10), ("delete", "depts", 2)],
            ]
            for i, b in enumerate(batches):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"lj_agg {i}")

        def test_19_drop_view_dependencies_and_cleanup(self) -> None:
            eng = IVMEngine()
            eng.create_table("t", ["id", "v"], "id")
            eng.create_view("v1", {"op": "filter", "source": "t", "where": [("v", ">", 0)]})
            eng.create_view("v2", {"op": "distinct", "source": "v1"})
            fired = []
            eng.subscribe("v2", lambda n, d: fired.append((n, d)))

            with self.assertRaises(DependencyError):
                eng.drop_view("v1")
            with self.assertRaises(SchemaError):
                eng.drop_view("missing")

            eng.drop_view("v2")
            with self.assertRaises(SchemaError):
                eng.query_view("v2")
            eng.apply_batch([("insert", "t", {"id": 1, "v": 10})])
            self.assertEqual(fired, [])

            eng.drop_view("v1")
            # Can recreate name after dropping
            eng.create_view("v1", {"op": "filter", "source": "t", "where": [("v", ">", 5)]})
            self.assertEqual(eng.query_view("v1"), [{"id": 1, "v": 10}])

        def test_20_query_view_ordering_nulls_limit_and_immutability(self) -> None:
            eng = IVMEngine()
            eng.create_table("t", ["id", "score", "name"], "id")
            eng.create_view("v", {"op": "filter", "source": "t", "where": []})
            eng.apply_batch([
                ("insert", "t", {"id": 1, "score": 10, "name": "b"}),
                ("insert", "t", {"id": 2, "score": None, "name": "a"}),
                ("insert", "t", {"id": 3, "score": 10, "name": "a"}),
                ("insert", "t", {"id": 4, "score": 5, "name": "c"}),
            ])
            asc = eng.query_view("v", order_by=[("score", "asc")])
            self.assertEqual([r["id"] for r in asc], [4, 1, 3, 2])  # tie broken by schema col 'id' ASC; None last
            desc = eng.query_view("v", order_by=[("score", "DESC")], limit=2)
            self.assertEqual([r["id"] for r in desc], [2, 1])  # None first in DESC
            self.assertEqual(eng.query_view("v", limit=0), [])
            with self.assertRaises(SchemaError):
                eng.query_view("v", limit=-1)
            with self.assertRaises(SchemaError):
                eng.query_view("v", order_by=[("score", "SIDEWAYS")])
            # Defensive copy check
            asc[0]["score"] = 99999
            self.assertEqual(eng.query_view("v", order_by=[("id", "ASC")])[3]["score"], 5)

        def test_21_five_stage_chained_pipeline(self) -> None:
            eng = IVMEngine()
            oracle = NaiveOracle()
            for o in (eng, oracle):
                o.create_table("raw", ["id", "k", "x", "y"], "id")
                o.create_table("ref", ["id", "k", "mult"], "id")
                o.create_view("s1", {"op": "filter", "source": "raw", "where": [("x", "IS NOT NULL", None)]})
                o.create_view("s2", {"op": "join", "left": "s1", "right": "ref", "on": [("k", "k")], "how": "left", "left_prefix": "r_", "right_prefix": "f_"})
                o.create_view("s3", {"op": "project", "source": "s2", "columns": {"k": "r_k", "score": ("mul", "r_x", ("coalesce", "f_mult", ("lit", 1)))}})
                o.create_view("s4", {"op": "aggregate", "source": "s3", "group_by": ["k"], "aggs": {"tot": ("SUM", "score"), "mx": ("MAX", "score")}, "having": [("tot", ">", 10)]})
                o.create_view("s5", {"op": "project", "source": "s4", "columns": {"bucket": ("div", "tot", ("lit", 10))}})
                o.create_view("s6", {"op": "distinct", "source": "s5"})

            batches = [
                [("insert", "raw", {"id": 1, "k": "a", "x": 5, "y": 1}), ("insert", "raw", {"id": 2, "k": "b", "x": 12, "y": 2})],
                [("insert", "ref", {"id": 1, "k": "a", "mult": 3}), ("insert", "raw", {"id": 3, "k": "a", "x": None, "y": 0})],
                [("update", "ref", 1, {"mult": 1}), ("update", "raw", 2, {"x": 15})],
                [("delete", "ref", 1), ("update", "raw", 1, {"x": 20})],
            ]
            for i, b in enumerate(batches):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"pipe {i}")

        def test_22_subscriber_unsubscribe_and_coalesced_deltas(self) -> None:
            eng = IVMEngine()
            eng.create_table("t", ["id", "k", "v"], "id")
            eng.create_view("agg", {"op": "aggregate", "source": "t", "group_by": ["k"], "aggs": {"s": ("SUM", "v")}})
            log: list[list[tuple[int, dict[str, Any]]]] = []
            sid = eng.subscribe("agg", lambda n, d: log.append(d))

            eng.apply_batch([("insert", "t", {"id": 1, "k": "a", "v": 10})])
            self.assertEqual(len(log), 1)
            self.assertEqual(log[0], [(1, {"k": "a", "s": 10})])

            eng.apply_batch([("update", "t", 1, {"v": 25})])
            self.assertEqual(len(log), 2)
            # Must contain -1 old and +1 new, with no duplicate row signatures
            d2 = log[1]
            self.assertEqual(len(d2), 2)
            self.assertEqual(Counter((w, r["k"], r["s"]) for w, r in d2), Counter([(-1, "a", 10), (1, "a", 25)]))

            eng.unsubscribe(sid)
            with self.assertRaises(KeyError):
                eng.unsubscribe(sid)
            eng.apply_batch([("delete", "t", 1)])
            self.assertEqual(len(log), 2)

        def test_23_int_float_bool_key_semantics(self) -> None:
            eng = IVMEngine()
            eng.create_table("a", ["id", "k"], "id")
            eng.create_table("b", ["id", "k"], "id")
            eng.create_view("j", {"op": "join", "left": "a", "right": "b", "on": [("k", "k")], "left_prefix": "a_", "right_prefix": "b_"})
            eng.create_view("agg", {"op": "aggregate", "source": "a", "group_by": ["k"], "aggs": {"c": ("COUNT", "*")}})
            eng.apply_batch([
                ("insert", "a", {"id": 1, "k": 1}),
                ("insert", "a", {"id": 2, "k": 1.0}),
                ("insert", "a", {"id": 3, "k": True}),
                ("insert", "b", {"id": 10, "k": 1.0}),
                ("insert", "b", {"id": 11, "k": True}),
            ])
            jrows = eng.query_view("j", order_by=[("a_id", "ASC"), ("b_id", "ASC")])
            # 1 matches 1.0, 1.0 matches 1.0, True matches ONLY True
            self.assertEqual([(r["a_id"], r["b_id"]) for r in jrows], [(1, 10), (2, 10), (3, 11)])
            # GROUP BY: 1 and 1.0 group together (count=2), True is separate (count=1)
            agg_counts = sorted(r["c"] for r in eng.query_view("agg"))
            self.assertEqual(agg_counts, [1, 2])

        def test_24_three_way_join_chained_simultaneous_updates(self) -> None:
            eng = IVMEngine()
            oracle = NaiveOracle()
            for o in (eng, oracle):
                o.create_table("a", ["id", "k1", "va"], "id")
                o.create_table("b", ["id", "k1", "k2", "vb"], "id")
                o.create_table("c", ["id", "k2", "vc"], "id")
                o.create_view("ab", {"op": "join", "left": "a", "right": "b", "on": [("k1", "k1")], "how": "left", "left_prefix": "a_", "right_prefix": "b_"})
                o.create_view("abc", {"op": "join", "left": "ab", "right": "c", "on": [("b_k2", "k2")], "how": "left", "left_prefix": "", "right_prefix": "c_"})

            batches = [
                [
                    ("insert", "a", {"id": 1, "k1": 1, "va": "x"}),
                    ("insert", "b", {"id": 10, "k1": 1, "k2": 2, "vb": "y"}),
                    ("insert", "c", {"id": 100, "k2": 2, "vc": "z"}),
                ],
                [
                    ("update", "a", 1, {"va": "x2"}),
                    ("update", "b", 10, {"k2": 3}),
                    ("update", "c", 100, {"k2": 3, "vc": "z2"}),
                ],
                [
                    ("delete", "b", 10),
                    ("insert", "b", {"id": 11, "k1": 1, "k2": 3, "vb": "y2"}),
                    ("insert", "c", {"id": 101, "k2": 3, "vc": "z3"}),
                ],
                [
                    ("delete", "c", 100),
                    ("delete", "c", 101),
                ],
            ]
            for i, b in enumerate(batches):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"3way {i}")

        def test_24b_recursive_dred_self_supporting_cycle_deletion(self) -> None:
            """Famous DRed trap: self-supporting cycle A -> B -> C -> A when seed A is deleted!"""
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("seeds", ["id", "node"], "id")
                o.create_table("edges", ["id", "src", "dst"], "id")
                o.create_view("sproj", {"op": "project", "source": "seeds", "columns": {"node": "node"}})
                o.create_view("reach", {
                    "op": "recursive_union",
                    "base": "sproj",
                    "step_right": "edges",
                    "on": [("node", "src")],
                    "project": {"node": "step_dst"},
                })
            batches = [
                # Seed A + cycle A->B->C->A + self-loop B->B + tail C->D
                [
                    ("insert", "seeds", {"id": 1, "node": "A"}),
                    ("insert", "edges", {"id": 1, "src": "A", "dst": "B"}),
                    ("insert", "edges", {"id": 2, "src": "B", "dst": "C"}),
                    ("insert", "edges", {"id": 3, "src": "C", "dst": "A"}),
                    ("insert", "edges", {"id": 4, "src": "B", "dst": "B"}),
                    ("insert", "edges", {"id": 5, "src": "C", "dst": "D"}),
                ],
                # Delete seed A -> entire cycle A,B,C,D becomes unreachable and MUST vanish!
                [("delete", "seeds", 1)],
                # Re-insert seed A AND second seed X -> B; then delete seed A -> B,C,A,D MUST ALL SURVIVE via X!
                [
                    ("insert", "seeds", {"id": 2, "node": "A"}),
                    ("insert", "seeds", {"id": 3, "node": "X"}),
                    ("insert", "edges", {"id": 6, "src": "X", "dst": "B"}),
                ],
                [("delete", "seeds", 2)],
                # Now delete edge X->B -> only X survives!
                [("delete", "edges", 6)],
            ]
            for i, b in enumerate(batches):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"dred_cycle {i}")

        def test_24c_recursive_dred_alternate_path_and_downstream_agg(self) -> None:
            """Chained recursive_union feeding aggregate + subscriber delta verification."""
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("roots", ["id", "u"], "id")
                o.create_table("edges", ["id", "u", "v"], "id")
                o.create_view("base_pairs", {"op": "project", "source": "roots", "columns": {"src": "u", "dst": "u"}})
                o.create_view("tc", {
                    "op": "recursive_union",
                    "base": "base_pairs",
                    "step_right": "edges",
                    "on": [("dst", "u")],
                    "project": {"src": "rec_src", "dst": "step_v"},
                })
                o.create_view("reach_cnt", {"op": "aggregate", "source": "tc", "group_by": ["src"], "aggs": {"cnt": ("COUNT", "*")}})
            for i, b in enumerate([
                [
                    ("insert", "roots", {"id": 1, "u": 1}),
                    ("insert", "edges", {"id": 1, "u": 1, "v": 2}),
                    ("insert", "edges", {"id": 2, "u": 1, "v": 3}),
                    ("insert", "edges", {"id": 3, "u": 2, "v": 4}),
                    ("insert", "edges", {"id": 4, "u": 3, "v": 4}),
                    ("insert", "edges", {"id": 5, "u": 4, "v": 5}),
                ],
                # Delete one path 2->4; 4 and 5 stay reachable via 1->3->4->5!
                [("delete", "edges", 3)],
                # Delete second path 3->4; now 4 and 5 retract!
                [("delete", "edges", 4)],
            ]):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"tc_agg {i}")

        def test_24d_window_ties_nulls_and_bag_multiplicity(self) -> None:
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("t", ["id", "p", "v"], "id")
                # Drop id so duplicate rows enter window with bag multiplicity > 1!
                o.create_view("proj", {"op": "project", "source": "t", "columns": {"p": "p", "v": "v"}})
                o.create_view("w", {
                    "op": "window",
                    "source": "proj",
                    "partition_by": ["p"],
                    "order_by": [("v", "ASC")],
                    "windows": {
                        "rn": ("ROW_NUMBER", None),
                        "rk": ("RANK", None),
                        "drk": ("DENSE_RANK", None),
                        "rs": ("RUNNING_SUM", "v"),
                        "lg": ("LAG", "v"),
                        "ld": ("LEAD", "v"),
                    },
                })
            for i, b in enumerate([
                [
                    ("insert", "t", {"id": 1, "p": None, "v": 5}),
                    ("insert", "t", {"id": 2, "p": None, "v": 5}),
                    ("insert", "t", {"id": 3, "p": None, "v": None}),
                    ("insert", "t", {"id": 4, "p": "a", "v": None}),
                ],
                [("insert", "t", {"id": 5, "p": None, "v": 10}), ("delete", "t", 1)],
                [("update", "t", 2, {"v": None})],
            ]):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"win_bag {i}")

        def test_24e_top_k_ties_promotion_and_k_zero(self) -> None:
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("t", ["id", "p", "v"], "id")
                o.create_view("tk0", {"op": "top_k", "source": "t", "partition_by": ["p"], "order_by": [("v", "DESC")], "k": 0})
                o.create_view("tk2", {"op": "top_k", "source": "t", "partition_by": ["p"], "order_by": [("v", "DESC")], "k": 2})
            for i, b in enumerate([
                [
                    ("insert", "t", {"id": 1, "p": "x", "v": 10}),
                    ("insert", "t", {"id": 2, "p": "x", "v": 10}),
                    ("insert", "t", {"id": 3, "p": "x", "v": 10}),
                    ("insert", "t", {"id": 4, "p": "x", "v": None}),
                ],
                # Delete top (id=4 because None is FIRST in DESC!) -> id=1,2 stay in top 2
                [("delete", "t", 4)],
                # Delete id=1 -> id=3 promoted!
                [("delete", "t", 1)],
            ]):
                eng.apply_batch(b)
                oracle.apply_batch(b)
                self.assertMatchesOracle(eng, oracle, step_label=f"topk {i}")

    # ==================================================================
    # TIER 3: Randomized Differential Oracle Fuzzing (10 tests)
    # ==================================================================
    class Tier3DifferentialFuzz(BaseCase):
        def _gen_table_ops(
            self,
            rng: random.Random,
            live_pks: dict[str, list[int]],
            next_pk: dict[str, int],
            specs: dict[str, Any],
            n_ops: int,
        ) -> list[tuple[Any, ...]]:
            ops: list[tuple[Any, ...]] = []
            tnames = list(specs.keys())
            for _ in range(n_ops):
                t = rng.choice(tnames)
                pks = live_pks[t]
                choice = rng.random()
                if not pks or choice < 0.42:
                    pk = next_pk[t]
                    next_pk[t] += 1
                    row = specs[t](rng, pk)
                    pks.append(pk)
                    ops.append(("insert", t, row))
                elif choice < 0.78:
                    pk = rng.choice(pks)
                    row = specs[t](rng, pk)
                    upd = {k: v for k, v in row.items() if k != "id" and rng.random() < 0.65}
                    if not upd:
                        cols = [k for k in row if k != "id"]
                        c = rng.choice(cols)
                        upd = {c: row[c]}
                    ops.append(("update", t, pk, upd))
                else:
                    idx = rng.randrange(len(pks))
                    pk = pks.pop(idx)
                    ops.append(("delete", t, pk))
            return ops

        def _attach_delta_tracker(self, eng: Any, oracle: NaiveOracle, vnames: list[str]) -> dict[str, Counter]:
            tracked: dict[str, Counter] = {v: oracle.bag_of(v) for v in vnames}
            for v in vnames:
                cols = oracle.columns_of(v)
                def _cb(name: str, deltas: list[tuple[int, dict[str, Any]]], _cols=cols) -> None:
                    seen_sigs = set()
                    for w, row in deltas:
                        self.assertNotEqual(w, 0, f"Zero weight delta on {name}")
                        sig = _row_signature(row, _cols)
                        self.assertNotIn(sig, seen_sigs, f"Uncoalesced duplicate row in delta for {name}")
                        seen_sigs.add(sig)
                        tracked[name][sig] += w
                        if tracked[name][sig] == 0:
                            del tracked[name][sig]
                eng.subscribe(v, _cb)
            return tracked

        def test_25_fuzz_filter_project_distinct(self) -> None:
            rng = random.Random(1001)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("t", ["id", "cat", "x", "y"], "id")
                o.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">=", 0), ("cat", "IN", ["a", "b", "c"])]})
                o.create_view("p", {"op": "project", "source": "f", "columns": {"cat": "cat", "z": ("add", "x", ("coalesce", "y", ("lit", 0))), "q": ("div", "x", "y")}})
                o.create_view("d", {"op": "distinct", "source": "p"})
            tracked = self._attach_delta_tracker(eng, oracle, ["f", "p", "d"])
            live = {"t": []}
            npk = {"t": 1}
            gen = {"t": lambda r, pk: {"id": pk, "cat": r.choice(["a", "b", "c", "d", None]), "x": r.choice([-2, 0, 1, 2, 4, None]), "y": r.choice([0, 1, 2, None])}}
            for b in range(80):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 6))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"b{b}")
                for v in ("f", "p", "d"):
                    self.assertEqual(tracked[v], oracle.bag_of(v), f"Delta drift on {v} at b{b}")

        def test_26_fuzz_inner_and_left_join_dual_side(self) -> None:
            rng = random.Random(1002)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("l", ["id", "k", "lv"], "id")
                o.create_table("r", ["id", "k", "rv"], "id")
                o.create_view("ij", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": "inner", "left_prefix": "l_", "right_prefix": "r_"})
                o.create_view("lj", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": "left", "left_prefix": "l_", "right_prefix": "r_"})
            tracked = self._attach_delta_tracker(eng, oracle, ["ij", "lj"])
            live = {"l": [], "r": []}
            npk = {"l": 1, "r": 1}
            gen = {
                "l": lambda r, pk: {"id": pk, "k": r.choice([1, 2, 3, 4, None]), "lv": r.choice(["p", "q", None])},
                "r": lambda r, pk: {"id": pk, "k": r.choice([1, 2, 3, 4, None]), "rv": r.choice([10, 20, None])},
            }
            for b in range(80):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(2, 8))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"join b{b}")
                for v in ("ij", "lj"):
                    self.assertEqual(tracked[v], oracle.bag_of(v), f"Delta drift on {v} at b{b}")

        def test_27_fuzz_self_join_and_composite_keys(self) -> None:
            rng = random.Random(1003)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("n", ["id", "k1", "k2", "v"], "id")
                o.create_view("sj_in", {"op": "join", "left": "n", "right": "n", "on": [("k1", "k1"), ("k2", "k2")], "how": "inner", "left_prefix": "a_", "right_prefix": "b_"})
                o.create_view("sj_lt", {"op": "join", "left": "n", "right": "n", "on": [("k1", "k2")], "how": "left", "left_prefix": "a_", "right_prefix": "b_"})
            live = {"n": []}
            npk = {"n": 1}
            gen = {"n": lambda r, pk: {"id": pk, "k1": r.choice([1, 2, 3, None]), "k2": r.choice([1, 2, 3, None]), "v": r.randint(0, 5)}}
            for b in range(60):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 5))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"selfjoin b{b}")

        def test_28_fuzz_grouped_aggregates_and_having(self) -> None:
            rng = random.Random(1004)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("t", ["id", "g1", "g2", "v"], "id")
                o.create_view("a", {
                    "op": "aggregate",
                    "source": "t",
                    "group_by": ["g1", "g2"],
                    "aggs": {
                        "c_all": ("COUNT", "*"),
                        "c_v": ("COUNT", "v"),
                        "s": ("SUM", "v"),
                        "av": ("AVG", "v"),
                        "mn": ("MIN", "v"),
                        "mx": ("MAX", "v"),
                    },
                    "having": [("c_all", ">=", 2)],
                })
            tracked = self._attach_delta_tracker(eng, oracle, ["a"])
            live = {"t": []}
            npk = {"t": 1}
            gen = {"t": lambda r, pk: {"id": pk, "g1": r.choice(["x", "y", None]), "g2": r.choice([1, 2, None]), "v": r.choice([-5, 0, 1, 2, 5, 10, None])}}
            for b in range(100):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 6))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"agg b{b}")
                self.assertEqual(tracked["a"], oracle.bag_of("a"))

        def test_29_fuzz_global_aggregate_with_emptying(self) -> None:
            rng = random.Random(1005)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("t", ["id", "v"], "id")
                o.create_view("g_all", {
                    "op": "aggregate",
                    "source": "t",
                    "group_by": [],
                    "aggs": {"c": ("COUNT", "*"), "cv": ("COUNT", "v"), "s": ("SUM", "v"), "mn": ("MIN", "v"), "mx": ("MAX", "v"), "av": ("AVG", "v")},
                })
                o.create_view("g_hav", {
                    "op": "aggregate",
                    "source": "t",
                    "group_by": [],
                    "aggs": {"c": ("COUNT", "*"), "s": ("SUM", "v")},
                    "having": [("c", ">", 0)],
                })
            live = {"t": []}
            npk = {"t": 1}
            gen = {"t": lambda r, pk: {"id": pk, "v": r.choice([-10, 0, 5, 10, None])}}
            for b in range(60):
                if b % 12 == 11 and live["t"]:
                    # Wipe table completely to stress empty-table global agg transition
                    ops = [("delete", "t", pk) for pk in live["t"]]
                    live["t"].clear()
                else:
                    ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 4))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"global b{b}")

        def test_30_fuzz_deep_chained_pipeline(self) -> None:
            rng = random.Random(1006)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("o", ["id", "cid", "amt", "status"], "id")
                o.create_table("c", ["id", "tier", "bonus"], "id")
                o.create_view("valid_o", {"op": "filter", "source": "o", "where": [("status", "!=", "void")]})
                o.create_view("oc", {"op": "join", "left": "valid_o", "right": "c", "on": [("cid", "id")], "how": "left", "left_prefix": "o_", "right_prefix": "c_"})
                o.create_view("scored", {"op": "project", "source": "oc", "columns": {"tier": ("coalesce", "c_tier", ("lit", "none")), "net": ("add", "o_amt", ("coalesce", "c_bonus", ("lit", 0)))}})
                o.create_view("tier_agg", {"op": "aggregate", "source": "scored", "group_by": ["tier"], "aggs": {"cnt": ("COUNT", "*"), "sum_net": ("SUM", "net"), "min_net": ("MIN", "net"), "max_net": ("MAX", "net")}, "having": [("cnt", ">=", 1)]})
                o.create_view("distinct_tiers", {"op": "project", "source": "tier_agg", "columns": {"tier": "tier", "big": ("sub", "max_net", "min_net")}})
                o.create_view("dt_uniq", {"op": "distinct", "source": "distinct_tiers"})

            tracked = self._attach_delta_tracker(eng, oracle, ["valid_o", "oc", "scored", "tier_agg", "dt_uniq"])
            live = {"o": [], "c": []}
            npk = {"o": 1, "c": 1}
            gen = {
                "o": lambda r, pk: {"id": pk, "cid": r.choice([1, 2, 3, 4, None]), "amt": r.choice([5, 10, 20, None]), "status": r.choice(["ok", "ok", "void", None])},
                "c": lambda r, pk: {"id": pk, "tier": r.choice(["gold", "silver", None]), "bonus": r.choice([0, 5, None])},
            }
            for b in range(80):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 6))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"chain b{b}")
                for v in tracked:
                    self.assertEqual(tracked[v], oracle.bag_of(v), f"Delta drift on {v} at b{b}")

        def test_31_fuzz_diamond_dag_and_subscriber_reconstruction(self) -> None:
            rng = random.Random(1007)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("src", ["id", "k", "v"], "id")
                o.create_view("left_b", {"op": "filter", "source": "src", "where": [("v", ">=", 2)]})
                o.create_view("right_b", {"op": "filter", "source": "src", "where": [("v", "<=", 4)]})
                o.create_view("joined", {"op": "join", "left": "left_b", "right": "right_b", "on": [("k", "k")], "how": "left", "left_prefix": "l_", "right_prefix": "r_"})
                o.create_view("unioned", {"op": "union_all", "sources": ["left_b", "right_b"]})
                o.create_view("u_agg", {"op": "aggregate", "source": "unioned", "group_by": ["k"], "aggs": {"c": ("COUNT", "*"), "mx": ("MAX", "v")}})
            tracked = self._attach_delta_tracker(eng, oracle, ["left_b", "right_b", "joined", "unioned", "u_agg"])
            live = {"src": []}
            npk = {"src": 1}
            gen = {"src": lambda r, pk: {"id": pk, "k": r.choice(["a", "b", "c", None]), "v": r.choice([1, 2, 3, 4, 5, None])}}
            for b in range(80):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 6))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"diamond b{b}")
                for v in tracked:
                    self.assertEqual(tracked[v], oracle.bag_of(v), f"Delta drift on {v} at b{b}")

        def test_32_fuzz_mixed_valid_and_failing_batches(self) -> None:
            rng = random.Random(1008)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("t", ["id", "g", "v"], "id")
                o.create_view("a", {"op": "aggregate", "source": "t", "group_by": ["g"], "aggs": {"s": ("SUM", "v"), "mn": ("MIN", "v"), "c": ("COUNT", "*")}})
            live = {"t": []}
            npk = {"t": 1}
            gen = {"t": lambda r, pk: {"id": pk, "g": r.choice(["a", "b", None]), "v": r.choice([1, 2, 3, None])}}
            for b in range(60):
                if b % 3 == 2:
                    # Inject guaranteed-failing batch after valid prefix ops
                    bad_ops = [
                        ("insert", "t", {"id": 999990 + b, "g": "a", "v": 100}),
                        ("delete", "t", -999),  # missing pk -> must rollback all
                    ]
                    with self.assertRaises(ConstraintError):
                        eng.apply_batch(bad_ops)
                else:
                    ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 5))
                    eng.apply_batch(ops)
                    oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"atomic b{b}")

        def test_33_fuzz_dynamic_create_drop_views_midstream(self) -> None:
            rng = random.Random(1009)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("t", ["id", "k", "v"], "id")
            live = {"t": []}
            npk = {"t": 1}
            gen = {"t": lambda r, pk: {"id": pk, "k": r.choice(["a", "b", "c"]), "v": r.choice([1, 5, 10, None])}}
            for b in range(50):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 5))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                if b == 10:
                    spec = {"op": "aggregate", "source": "t", "group_by": ["k"], "aggs": {"s": ("SUM", "v"), "mx": ("MAX", "v")}}
                    eng.create_view("v_dyn", spec)
                    oracle.create_view("v_dyn", spec)
                elif b == 25:
                    spec2 = {"op": "filter", "source": "v_dyn", "where": [("s", ">=", 5)]}
                    eng.create_view("v_dyn2", spec2)
                    oracle.create_view("v_dyn2", spec2)
                elif b == 38:
                    eng.drop_view("v_dyn2")
                    oracle.drop_view("v_dyn2")
                    eng.drop_view("v_dyn")
                    oracle.drop_view("v_dyn")
                self.assertMatchesOracle(eng, oracle, step_label=f"dyn b{b}")

        def test_34_fuzz_high_multiplicity_bag_join_and_agg(self) -> None:
            rng = random.Random(1010)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("a", ["id", "k", "v"], "id")
                o.create_table("b", ["id", "k", "w"], "id")
                # Project away id to create high bag multiplicities!
                o.create_view("pa", {"op": "project", "source": "a", "columns": {"k": "k", "v": "v"}})
                o.create_view("pb", {"op": "project", "source": "b", "columns": {"k": "k", "w": "w"}})
                o.create_view("j", {"op": "join", "left": "pa", "right": "pb", "on": [("k", "k")], "how": "left", "left_prefix": "a_", "right_prefix": "b_"})
                o.create_view("d", {"op": "distinct", "source": "j"})
                o.create_view("ag", {"op": "aggregate", "source": "j", "group_by": ["a_k"], "aggs": {"cnt": ("COUNT", "*"), "sum_w": ("SUM", "b_w"), "min_v": ("MIN", "a_v")}})
            live = {"a": [], "b": []}
            npk = {"a": 1, "b": 1}
            gen = {
                "a": lambda r, pk: {"id": pk, "k": r.choice([1, 2, None]), "v": r.choice([10, 20])},
                "b": lambda r, pk: {"id": pk, "k": r.choice([1, 2, None]), "w": r.choice([1, 2, None])},
            }
            for b in range(70):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 5))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"multibag b{b}")

        def test_34b_fuzz_semi_and_anti_joins(self) -> None:
            rng = random.Random(1011)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("l", ["id", "k", "v"], "id")
                o.create_table("r", ["id", "k"], "id")
                o.create_view("pl", {"op": "project", "source": "l", "columns": {"k": "k", "v": "v"}})
                o.create_view("sj", {"op": "join", "left": "pl", "right": "r", "on": [("k", "k")], "how": "semi", "left_prefix": "l_"})
                o.create_view("aj", {"op": "join", "left": "pl", "right": "r", "on": [("k", "k")], "how": "anti", "left_prefix": "l_"})
            tracked = self._attach_delta_tracker(eng, oracle, ["sj", "aj"])
            live = {"l": [], "r": []}
            npk = {"l": 1, "r": 1}
            gen = {
                "l": lambda r, pk: {"id": pk, "k": r.choice([1, 2, 3, None]), "v": r.choice(["x", "y"])},
                "r": lambda r, pk: {"id": pk, "k": r.choice([1, 2, 3, None])},
            }
            for b in range(80):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 6))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"semi_anti b{b}")
                for v in ("sj", "aj"):
                    self.assertEqual(tracked[v], oracle.bag_of(v), f"Delta drift on {v} at b{b}")

        def test_34c_fuzz_recursive_union_cyclic_graph_dred(self) -> None:
            rng = random.Random(1012)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("seeds", ["id", "u"], "id")
                o.create_table("edges", ["id", "u", "v"], "id")
                o.create_view("sb", {"op": "project", "source": "seeds", "columns": {"src": "u", "dst": "u"}})
                o.create_view("tc", {
                    "op": "recursive_union",
                    "base": "sb",
                    "step_right": "edges",
                    "on": [("dst", "u")],
                    "project": {"src": "rec_src", "dst": "step_v"},
                })
            tracked = self._attach_delta_tracker(eng, oracle, ["tc"])
            live = {"seeds": [], "edges": []}
            npk = {"seeds": 1, "edges": 1}
            gen = {
                "seeds": lambda r, pk: {"id": pk, "u": r.choice([1, 2, 3, 4, None])},
                "edges": lambda r, pk: {"id": pk, "u": r.choice([1, 2, 3, 4, 5, 6, None]), "v": r.choice([1, 2, 3, 4, 5, 6, None])},
            }
            for b in range(90):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 5))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"dred b{b}")
                self.assertEqual(tracked["tc"], oracle.bag_of("tc"), f"DRed delta drift at b{b}")

        def test_34d_fuzz_window_functions_partitioned(self) -> None:
            rng = random.Random(1013)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("t", ["id", "p", "ord", "val"], "id")
                o.create_view("w", {
                    "op": "window",
                    "source": "t",
                    "partition_by": ["p"],
                    "order_by": [("ord", "DESC")],
                    "windows": {
                        "rn": ("ROW_NUMBER", None),
                        "rk": ("RANK", None),
                        "drk": ("DENSE_RANK", None),
                        "rs": ("RUNNING_SUM", "val"),
                        "lg": ("LAG", "val"),
                        "ld": ("LEAD", "val"),
                    },
                })
            tracked = self._attach_delta_tracker(eng, oracle, ["w"])
            live = {"t": []}
            npk = {"t": 1}
            gen = {"t": lambda r, pk: {"id": pk, "p": r.choice(["a", "b", None]), "ord": r.choice([1, 2, 3, None]), "val": r.choice([0, 5, 10, None])}}
            for b in range(80):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 5))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"win b{b}")
                self.assertEqual(tracked["w"], oracle.bag_of("w"), f"Window delta drift at b{b}")

        def test_34e_fuzz_top_k_and_chained_recursive_window(self) -> None:
            rng = random.Random(1014)
            eng, oracle = IVMEngine(), NaiveOracle()
            for o in (eng, oracle):
                o.create_table("seeds", ["id", "u"], "id")
                o.create_table("edges", ["id", "u", "v"], "id")
                o.create_table("weights", ["id", "node", "w"], "id")
                o.create_view("sb", {"op": "project", "source": "seeds", "columns": {"node": "u"}})
                o.create_view("reach", {
                    "op": "recursive_union",
                    "base": "sb",
                    "step_right": "edges",
                    "on": [("node", "u")],
                    "project": {"node": "step_v"},
                })
                o.create_view("rw", {"op": "join", "left": "reach", "right": "weights", "on": [("node", "node")], "how": "left", "left_prefix": "r_", "right_prefix": "w_"})
                o.create_view("top3", {"op": "top_k", "source": "rw", "partition_by": [], "order_by": [("w_w", "DESC")], "k": 3})
                o.create_view("top3_win", {
                    "op": "window",
                    "source": "top3",
                    "partition_by": [],
                    "order_by": [("w_w", "DESC")],
                    "windows": {"rk": ("RANK", None), "rsum": ("RUNNING_SUM", "w_w")},
                })
            live = {"seeds": [], "edges": [], "weights": []}
            npk = {"seeds": 1, "edges": 1, "weights": 1}
            gen = {
                "seeds": lambda r, pk: {"id": pk, "u": r.choice([1, 2, 3, 4])},
                "edges": lambda r, pk: {"id": pk, "u": r.choice([1, 2, 3, 4, 5, 6]), "v": r.choice([1, 2, 3, 4, 5, 6])},
                "weights": lambda r, pk: {"id": pk, "node": r.choice([1, 2, 3, 4, 5, 6]), "w": r.choice([10, 20, 30, None])},
            }
            for b in range(70):
                ops = self._gen_table_ops(rng, live, npk, gen, rng.randint(1, 5))
                eng.apply_batch(ops)
                oracle.apply_batch(ops)
                self.assertMatchesOracle(eng, oracle, step_label=f"combo b{b}")

    # ==================================================================
    # TIER 4: Scale & O(Delta) Complexity Cliffs (8 tests)
    # ==================================================================
    class Tier4ScaleCliffs(BaseCase):
        def test_35_scale_50k_filter_project_distinct(self) -> None:
            eng = IVMEngine()
            eng.create_table("events", ["id", "cat", "val"], "id")
            eng.create_view("f", {"op": "filter", "source": "events", "where": [("val", ">=", 50)]})
            eng.create_view("p", {"op": "project", "source": "f", "columns": {"cat": "cat", "bucket": ("div", "val", ("lit", 10))}})
            eng.create_view("d", {"op": "distinct", "source": "p"})

            n = 50_000
            eng.apply_batch([("insert", "events", {"id": i, "cat": i % 197, "val": i % 100}) for i in range(n)])
            t0 = time.perf_counter()
            for i in range(1000):
                eng.apply_batch([("update", "events", i, {"val": (i + 55) % 100})])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 3.0, f"50k filter+proj+distinct 1000 deltas too slow: {dt:.2f}s (O(N) recompute?)")
            self.assertEqual(len(eng.query_view("d")), 197 * 50)

        def test_36_scale_30k_inner_join_deltas(self) -> None:
            eng = IVMEngine()
            eng.create_table("orders", ["id", "cid", "amt"], "id")
            eng.create_table("custs", ["id", "region"], "id")
            eng.create_view("j", {"op": "join", "left": "orders", "right": "custs", "on": [("cid", "id")], "how": "inner", "left_prefix": "o_", "right_prefix": "c_"})

            eng.apply_batch([("insert", "custs", {"id": i, "region": i % 10}) for i in range(3000)])
            eng.apply_batch([("insert", "orders", {"id": i, "cid": i % 3000, "amt": i % 500}) for i in range(30_000)])

            t0 = time.perf_counter()
            for i in range(1000):
                eng.apply_batch([
                    ("update", "orders", i, {"cid": (i + 1) % 3000, "amt": 999}),
                    ("update", "custs", i % 3000, {"region": (i + 3) % 10}),
                ])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 3.5, f"30k inner join 1000 dual-side deltas too slow: {dt:.2f}s")

        def test_37_scale_30k_left_join_null_flips(self) -> None:
            eng = IVMEngine()
            eng.create_table("l", ["id", "k"], "id")
            eng.create_table("r", ["id", "k", "v"], "id")
            eng.create_view("lj", {"op": "join", "left": "l", "right": "r", "on": [("k", "k")], "how": "left", "left_prefix": "l_", "right_prefix": "r_"})
            eng.create_view("nulls", {"op": "filter", "source": "lj", "where": [("r_v", "IS NULL", None)]})

            eng.apply_batch([("insert", "l", {"id": i, "k": i}) for i in range(30_000)])
            eng.apply_batch([("insert", "r", {"id": i, "k": i, "v": i}) for i in range(15_000)])

            t0 = time.perf_counter()
            for i in range(500):
                eng.apply_batch([("delete", "r", i)])
                eng.apply_batch([("insert", "r", {"id": 20_000 + i, "k": i, "v": i + 1})])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 3.5, f"30k left join 1000 NULL-flip deltas too slow: {dt:.2f}s")
            self.assertEqual(len(eng.query_view("nulls")), 15_000)

        def test_38_scale_50k_grouped_minmax_extreme_deletes(self) -> None:
            eng = IVMEngine()
            eng.create_table("metrics", ["id", "g", "v"], "id")
            eng.create_view("agg", {
                "op": "aggregate",
                "source": "metrics",
                "group_by": ["g"],
                "aggs": {"lo": ("MIN", "v"), "hi": ("MAX", "v"), "s": ("SUM", "v"), "av": ("AVG", "v"), "c": ("COUNT", "*")},
            })
            # 10 groups x 5,000 rows each
            eng.apply_batch([("insert", "metrics", {"id": i, "g": i % 10, "v": i}) for i in range(50_000)])

            t0 = time.perf_counter()
            # Repeatedly delete the exact current MIN (0..499) and MAX (49999..49500)!
            for i in range(500):
                eng.apply_batch([("delete", "metrics", i)])
                eng.apply_batch([("delete", "metrics", 49_999 - i)])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 3.5, f"50k grouped MIN/MAX extreme deletions too slow: {dt:.2f}s")
            rows = {r["g"]: r for r in eng.query_view("agg")}
            self.assertEqual(rows[0]["lo"], 500)
            self.assertEqual(rows[9]["hi"], 49_499)

        def test_39_scale_40k_chained_4stage_pipeline(self) -> None:
            eng = IVMEngine()
            eng.create_table("tx", ["id", "acct", "amt", "active"], "id")
            eng.create_table("acct", ["id", "tier"], "id")
            eng.create_view("f", {"op": "filter", "source": "tx", "where": [("active", "=", True)]})
            eng.create_view("j", {"op": "join", "left": "f", "right": "acct", "on": [("acct", "id")], "how": "left", "left_prefix": "t_", "right_prefix": "a_"})
            eng.create_view("ag", {"op": "aggregate", "source": "j", "group_by": ["a_tier"], "aggs": {"s": ("SUM", "t_amt"), "mx": ("MAX", "t_amt"), "c": ("COUNT", "*")}, "having": [("s", ">", 0)]})
            eng.create_view("d", {"op": "project", "source": "ag", "columns": {"tier": "a_tier", "s": "s"}})

            eng.apply_batch([("insert", "acct", {"id": i, "tier": f"t{i % 20}"}) for i in range(2000)])
            eng.apply_batch([("insert", "tx", {"id": i, "acct": i % 2000, "amt": (i % 100) + 1, "active": True}) for i in range(40_000)])

            t0 = time.perf_counter()
            for i in range(500):
                eng.apply_batch([("update", "tx", i, {"amt": 500 + i, "active": (i % 2 == 0)})])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 3.5, f"40k 4-stage pipeline 500 deltas too slow: {dt:.2f}s")
            self.assertEqual(len(eng.query_view("d")), 20)

        def test_40_scale_20k_three_way_join(self) -> None:
            eng = IVMEngine()
            eng.create_table("a", ["id", "bid", "va"], "id")
            eng.create_table("b", ["id", "cid", "vb"], "id")
            eng.create_table("c", ["id", "vc"], "id")
            eng.create_view("ab", {"op": "join", "left": "a", "right": "b", "on": [("bid", "id")], "left_prefix": "a_", "right_prefix": "b_"})
            eng.create_view("abc", {"op": "join", "left": "ab", "right": "c", "on": [("b_cid", "id")], "left_prefix": "", "right_prefix": "c_"})

            eng.apply_batch([("insert", "c", {"id": i, "vc": i}) for i in range(500)])
            eng.apply_batch([("insert", "b", {"id": i, "cid": i % 500, "vb": i}) for i in range(2000)])
            eng.apply_batch([("insert", "a", {"id": i, "bid": i % 2000, "va": i}) for i in range(20_000)])

            t0 = time.perf_counter()
            for i in range(500):
                eng.apply_batch([
                    ("update", "a", i, {"va": i + 10}),
                    ("update", "b", i % 2000, {"cid": (i + 7) % 500}),
                    ("update", "c", i % 500, {"vc": i + 99}),
                ])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 4.0, f"20k 3-way join 500 simultaneous deltas too slow: {dt:.2f}s")
            self.assertEqual(len(eng.query_view("abc")), 20_000)

        def test_41_scale_50k_global_minmax_adversarial_deletes(self) -> None:
            eng = IVMEngine()
            eng.create_table("nums", ["id", "v"], "id")
            eng.create_view("g", {"op": "aggregate", "source": "nums", "group_by": [], "aggs": {"mn": ("MIN", "v"), "mx": ("MAX", "v"), "c": ("COUNT", "*")}})
            eng.apply_batch([("insert", "nums", {"id": i, "v": i}) for i in range(50_000)])

            t0 = time.perf_counter()
            for i in range(1000):
                eng.apply_batch([("delete", "nums", i), ("delete", "nums", 49_999 - i)])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 3.0, f"50k global MIN/MAX 1000 extreme delete pairs too slow: {dt:.2f}s")
            self.assertEqual(eng.query_view("g"), [{"mn": 1000, "mx": 48_999, "c": 48_000}])

        def test_42_scale_50k_bulk_init_and_subscriber_deltas(self) -> None:
            eng = IVMEngine()
            eng.create_table("t", ["id", "g", "v"], "id")
            eng.create_view("ag", {"op": "aggregate", "source": "t", "group_by": ["g"], "aggs": {"s": ("SUM", "v"), "c": ("COUNT", "*")}})
            delta_count = [0]
            eng.subscribe("ag", lambda n, d: delta_count.__setitem__(0, delta_count[0] + len(d)))

            t0 = time.perf_counter()
            eng.apply_batch([("insert", "t", {"id": i, "g": i % 100, "v": 1}) for i in range(50_000)])
            for i in range(500):
                eng.apply_batch([("update", "t", i, {"v": 2})])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 4.5, f"50k bulk init + 500 deltas too slow: {dt:.2f}s")
            self.assertEqual(delta_count[0], 100 + 500 * 2)

        def test_43_scale_2000_node_cyclic_recursive_dred(self) -> None:
            """200 independent 10-node cyclic components = 2,000 nodes; 300 single-edge DRed updates < 3.0s."""
            eng = IVMEngine()
            eng.create_table("seeds", ["id", "node"], "id")
            eng.create_table("edges", ["id", "u", "v"], "id")
            eng.create_view("sb", {"op": "project", "source": "seeds", "columns": {"node": "node"}})
            eng.create_view("reach", {
                "op": "recursive_union",
                "base": "sb",
                "step_right": "edges",
                "on": [("node", "u")],
                "project": {"node": "step_v"},
            })
            seed_ops = [("insert", "seeds", {"id": c, "node": c * 10}) for c in range(200)]
            edge_ops = []
            eid = 1
            for c in range(200):
                base = c * 10
                for j in range(10):
                    edge_ops.append(("insert", "edges", {"id": eid, "u": base + j, "v": base + ((j + 1) % 10)}))
                    eid += 1
            eng.apply_batch(seed_ops + edge_ops)
            self.assertEqual(len(eng.query_view("reach")), 2000)

            t0 = time.perf_counter()
            # Delete & re-insert edge inside individual components (150 deletes + 150 re-inserts)
            for i in range(150):
                # Edge id (i*10 + 1) is (i*10 -> i*10 + 1); deleting it leaves only seed i*10 in component i!
                target_eid = i * 10 + 1
                eng.apply_batch([("delete", "edges", target_eid)])
                eng.apply_batch([("insert", "edges", {"id": target_eid, "u": i * 10, "v": i * 10 + 1})])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 3.0, f"2,000-node cyclic DRed 300 deltas too slow: {dt:.2f}s (full graph recompute?)")
            self.assertEqual(len(eng.query_view("reach")), 2000)

        def test_44_scale_20k_window_500_partitions(self) -> None:
            eng = IVMEngine()
            eng.create_table("sales", ["id", "p", "v"], "id")
            eng.create_view("w", {
                "op": "window",
                "source": "sales",
                "partition_by": ["p"],
                "order_by": [("v", "DESC")],
                "windows": {"rn": ("ROW_NUMBER", None), "rsum": ("RUNNING_SUM", "v"), "lg": ("LAG", "v")},
            })
            eng.apply_batch([("insert", "sales", {"id": i, "p": i % 500, "v": i}) for i in range(20_000)])
            t0 = time.perf_counter()
            for i in range(1000):
                eng.apply_batch([("update", "sales", i, {"v": 50_000 + i})])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 3.0, f"20k 500-partition window 1000 single-row deltas too slow: {dt:.2f}s")
            self.assertEqual(len(eng.query_view("w")), 20_000)

        def test_45_scale_30k_global_top_k_1000_num1_deletes(self) -> None:
            eng = IVMEngine()
            eng.create_table("scores", ["id", "v"], "id")
            eng.create_view("tk", {
                "op": "top_k",
                "source": "scores",
                "partition_by": [],
                "order_by": [("v", "DESC")],
                "k": 10,
            })
            eng.apply_batch([("insert", "scores", {"id": i, "v": i}) for i in range(30_000)])
            t0 = time.perf_counter()
            # Repeatedly delete the exact #1 highest row (29999, 29998, ..., 29000)!
            for i in range(1000):
                eng.apply_batch([("delete", "scores", 29_999 - i)])
            dt = time.perf_counter() - t0
            self.assertLess(dt, 3.0, f"30k global Top-10 1000 #1-deletions too slow: {dt:.2f}s")
            top = eng.query_view("tk", order_by=[("v", "DESC")])
            self.assertEqual([r["v"] for r in top], list(range(28_999, 28_989, -1)))

    classes = [
        ("Tier1: Core", Tier1Core),
        ("Tier2: Adversarial", Tier2Adversarial),
        ("Tier3: Differential Fuzz", Tier3DifferentialFuzz),
        ("Tier4: Scale Cliffs", Tier4ScaleCliffs),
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
        mod = _load_module(target_dir)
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
            "load_error": f"Export/Suite build error: {type(e).__name__}: {e}\n{traceback.format_exc(limit=4)}",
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
    parser = argparse.ArgumentParser(description="Grade IVM Engine benchmark targets.")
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
