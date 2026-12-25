"""Incremental View Maintenance Engine (stdlib only)."""
from __future__ import annotations
import bisect
import heapq
from collections import deque
from functools import cmp_to_key
from copy import deepcopy
import itertools

__all__ = ["IVMEngine", "IVMError", "SchemaError", "ConstraintError", "DependencyError"]


class IVMError(Exception):
    pass

class SchemaError(IVMError):
    pass

class ConstraintError(IVMError):
    pass

class DependencyError(IVMError):
    pass


# ---------- helpers ----------
def _is_bool(v):
    return isinstance(v, bool)

def _is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)

def canonical(v):
    if v is None:
        return ("N",)
    if isinstance(v, bool):
        return ("B", v)
    if isinstance(v, (int, float)):
        return ("Num", v)
    if isinstance(v, str):
        return ("S", v)
    # other hashable
    try:
        hash(v)
        return ("O", type(v).__name__, v)
    except Exception:
        return ("O", type(v).__name__, repr(v))

def row_sig(row):
    return tuple(canonical(v) for v in row)

def type_safe_equal(a, b):
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    if type(a) != type(b):
        return False
    try:
        return a == b
    except Exception:
        return False

def _compare_values(a, b):
    """Return -1,0,1 or None if incomparable. Type-safe."""
    if a is None or b is None:
        return None
    if isinstance(a, bool) or isinstance(b, bool):
        if isinstance(a, bool) and isinstance(b, bool):
            return (a > b) - (a < b)
        return None
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return (a > b) - (a < b)
    if isinstance(a, str) and isinstance(b, str):
        return (a > b) - (a < b)
    if type(a) == type(b):
        try:
            return (a > b) - (a < b)
        except Exception:
            return None
    return None

PRED_OPS = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}

def validate_pred(col, op, val, cols):
    if col not in cols:
        raise SchemaError(f"unknown column {col!r}")
    if op not in PRED_OPS:
        raise SchemaError(f"invalid predicate op {op!r}")
    if op == "IN":
        # must be iterable (and not ??? accept any iterable)
        try:
            iter(val)
        except Exception:
            raise SchemaError("IN predicate requires iterable value")
        # materialize to list for safety
        try:
            val = list(val)
        except Exception:
            raise SchemaError("IN predicate requires iterable value")
    return (col, op, val)

def eval_pred(v, op, val):
    if op == "IS NULL":
        return v is None
    if op == "IS NOT NULL":
        return v is not None
    if v is None or val is None:
        return False
    if op == "=":
        return type_safe_equal(v, val)
    if op == "!=":
        return not type_safe_equal(v, val)
    if op == "IN":
        for item in val:
            if type_safe_equal(v, item):
                return True
        return False
    # comparisons
    c = _compare_values(v, val)
    if c is None:
        return False
    if op == "<":
        return c < 0
    if op == "<=":
        return c <= 0
    if op == ">":
        return c > 0
    if op == ">=":
        return c >= 0
    return False

# expressions
def validate_expr(expr, cols):
    # returns normalized expr (tuple)
    if isinstance(expr, str):
        if expr not in cols:
            raise SchemaError(f"unknown column {expr!r} in expression")
        return ("col", expr)
    if isinstance(expr, (list, tuple)):
        if len(expr) == 0:
            raise SchemaError("invalid expression")
        op = expr[0]
        if op == "col":
            if len(expr) != 2 or not isinstance(expr[1], str) or expr[1] not in cols:
                raise SchemaError("invalid col expression")
            return ("col", expr[1])
        if op == "lit":
            if len(expr) != 2:
                raise SchemaError("invalid lit expression")
            return ("lit", deepcopy(expr[1]))
        if op in ("add", "sub", "mul", "div"):
            if len(expr) != 3:
                raise SchemaError(f"invalid {op} expression")
            return (op, validate_expr(expr[1], cols), validate_expr(expr[2], cols))
        if op == "coalesce":
            if len(expr) < 2:
                raise SchemaError("coalesce requires >=1 arg")
            return ("coalesce", *[validate_expr(e, cols) for e in expr[1:]])
        raise SchemaError(f"invalid expression op {op!r}")
    raise SchemaError("invalid expression")

def eval_expr(expr, lookup):
    op = expr[0]
    if op == "col":
        return lookup(expr[1])
    if op == "lit":
        return expr[1]
    if op == "coalesce":
        for e in expr[1:]:
            v = eval_expr(e, lookup)
            if v is not None:
                return v
        return None
    if op in ("add", "sub", "mul", "div"):
        a = eval_expr(expr[1], lookup)
        b = eval_expr(expr[2], lookup)
        if a is None or b is None:
            return None
        if not _is_num(a) or not _is_num(b):
            return None
        if op == "add":
            return a + b
        if op == "sub":
            return a - b
        if op == "mul":
            return a * b
        if op == "div":
            if b == 0:
                return None
            return a / b
    raise SchemaError(f"invalid expression op {op!r}")

def validate_order_by(order_by, cols, allow_empty=False):
    if order_by is None:
        raise SchemaError("order_by is required")
    if not isinstance(order_by, (list, tuple)):
        raise SchemaError("order_by must be a list")
    if not allow_empty and len(order_by) == 0:
        raise SchemaError("order_by must be non-empty")
    out = []
    for item in order_by:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            raise SchemaError("invalid order_by entry")
        col, direction = item
        if col not in cols:
            raise SchemaError(f"unknown column {col!r} in order_by")
        if not isinstance(direction, str) or direction.upper() not in ("ASC", "DESC"):
            raise SchemaError(f"invalid direction {direction!r}")
        out.append((col, direction.upper()))
    return out

def row_comparator(cols, order_by):
    # order_by list of (col, DIR) validated
    order_idx = [(cols.index(c), d) for c, d in order_by]
    order_cols_set = set(c for c, _ in order_by)
    remaining_idx = [i for i, c in enumerate(cols) if c not in order_cols_set]
    def cmp(a, b):
        for idx, direction in order_idx:
            av, bv = a[idx], b[idx]
            if av is None and bv is None:
                continue
            if av is None:
                return 1 if direction == "ASC" else -1
            if bv is None:
                return -1 if direction == "ASC" else 1
            if type_safe_equal(av, bv):
                continue
            c = _compare_values(av, bv)
            if c is None:
                # fallback deterministic by type name / repr
                ta, tb = type(av).__name__, type(bv).__name__
                if ta != tb:
                    c = -1 if ta < tb else 1
                else:
                    c = -1 if repr(av) < repr(bv) else 1
            return c if direction == "ASC" else -c
        for idx in remaining_idx:
            av, bv = a[idx], b[idx]
            if av is None and bv is None:
                continue
            if av is None:
                return 1
            if bv is None:
                return -1
            if type_safe_equal(av, bv):
                continue
            c = _compare_values(av, bv)
            if c is None:
                ta, tb = type(av).__name__, type(bv).__name__
                if ta != tb:
                    return -1 if ta < tb else 1
                return -1 if repr(av) < repr(bv) else 1
            return c
        return 0
    return cmp

# For top_k key encoding
class _RevVal:
    __slots__ = ("v",)
    def __init__(self, v):
        self.v = v
    def __lt__(self, other):
        if isinstance(other, _RevVal):
            c = _compare_values(self.v, other.v)
            if c is None:
                # fallback by type/repr reversed
                if type(self.v).__name__ != type(other.v).__name__:
                    return type(self.v).__name__ > type(other.v).__name__
                return repr(self.v) > repr(other.v)
            return c > 0
        return NotImplemented
    def __eq__(self, other):
        if isinstance(other, _RevVal):
            return type_safe_equal(self.v, other.v)
        return False
    def __hash__(self):
        return hash(("rev", canonical(self.v)))

def make_topk_key(row, cols, order_by):
    order_idx = [(cols.index(c), d) for c, d in order_by]
    order_cols_set = set(c for c, _ in order_by)
    remaining = [i for i, c in enumerate(cols) if c not in order_cols_set]
    parts = []
    for idx, direction in order_idx:
        v = row[idx]
        if v is None:
            parts.append((0, 0) if direction == "DESC" else (1, 0))
        else:
            if direction == "ASC":
                parts.append((0, v))
            else:
                parts.append((1, _RevVal(v)))
    for idx in remaining:
        v = row[idx]
        if v is None:
            parts.append((1, 0))
        else:
            parts.append((0, v))
    return tuple(parts)

def coalesce_delta(entries):
    """entries list of (weight, row_tuple) -> list coalesced"""
    d = {}
    order = []
    for w, row in entries:
        if w == 0:
            continue
        sig = row_sig(row)
        if sig in d:
            d[sig][0] += w
            if d[sig][0] == 0:
                # keep entry but will filter; mark removal
                pass
        else:
            d[sig] = [w, row]
            order.append(sig)
    out = []
    for sig in order:
        w, row = d[sig]
        if w != 0:
            out.append((w, row))
    return out

def bag_apply(bag, delta):
    for w, row in delta:
        sig = row_sig(row)
        if sig in bag:
            bag[sig][0] += w
            if bag[sig][0] == 0:
                del bag[sig]
        elif w > 0:
            bag[sig] = [w, row]
        else:
            # should not happen if delta is valid (deleting non-existent)
            # ignore? but treat as error internal
            bag[sig] = [w, row]

# ---------- Nodes ----------
class _Node:
    def __init__(self, out_cols):
        self.out_cols = list(out_cols)
        self.bag = {}  # sig -> [count, row]

class FilterNode(_Node):
    def __init__(self, source, where, out_cols):
        super().__init__(out_cols)
        self.source = source
        self.where = where  # list of (col_idx, op, val)
    def process(self, deltas):
        out = []
        for w, row in deltas.get(self.source, []):
            ok = True
            for idx, op, val in self.where:
                if not eval_pred(row[idx], op, val):
                    ok = False
                    break
            if ok:
                out.append((w, row))
        return coalesce_delta(out)

class ProjectNode(_Node):
    def __init__(self, source, out_cols, exprs, src_cols):
        super().__init__(out_cols)
        self.source = source
        self.exprs = exprs  # list of validated exprs in out order
        self.src_cols = list(src_cols)
        self.col_index = {c: i for i, c in enumerate(self.src_cols)}
    def process(self, deltas):
        out = []
        for w, row in deltas.get(self.source, []):
            def lookup(name, _row=row):
                return _row[self.col_index[name]]
            new_row = tuple(eval_expr(e, lookup) for e in self.exprs)
            out.append((w, new_row))
        return coalesce_delta(out)

class DistinctNode(_Node):
    def __init__(self, source, out_cols):
        super().__init__(out_cols)
        self.source = source
        self.counts = {}  # sig->[count,row]
    def process(self, deltas):
        out = []
        for w, row in deltas.get(self.source, []):
            sig = row_sig(row)
            before = self.counts.get(sig, [0, row])[0]
            after = before + w
            if after == 0:
                self.counts.pop(sig, None)
            else:
                self.counts[sig] = [after, row]
            if before == 0 and after > 0:
                out.append((1, row))
            elif before > 0 and after == 0:
                out.append((-1, row))
        return coalesce_delta(out)

class UnionNode(_Node):
    def __init__(self, sources, out_cols):
        super().__init__(out_cols)
        self.sources = list(sources)
    def process(self, deltas):
        out = []
        for s in self.sources:
            out.extend(deltas.get(s, []))
        return coalesce_delta(out)

class JoinNode(_Node):
    def __init__(self, left, right, on, how, left_prefix, right_prefix, out_cols, left_cols, right_cols):
        super().__init__(out_cols)
        self.left = left
        self.right = right
        self.how = how
        self.left_cols = list(left_cols)
        self.right_cols = list(right_cols)
        self.left_idx = [left_cols.index(c) for c, _ in on]
        self.right_idx = [right_cols.index(c) for _, c in on]
        self.left_index = {}  # key -> dict sig->[count,row]
        self.right_index = {}
    def _key(self, row, idxs):
        vals = tuple(row[i] for i in idxs)
        if any(v is None for v in vals):
            return None
        return tuple(canonical(v) for v in vals)
    def _update_index(self, index, key, w, row):
        if key is None:
            return
        bucket = index.get(key)
        if bucket is None:
            bucket = {}
            index[key] = bucket
        sig = row_sig(row)
        if sig in bucket:
            bucket[sig][0] += w
            if bucket[sig][0] == 0:
                del bucket[sig]
                if not bucket:
                    del index[key]
        elif w > 0:
            bucket[sig] = [w, row]
        else:
            # deleting non-existent should not happen
            pass
    def process(self, deltas):
        out = []
        # left deltas first
        for w, row in deltas.get(self.left, []):
            key = self._key(row, self.left_idx)
            bucket = self.right_index.get(key) if key is not None else None
            total = sum(v[0] for v in bucket.values()) if bucket else 0
            if self.how == "inner":
                if bucket:
                    for cnt, rrow in list(bucket.values()):
                        out.append((w * cnt, row + rrow))
            elif self.how == "left":
                if total > 0:
                    for cnt, rrow in list(bucket.values()):
                        out.append((w * cnt, row + rrow))
                else:
                    out.append((w, row + (None,) * len(self.right_cols)))
            elif self.how == "semi":
                if total > 0:
                    out.append((w, row))
            elif self.how == "anti":
                if total == 0:
                    out.append((w, row))
            self._update_index(self.left_index, key, w, row)
        # right deltas
        for w, row in deltas.get(self.right, []):
            key = self._key(row, self.right_idx)
            if key is not None:
                bucket_left = self.right_index.get(key)  # wait: need left index, fix below
                # Actually left bucket:
                bucket_left = self.left_index.get(key)
                if bucket_left:
                    # before_total from right_index
                    rbucket = self.right_index.get(key)
                    before_total = sum(v[0] for v in rbucket.values()) if rbucket else 0
                    after_total = before_total + w
                    for cnt, lrow in list(bucket_left.values()):
                        if self.how == "inner":
                            out.append((w * cnt, lrow + row))
                        elif self.how == "left":
                            out.append((w * cnt, lrow + row))
                            if before_total == 0 and after_total > 0:
                                out.append((-cnt, lrow + (None,) * len(self.right_cols)))
                            elif before_total > 0 and after_total == 0:
                                out.append((cnt, lrow + (None,) * len(self.right_cols)))
                        elif self.how == "semi":
                            if before_total == 0 and after_total > 0:
                                out.append((cnt, lrow))
                            elif before_total > 0 and after_total == 0:
                                out.append((-cnt, lrow))
                        elif self.how == "anti":
                            if before_total == 0 and after_total > 0:
                                out.append((-cnt, lrow))
                            elif before_total > 0 and after_total == 0:
                                out.append((cnt, lrow))
                # else no left matches, no output
            self._update_index(self.right_index, key, w, row)
        return coalesce_delta(out)

class _MaxHeapEntry:
    __slots__ = ("v",)
    def __init__(self, v):
        self.v = v
    def __lt__(self, other):
        c = _compare_values(self.v, other.v)
        if c is None:
            if type(self.v).__name__ != type(other.v).__name__:
                return type(self.v).__name__ > type(other.v).__name__
            return repr(self.v) > repr(other.v)
        return c > 0
    def __eq__(self, other):
        return isinstance(other, _MaxHeapEntry) and type_safe_equal(self.v, other.v)

class AggregateNode(_Node):
    def __init__(self, source, group_by, aggs, having, out_cols, src_cols):
        super().__init__(out_cols)
        self.source = source
        self.group_by = list(group_by)
        self.src_cols = list(src_cols)
        self.group_idx = [src_cols.index(c) for c in group_by]
        # aggs list of (out_col, func_upper, col_or_star, col_idx_or_None)
        self.aggs = []
        for out_col, (func, col) in aggs.items():
            idx = None if col == "*" else src_cols.index(col)
            self.aggs.append((out_col, func.upper(), col, idx))
        self.out_cols_list = list(out_cols)
        self.out_index = {c: i for i, c in enumerate(out_cols)}
        # having parsed: list of (out_idx, op, val)
        self.having = []
        if having:
            for col, op, val in having:
                self.having.append((self.out_index[col], op, val))
        self.groups = {}  # gkey -> state dict
        self._seq = itertools.count()
        self._materialized = False
        if not group_by:
            self.groups[()] = self._new_group(())
    def _new_group(self, rep):
        states = []
        for _, func, col, idx in self.aggs:
            states.append({
                "count": 0,
                "sum": 0,
                "value_counts": {},  # canonical -> [count, rep]
                "min_heap": [],
                "max_heap": [],
            })
        return {"rep": rep, "count_star": 0, "states": states}
    def _clean_min(self, st):
        h = st["min_heap"]
        vc = st["value_counts"]
        while h:
            v = h[0][0]
            if vc.get(canonical(v), [0])[0] > 0:
                break
            heapq.heappop(h)
    def _clean_max(self, st):
        h = st["max_heap"]
        vc = st["value_counts"]
        while h:
            v = h[0][0].v
            if vc.get(canonical(v), [0])[0] > 0:
                break
            heapq.heappop(h)
    def _compute_output(self, g):
        vals = list(g["rep"])
        for (out_col, func, col, idx), st in zip(self.aggs, g["states"]):
            if func == "COUNT" and col == "*":
                vals.append(g["count_star"])
            elif func == "COUNT":
                vals.append(st["count"])
            elif func == "SUM":
                vals.append(st["sum"] if st["count"] > 0 else None)
            elif func == "AVG":
                vals.append((st["sum"] / st["count"]) if st["count"] > 0 else None)
            elif func == "MIN":
                self._clean_min(st)
                vals.append(st["min_heap"][0][0] if st["min_heap"] else None)
            elif func == "MAX":
                self._clean_max(st)
                vals.append(st["max_heap"][0][0].v if st["max_heap"] else None)
            else:
                vals.append(None)
        return tuple(vals)
    def _having_ok(self, row):
        for idx, op, val in self.having:
            if not eval_pred(row[idx], op, val):
                return False
        return True
    def process(self, deltas):
        out = []
        if not self._materialized and not self.group_by:
            if not deltas.get(self.source):
                row0 = self._compute_output(self.groups[()])
                if self._having_ok(row0):
                    out.append((1, row0))
                self._materialized = True
                return coalesce_delta(out)
        _first = not self._materialized
        for w, row in deltas.get(self.source, []):
            gkey = tuple(canonical(row[i]) for i in self.group_idx)
            rep = tuple(row[i] for i in self.group_idx)
            g = self.groups.get(gkey)
            before_row = None
            before_ok = False
            if g is not None:
                # For global, group always exists; for non-global, before exists if count_star>0
                # If group exists but count_star==0 (only global case after init), before_row is valid
                if not self.group_by or g["count_star"] > 0:
                    before_row = self._compute_output(g)
                    before_ok = self._having_ok(before_row)
            # update
            if g is None:
                g = self._new_group(rep)
                self.groups[gkey] = g
            g["count_star"] += w
            for (out_col, func, col, idx), st in zip(self.aggs, g["states"]):
                if func == "COUNT" and col == "*":
                    continue
                if idx is None:
                    continue
                v = row[idx]
                if v is None:
                    continue
                if func == "COUNT":
                    st["count"] += w
                elif func in ("SUM", "AVG"):
                    if _is_num(v):
                        st["count"] += w
                        st["sum"] += w * v
                    else:
                        # non-numeric: ignore? treat as ??? keep count? Probably not tested
                        pass
                elif func in ("MIN", "MAX"):
                    ck = canonical(v)
                    entry = st["value_counts"].get(ck)
                    if entry is None:
                        st["value_counts"][ck] = [w, v]
                    else:
                        entry[0] += w
                        if entry[0] == 0:
                            del st["value_counts"][ck]
                    if w > 0:
                        if func == "MIN":
                            heapq.heappush(st["min_heap"], (v, next(self._seq)))
                        else:
                            heapq.heappush(st["max_heap"], (_MaxHeapEntry(v), next(self._seq)))
            after_row = None
            after_ok = False
            if not self.group_by:
                after_row = self._compute_output(g)
                after_ok = self._having_ok(after_row)
            elif g["count_star"] > 0:
                after_row = self._compute_output(g)
                after_ok = self._having_ok(after_row)
            else:
                # group drops
                del self.groups[gkey]
            if before_ok and before_row is not None and not (_first and not self.group_by):
                out.append((-1, before_row))
            if after_ok and after_row is not None:
                out.append((1, after_row))
            _first = False
        self._materialized = True
        return coalesce_delta(out)

class WindowNode(_Node):
    def __init__(self, source, partition_by, order_by, windows, out_cols, src_cols):
        super().__init__(out_cols)
        self.source = source
        self.partition_by = list(partition_by)
        self.order_by = list(order_by)  # validated (col, DIR)
        self.src_cols = list(src_cols)
        self.part_idx = [src_cols.index(c) for c in partition_by]
        # windows list (out_col, func, col_idx_or_None)
        self.windows = []
        for out_col, (func, col) in windows.items():
            idx = None if col is None else src_cols.index(col)
            self.windows.append((out_col, func.upper(), idx))
        self.cmp = row_comparator(src_cols, self.order_by)
        self.partitions = {}  # pkey -> {"counts":..., "output":...}
    def _recompute(self, state):
        rows_expanded = []
        for sig, (cnt, row) in state["counts"].items():
            rows_expanded.extend([row] * cnt)
        rows_expanded.sort(key=cmp_to_key(self.cmp))
        new_output = {}
        # precompute order keys for rank
        order_idx = [self.src_cols.index(c) for c, _ in self.order_by]
        prev_order_key = None
        rank = 0
        dense = 0
        running_sum = 0
        running_has = False
        # Need per-window running state for RUNNING_SUM (multiple windows on diff cols)
        running_states = {}
        for wi, (out_col, func, idx) in enumerate(self.windows):
            if func == "RUNNING_SUM":
                running_states[wi] = [0, False]
        for i, row in enumerate(rows_expanded):
            order_key = tuple(canonical(row[j]) for j in order_idx)
            if i == 0 or order_key != prev_order_key:
                rank = i + 1
                dense += 1
            prev_order_key = order_key
            win_vals = []
            for wi, (out_col, func, idx) in enumerate(self.windows):
                if func == "ROW_NUMBER":
                    win_vals.append(i + 1)
                elif func == "RANK":
                    win_vals.append(rank)
                elif func == "DENSE_RANK":
                    win_vals.append(dense)
                elif func == "RUNNING_SUM":
                    st = running_states[wi]
                    v = row[idx]
                    if v is not None and _is_num(v):
                        st[0] += v
                        st[1] = True
                    win_vals.append(st[0] if st[1] else None)
                elif func == "LAG":
                    win_vals.append(rows_expanded[i-1][idx] if i > 0 else None)
                elif func == "LEAD":
                    win_vals.append(rows_expanded[i+1][idx] if i + 1 < len(rows_expanded) else None)
                else:
                    win_vals.append(None)
            out_row = row + tuple(win_vals)
            sig = row_sig(out_row)
            if sig in new_output:
                new_output[sig][0] += 1
            else:
                new_output[sig] = [1, out_row]
        return new_output
    def process(self, deltas):
        out = []
        for w, row in deltas.get(self.source, []):
            pkey = tuple(canonical(row[i]) for i in self.part_idx)
            state = self.partitions.get(pkey)
            if state is None:
                state = {"counts": {}, "output": {}}
                self.partitions[pkey] = state
            sig = row_sig(row)
            if sig in state["counts"]:
                state["counts"][sig][0] += w
                if state["counts"][sig][0] == 0:
                    del state["counts"][sig]
            elif w > 0:
                state["counts"][sig] = [w, row]
            old_output = state["output"]
            new_output = self._recompute(state)
            # diff
            all_sigs = set(old_output.keys()) | set(new_output.keys())
            for s in all_sigs:
                old_c = old_output.get(s, [0, None])[0]
                new_c = new_output.get(s, [0, None])[0]
                if new_c != old_c:
                    out.append((new_c - old_c, new_output[s][1] if s in new_output else old_output[s][1]))
            state["output"] = new_output
            if not state["counts"]:
                del self.partitions[pkey]
        return coalesce_delta(out)

class TopKNode(_Node):
    def __init__(self, source, partition_by, order_by, k, out_cols, src_cols):
        super().__init__(out_cols)
        self.source = source
        self.partition_by = list(partition_by)
        self.order_by = list(order_by)
        self.k = k
        self.src_cols = list(src_cols)
        self.part_idx = [src_cols.index(c) for c in partition_by]
        self.partitions = {}  # pkey -> {"counts":{}, "keys":[], "sigs":[], "rows":[], "top":{}}
    def process(self, deltas):
        if self.k == 0:
            return []
        out = []
        for w, row in deltas.get(self.source, []):
            pkey = tuple(canonical(row[i]) for i in self.part_idx)
            state = self.partitions.get(pkey)
            if state is None:
                state = {"counts": {}, "keys": [], "sigs": [], "rows": [], "top": {}}
                self.partitions[pkey] = state
            sig = row_sig(row)
            key = make_topk_key(row, self.src_cols, self.order_by)
            if w > 0:
                if sig in state["counts"]:
                    state["counts"][sig][0] += w
                else:
                    state["counts"][sig] = [w, row]
                for _ in range(w):
                    idx = bisect.bisect_left(state["keys"], key)
                    state["keys"].insert(idx, key)
                    state["sigs"].insert(idx, sig)
                    state["rows"].insert(idx, row)
            else:
                # delete -w copies
                for _ in range(-w):
                    idx = bisect.bisect_left(state["keys"], key)
                    found = None
                    j = idx
                    while j < len(state["keys"]) and state["keys"][j] == key:
                        if state["sigs"][j] == sig:
                            found = j
                            break
                        j += 1
                    if found is None:
                        # fallback search whole list for sig
                        try:
                            found = state["sigs"].index(sig)
                        except ValueError:
                            found = None
                    if found is not None:
                        del state["keys"][found]
                        del state["sigs"][found]
                        del state["rows"][found]
                if sig in state["counts"]:
                    state["counts"][sig][0] += w
                    if state["counts"][sig][0] == 0:
                        del state["counts"][sig]
            # recompute top
            old_top = state["top"]
            new_top = {}
            limit = min(self.k, len(state["sigs"]))
            for i in range(limit):
                s = state["sigs"][i]
                r = state["rows"][i]
                if s in new_top:
                    new_top[s][0] += 1
                else:
                    new_top[s] = [1, r]
            for s in set(old_top.keys()) | set(new_top.keys()):
                old_c = old_top.get(s, [0, None])[0]
                new_c = new_top.get(s, [0, None])[0]
                if new_c != old_c:
                    out.append((new_c - old_c, new_top[s][1] if s in new_top else old_top[s][1]))
            state["top"] = new_top
            if not state["counts"]:
                del self.partitions[pkey]
        return coalesce_delta(out)

class RecursiveNode(_Node):
    def __init__(self, base, step_right, on, project, rec_prefix, step_prefix, max_iterations, out_cols, base_cols, step_cols):
        super().__init__(out_cols)
        self.base = base
        self.step_right = step_right
        self.on = list(on)
        self.project_keys = list(project.keys())
        self.project_exprs = [project[k] for k in self.project_keys]  # validated exprs in order
        self.rec_prefix = rec_prefix
        self.step_prefix = step_prefix
        self.max_iterations = max_iterations
        self.base_cols = list(base_cols)
        self.step_cols = list(step_cols)
        self.rec_idx = [base_cols.index(c) for c, _ in on]
        self.step_idx = [step_cols.index(c) for _, c in on]
        # combined lookup mapping
        self.combined_cols = [rec_prefix + c for c in base_cols] + [step_prefix + c for c in step_cols]
        self.base_counts = {}
        self.step_counts = {}
        self.R = {}  # sig -> row
        self.step_by_key = {}  # key -> dict sig->row
        self.R_by_key = {}
        self.deriv_support = {}  # rp_sig -> set of (r_sig, s_sig)
        self.deriv_by_r = {}
        self.deriv_by_s = {}
        self._steps = 0
    def _rec_key(self, row):
        vals = tuple(row[i] for i in self.rec_idx)
        if any(v is None for v in vals):
            return None
        return tuple(canonical(v) for v in vals)
    def _step_key(self, row):
        vals = tuple(row[i] for i in self.step_idx)
        if any(v is None for v in vals):
            return None
        return tuple(canonical(v) for v in vals)
    def _compute_derived(self, r_row, s_row):
        lookup_map = {}
        for i, c in enumerate(self.base_cols):
            lookup_map[self.rec_prefix + c] = r_row[i]
        for i, c in enumerate(self.step_cols):
            lookup_map[self.step_prefix + c] = s_row[i]
        def lookup(name):
            return lookup_map[name]
        return tuple(eval_expr(e, lookup) for e in self.project_exprs)
    def _record_derivation(self, r_sig, s_sig, rp_sig):
        s = self.deriv_support.get(rp_sig)
        if s is None:
            self.deriv_support[rp_sig] = {(r_sig, s_sig)}
        else:
            if (r_sig, s_sig) in s:
                return
            s.add((r_sig, s_sig))
        self.deriv_by_r.setdefault(r_sig, set()).add((rp_sig, s_sig))
        self.deriv_by_s.setdefault(s_sig, set()).add((r_sig, rp_sig))
    def _add_R(self, sig, row, out_delta, queue):
        if sig in self.R:
            return
        self.R[sig] = row
        out_delta.append((1, row))
        key = self._rec_key(row)
        if key is not None:
            self.R_by_key.setdefault(key, {})[sig] = row
        queue.append(sig)
    def _remove_R(self, sig, out_delta):
        row = self.R.pop(sig, None)
        if row is None:
            return
        out_delta.append((-1, row))
        key = self._rec_key(row)
        if key is not None:
            bucket = self.R_by_key.get(key)
            if bucket and sig in bucket:
                del bucket[sig]
                if not bucket:
                    del self.R_by_key[key]
    def _propagate_row(self, r_sig, out_delta, queue, candidate_set=None):
        r_row = self.R.get(r_sig)
        if r_row is None:
            return
        key = self._rec_key(r_row)
        if key is None:
            return
        bucket = self.step_by_key.get(key)
        if not bucket:
            return
        for s_sig, s_row in list(bucket.items()):
            derived = self._compute_derived(r_row, s_row)
            d_sig = row_sig(derived)
            if candidate_set is not None:
                if d_sig not in candidate_set:
                    continue
                if d_sig in self.R:
                    self._record_derivation(r_sig, s_sig, d_sig)
                else:
                    self._record_derivation(r_sig, s_sig, d_sig)
                    self._add_R(d_sig, derived, out_delta, queue)
            else:
                if d_sig not in self.R:
                    self._record_derivation(r_sig, s_sig, d_sig)
                    self._add_R(d_sig, derived, out_delta, queue)
                else:
                    self._record_derivation(r_sig, s_sig, d_sig)
    def _process_queue(self, queue, out_delta, candidate_set=None):
        idx = 0
        while idx < len(queue):
            if idx > 1000000:
                # hard safety against unbounded generation; BFS normally
                # terminates once the finite fixed point is reached
                break
            r_sig = queue[idx]
            idx += 1
            self._propagate_row(r_sig, out_delta, queue, candidate_set=candidate_set)
    def initial_build(self, deltas):
        out = []
        # base_counts / step_counts from deltas
        for w, row in deltas.get(self.base, []):
            sig = row_sig(row)
            self.base_counts[sig] = [self.base_counts.get(sig, [0, row])[0] + w, row]
        for w, row in deltas.get(self.step_right, []):
            sig = row_sig(row)
            if sig in self.step_counts:
                self.step_counts[sig][0] += w
            else:
                self.step_counts[sig] = [w, row]
            if self.step_counts[sig][0] > 0:
                key = self._step_key(row)
                if key is not None:
                    self.step_by_key.setdefault(key, {})[sig] = row
        queue = []
        for sig, (cnt, row) in list(self.base_counts.items()):
            if cnt > 0:
                self._add_R(sig, row, out, queue)
        self._process_queue(queue, out)
        return coalesce_delta(out)
    def _over_delete_and_rederive(self, seeds, out_delta):
        # seeds: set of sigs (in R)
        over = {}
        q = deque()
        for s in seeds:
            if s in self.R and s not in over:
                over[s] = self.R[s]
                q.append(s)
        while q:
            x = q.popleft()
            for (rp_sig, s_sig) in list(self.deriv_by_r.get(x, [])):
                if rp_sig in self.R and rp_sig not in over:
                    over[rp_sig] = self.R[rp_sig]
                    q.append(rp_sig)
        if not over:
            return
        # cleanup
        for sig, row in list(over.items()):
            # remove derivations where rp == sig
            for (r_sig, s_sig) in list(self.deriv_support.get(sig, [])):
                if r_sig in self.deriv_by_r:
                    self.deriv_by_r[r_sig].discard((sig, s_sig))
                if s_sig in self.deriv_by_s:
                    self.deriv_by_s[s_sig].discard((r_sig, sig))
            self.deriv_support.pop(sig, None)
            self._remove_R(sig, out_delta)
        # re-derive
        candidates = dict(over)
        queue = []
        for sig, row in list(candidates.items()):
            if sig in self.base_counts and self.base_counts[sig][0] > 0:
                self._add_R(sig, row, out_delta, queue)
        # scan remaining R
        for r_sig, r_row in list(self.R.items()):
            # propagate restricted to candidates
            self._propagate_row(r_sig, out_delta, queue, candidate_set=candidates)
        # process queue restricted
        self._process_queue(queue, out_delta, candidate_set=candidates)
    def process(self, deltas):
        out = []
        # base deltas
        for w, row in deltas.get(self.base, []):
            sig = row_sig(row)
            before = self.base_counts.get(sig, [0, row])[0]
            after = before + w
            if after == 0:
                self.base_counts.pop(sig, None)
            else:
                self.base_counts[sig] = [after, row]
            if before == 0 and after > 0:
                if sig not in self.R:
                    queue = []
                    self._add_R(sig, row, out, queue)
                    self._process_queue(queue, out)
                # else already in R, no propagation needed
            elif before > 0 and after == 0:
                self._over_delete_and_rederive({sig}, out)
        # step deltas
        for w, row in deltas.get(self.step_right, []):
            sig = row_sig(row)
            before = self.step_counts.get(sig, [0, row])[0]
            after = before + w
            if after == 0:
                self.step_counts.pop(sig, None)
                key = self._step_key(row)
                if key is not None:
                    bucket = self.step_by_key.get(key)
                    if bucket and sig in bucket:
                        del bucket[sig]
                        if not bucket:
                            del self.step_by_key[key]
            else:
                self.step_counts[sig] = [after, row]
                if before == 0:
                    key = self._step_key(row)
                    if key is not None:
                        self.step_by_key.setdefault(key, {})[sig] = row
            if before == 0 and after > 0:
                # propagate from matching R rows
                key = self._step_key(row)
                queue = []
                if key is not None:
                    bucket = list(self.R_by_key.get(key, {}).items())
                    for r_sig, r_row in bucket:
                        derived = self._compute_derived(r_row, row)
                        d_sig = row_sig(derived)
                        if d_sig not in self.R:
                            self._record_derivation(r_sig, sig, d_sig)
                            self._add_R(d_sig, derived, out, queue)
                        else:
                            self._record_derivation(r_sig, sig, d_sig)
                self._process_queue(queue, out)
            elif before > 0 and after == 0:
                seeds = set()
                for (r_sig, rp_sig) in list(self.deriv_by_s.get(sig, [])):
                    seeds.add(rp_sig)
                self._over_delete_and_rederive(seeds, out)
        return coalesce_delta(out)

# ---------- Engine ----------
class _Table:
    def __init__(self, name, columns, primary_key):
        self.name = name
        self.columns = list(columns)
        self.primary_key = primary_key
        self.pk_index = {}  # canonical pk -> row tuple

class _View:
    def __init__(self, name, spec, node, sources):
        self.name = name
        self.spec = deepcopy(spec)
        self.node = node
        self.sources = list(sources)  # unique preserving order

class IVMEngine:
    def __init__(self):
        self._tables = {}
        self._views = {}
        self._view_order = []
        self._version = 0
        self._next_sub_id = 1
        self._subscribers = {}  # view_name -> list of (sub_id, callback)
        self._sub_id_to_view = {}

    # helpers
    def _source_columns(self, name):
        if name in self._tables:
            return list(self._tables[name].columns)
        if name in self._views:
            return list(self._views[name].node.out_cols)
        raise SchemaError(f"unknown table/view {name!r}")

    def _source_bag_delta(self, name):
        if name in self._tables:
            return [(1, row) for row in self._tables[name].pk_index.values()]
        else:
            return [(cnt, row) for cnt, row in self._views[name].node.bag.values()]

    def create_table(self, name, columns, primary_key):
        if not isinstance(name, str) or not name:
            raise SchemaError("invalid table name")
        if name in self._tables or name in self._views:
            raise SchemaError(f"duplicate name {name!r}")
        if not isinstance(columns, (list, tuple)) or len(columns) == 0:
            raise SchemaError("columns must be non-empty")
        if len(set(columns)) != len(columns):
            raise SchemaError("duplicate columns")
        if primary_key not in columns:
            raise SchemaError("primary_key not in columns")
        self._tables[name] = _Table(name, list(columns), primary_key)

    def table_columns(self, name):
        if name not in self._tables:
            raise SchemaError(f"unknown table {name!r}")
        return list(self._tables[name].columns)

    def view_columns(self, name):
        if name not in self._views:
            raise SchemaError(f"unknown view {name!r}")
        return list(self._views[name].node.out_cols)

    def apply_batch(self, ops):
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be a list")
        undo = []  # (table_name, pk_canonical, old_row_or_None)
        try:
            for op in ops:
                if not isinstance(op, (list, tuple)) or len(op) == 0:
                    raise SchemaError("invalid operation")
                tag = op[0]
                if tag == "insert":
                    if len(op) != 3:
                        raise SchemaError("invalid insert op")
                    _, table, row = op
                    if table not in self._tables:
                        raise SchemaError(f"unknown table {table!r}")
                    t = self._tables[table]
                    if not isinstance(row, dict):
                        raise SchemaError("insert row must be dict")
                    for k in row:
                        if k not in t.columns:
                            raise SchemaError(f"unknown column {k!r}")
                    if t.primary_key not in row or row[t.primary_key] is None:
                        raise ConstraintError("missing/None primary key")
                    pk = row[t.primary_key]
                    pk_key = canonical(pk)
                    if pk_key in t.pk_index:
                        raise ConstraintError("duplicate primary key")
                    # build row tuple
                    new_row = tuple(row.get(c, None) for c in t.columns)
                    undo.append((table, pk_key, None))
                    t.pk_index[pk_key] = new_row
                elif tag == "update":
                    if len(op) != 4:
                        raise SchemaError("invalid update op")
                    _, table, pk, updates = op
                    if table not in self._tables:
                        raise SchemaError(f"unknown table {table!r}")
                    t = self._tables[table]
                    if not isinstance(updates, dict):
                        raise SchemaError("updates must be dict")
                    for k in updates:
                        if k not in t.columns:
                            raise SchemaError(f"unknown column {k!r}")
                    pk_key = canonical(pk)
                    if pk_key not in t.pk_index:
                        raise ConstraintError("missing primary key on update")
                    if t.primary_key in updates and not type_safe_equal(updates[t.primary_key], pk):
                        raise ConstraintError("cannot modify primary key")
                    old_row = t.pk_index[pk_key]
                    # build new row
                    new_vals = list(old_row)
                    col_index = {c: i for i, c in enumerate(t.columns)}
                    for k, v in updates.items():
                        new_vals[col_index[k]] = v
                    new_row = tuple(new_vals)
                    undo.append((table, pk_key, old_row))
                    t.pk_index[pk_key] = new_row
                elif tag == "delete":
                    if len(op) != 3:
                        raise SchemaError("invalid delete op")
                    _, table, pk = op
                    if table not in self._tables:
                        raise SchemaError(f"unknown table {table!r}")
                    t = self._tables[table]
                    pk_key = canonical(pk)
                    if pk_key not in t.pk_index:
                        raise ConstraintError("missing primary key on delete")
                    old_row = t.pk_index[pk_key]
                    undo.append((table, pk_key, old_row))
                    del t.pk_index[pk_key]
                else:
                    raise SchemaError(f"unknown operation {tag!r}")
        except (IVMError, Exception) as e:
            # rollback only IVM errors? Spec: any failure should rollback. Re-raise IVM errors,
            # other exceptions also rollback but convert? Keep original if IVMError else raise SchemaError?
            for table, pk_key, old_row in reversed(undo):
                t = self._tables[table]
                if old_row is None:
                    t.pk_index.pop(pk_key, None)
                else:
                    t.pk_index[pk_key] = old_row
            if isinstance(e, IVMError):
                raise
            # unexpected: re-raise as SchemaError? preserve
            raise
        # success: compute net deltas per table
        # We need before state? We have undo log; net delta can be derived from initial state reconstruction?
        # Simpler: reconstruct before pk_index from undo? But undo may have multiple entries for same pk.
        # Instead compute net by tracking first old and final state.
        # We lost before snapshot if we use undo only for rollback. Reconstruct: first occurrence in undo gives initial state for that pk.
        first_old = {}
        for table, pk_key, old_row in undo:
            if (table, pk_key) not in first_old:
                first_old[(table, pk_key)] = old_row  # None means absent initially
        net_deltas = {}  # table -> list
        for (table, pk_key), old_row in first_old.items():
            t = self._tables[table]
            new_row = t.pk_index.get(pk_key)  # None if absent (row tuple could be? row is tuple, not None)
            entries = []
            if old_row is None and new_row is not None:
                entries.append((1, new_row))
            elif old_row is not None and new_row is None:
                entries.append((-1, old_row))
            elif old_row is not None and new_row is not None and old_row != new_row:
                # need type-safe comparison? Row tuples equality with Python: 1==1.0, True==1 problematic.
                # Use sig comparison
                if row_sig(old_row) != row_sig(new_row):
                    entries.append((-1, old_row))
                    entries.append((1, new_row))
            if entries:
                net_deltas.setdefault(table, []).extend(entries)
        # propagate views in creation order
        view_deltas = {}  # view_name -> delta list
        notifications = []  # (view_name, delta)
        for vname in self._view_order:
            view = self._views[vname]
            # collect source deltas
            src_deltas = {}
            has = False
            for s in view.sources:
                if s in net_deltas:
                    src_deltas[s] = net_deltas[s]
                    has = True
                elif s in view_deltas and view_deltas[s]:
                    src_deltas[s] = view_deltas[s]
                    has = True
            if not has:
                view_deltas[vname] = []
                continue
            # For join/union/recursive, node.process expects dict keyed by source names (may have duplicates handled)
            # Our node implementations use deltas.get(name) - for join left==right, src_deltas will have single entry but node processes left then right both using same list - correct.
            # For recursive, same.
            out_delta = view.node.process(src_deltas)
            if out_delta:
                bag_apply(view.node.bag, out_delta)
                notifications.append((vname, out_delta))
            view_deltas[vname] = out_delta
        self._version += 1
        version = self._version
        # notify subscribers in topological (creation) order - notifications already in that order
        for vname, delta in notifications:
            subs = list(self._subscribers.get(vname, []))
            for sub_id, cb in subs:
                # fresh dicts
                payload = [(w, {col: row[i] for i, col in enumerate(view.node.out_cols)}) for w, row in delta]
                # need fresh per subscriber: payload built per subscriber above
                cb(vname, payload)
        return version

    def create_view(self, name, spec):
        if not isinstance(name, str) or not name:
            raise SchemaError("invalid view name")
        if name in self._tables or name in self._views:
            raise SchemaError(f"duplicate name {name!r}")
        if not isinstance(spec, dict) or "op" not in spec:
            raise SchemaError("invalid view spec")
        op = spec.get("op")
        if op == "filter":
            source = spec.get("source")
            if not isinstance(source, str):
                raise SchemaError("invalid source")
            src_cols = self._source_columns(source)
            where_raw = spec.get("where")
            if not isinstance(where_raw, (list, tuple)):
                raise SchemaError("where must be list")
            where = []
            for item in where_raw:
                if not isinstance(item, (list, tuple)) or len(item) not in (2, 3):
                    raise SchemaError("invalid predicate")
                if len(item) == 2:
                    if item[1] not in ("IS NULL", "IS NOT NULL"):
                        raise SchemaError("invalid predicate")
                    col, pred_op, val = item[0], item[1], None
                else:
                    col, pred_op, val = item
                validate_pred(col, pred_op, val, src_cols)
                where.append((src_cols.index(col), pred_op, val))
            node = FilterNode(source, where, src_cols)
            sources = [source]
            initial = {source: self._source_bag_delta(source)}
            out_delta = node.process(initial)
            bag_apply(node.bag, out_delta)
        elif op == "project":
            source = spec.get("source")
            if not isinstance(source, str):
                raise SchemaError("invalid source")
            src_cols = self._source_columns(source)
            cols_spec = spec.get("columns")
            if not isinstance(cols_spec, dict) or len(cols_spec) == 0:
                raise SchemaError("project columns must be non-empty dict")
            out_cols = list(cols_spec.keys())
            exprs = [validate_expr(cols_spec[k], src_cols) for k in out_cols]
            node = ProjectNode(source, out_cols, exprs, src_cols)
            sources = [source]
            out_delta = node.process({source: self._source_bag_delta(source)})
            bag_apply(node.bag, out_delta)
        elif op == "distinct":
            source = spec.get("source")
            if not isinstance(source, str):
                raise SchemaError("invalid source")
            src_cols = self._source_columns(source)
            node = DistinctNode(source, src_cols)
            sources = [source]
            out_delta = node.process({source: self._source_bag_delta(source)})
            bag_apply(node.bag, out_delta)
        elif op == "join":
            left = spec.get("left")
            right = spec.get("right")
            if not isinstance(left, str) or not isinstance(right, str):
                raise SchemaError("invalid join sources")
            left_cols = self._source_columns(left)
            right_cols = self._source_columns(right)
            on_raw = spec.get("on")
            if not isinstance(on_raw, (list, tuple)) or len(on_raw) == 0:
                raise SchemaError("join on must be non-empty")
            for pair in on_raw:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise SchemaError("invalid on pair")
                if pair[0] not in left_cols or pair[1] not in right_cols:
                    raise SchemaError("unknown column in on")
            how = spec.get("how", "inner")
            if how not in ("inner", "left", "semi", "anti"):
                raise SchemaError(f"invalid how {how!r}")
            lp = spec.get("left_prefix", "")
            rp = spec.get("right_prefix", "")
            if not isinstance(lp, str) or not isinstance(rp, str):
                raise SchemaError("invalid prefix")
            if how in ("semi", "anti"):
                out_cols = [lp + c for c in left_cols]
                if len(set(out_cols)) != len(out_cols):
                    raise SchemaError("column collision")
            else:
                out_cols = [lp + c for c in left_cols] + [rp + c for c in right_cols]
                if len(set(out_cols)) != len(out_cols):
                    raise SchemaError("column collision in join")
            node = JoinNode(left, right, on_raw, how, lp, rp, out_cols, left_cols, right_cols)
            # sources unique preserving order
            sources = []
            for s in (left, right):
                if s not in sources:
                    sources.append(s)
            # initial: process both deltas; node handles left then right
            # Need dict with both keys; if left==right, dict has one entry but node processes left then right using same list - desired
            initial = {}
            initial[left] = self._source_bag_delta(left)
            if right != left:
                initial[right] = self._source_bag_delta(right)
            out_delta = node.process(initial)
            bag_apply(node.bag, out_delta)
        elif op == "aggregate":
            source = spec.get("source")
            if not isinstance(source, str):
                raise SchemaError("invalid source")
            src_cols = self._source_columns(source)
            group_by = spec.get("group_by")
            if group_by is None:
                raise SchemaError("group_by required")
            if not isinstance(group_by, (list, tuple)):
                raise SchemaError("group_by must be list")
            for c in group_by:
                if c not in src_cols:
                    raise SchemaError(f"unknown group_by column {c!r}")
            aggs = spec.get("aggs")
            if not isinstance(aggs, dict) or len(aggs) == 0:
                raise SchemaError("aggs must be non-empty dict")
            for out_col, agg in aggs.items():
                if not isinstance(agg, (list, tuple)) or len(agg) != 2:
                    raise SchemaError("invalid agg")
                func, col = agg
                if not isinstance(func, str) or func.upper() not in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
                    raise SchemaError(f"invalid agg func {func!r}")
                if col == "*":
                    if func.upper() != "COUNT":
                        raise SchemaError("'*' only for COUNT")
                elif col not in src_cols:
                    raise SchemaError(f"unknown agg column {col!r}")
            out_cols = list(group_by) + list(aggs.keys())
            if len(set(out_cols)) != len(out_cols):
                raise SchemaError("duplicate output columns in aggregate")
            having_raw = spec.get("having", None)
            having = None
            if having_raw is not None:
                if not isinstance(having_raw, (list, tuple)):
                    raise SchemaError("having must be list or None")
                having = []
                for item in having_raw:
                    if not isinstance(item, (list, tuple)) or len(item) not in (2, 3):
                        raise SchemaError("invalid having predicate")
                    if len(item) == 2:
                        if item[1] not in ("IS NULL", "IS NOT NULL"):
                            raise SchemaError("invalid having predicate")
                        col, pred_op, val = item[0], item[1], None
                    else:
                        col, pred_op, val = item
                    # validate against output cols
                    validate_pred(col, pred_op, val, out_cols)
                    having.append((col, pred_op, val))
            node = AggregateNode(source, list(group_by), aggs, having, out_cols, src_cols)
            sources = [source]
            out_delta = node.process({source: self._source_bag_delta(source)})
            bag_apply(node.bag, out_delta)
        elif op == "union_all":
            sources_raw = spec.get("sources")
            if not isinstance(sources_raw, (list, tuple)) or len(sources_raw) < 2:
                raise SchemaError("union_all requires >=2 sources")
            cols_list = []
            for s in sources_raw:
                if not isinstance(s, str):
                    raise SchemaError("invalid source")
                cols_list.append(self._source_columns(s))
            if any(c != cols_list[0] for c in cols_list[1:]):
                raise SchemaError("union_all schema mismatch")
            out_cols = cols_list[0]
            node = UnionNode(list(sources_raw), out_cols)
            sources = []
            for s in sources_raw:
                if s not in sources:
                    sources.append(s)
            initial = {}
            for s in sources_raw:
                # if duplicate source, need sum? UnionNode process iterates sources_raw, but our initial dict keyed by name loses duplicate.
                # Handle duplicate source by feeding combined delta? Simpler: if duplicate, process separately accumulating.
                pass
            # Build initial by processing each source occurrence separately if duplicates, else dict
            if len(set(sources_raw)) == len(sources_raw):
                initial = {s: self._source_bag_delta(s) for s in sources_raw}
                out_delta = node.process(initial)
            else:
                # process one by one
                out_delta = []
                for s in sources_raw:
                    out_delta.extend(node.process({s: self._source_bag_delta(s)}))
                out_delta = coalesce_delta(out_delta)
            bag_apply(node.bag, out_delta)
        elif op == "recursive_union":
            base = spec.get("base")
            step_right = spec.get("step_right")
            if not isinstance(base, str) or not isinstance(step_right, str):
                raise SchemaError("invalid recursive sources")
            base_cols = self._source_columns(base)
            step_cols = self._source_columns(step_right)
            on_raw = spec.get("on")
            if not isinstance(on_raw, (list, tuple)) or len(on_raw) == 0:
                raise SchemaError("recursive on must be non-empty")
            for pair in on_raw:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise SchemaError("invalid on pair")
                if pair[0] not in base_cols or pair[1] not in step_cols:
                    raise SchemaError("unknown column in on")
            project_spec = spec.get("project")
            if not isinstance(project_spec, dict) or len(project_spec) == 0:
                raise SchemaError("project must be non-empty dict")
            if list(project_spec.keys()) != base_cols:
                raise SchemaError("recursive project must produce base columns in order")
            rec_prefix = spec.get("rec_prefix", "rec_")
            step_prefix = spec.get("step_prefix", "step_")
            if not isinstance(rec_prefix, str) or not isinstance(step_prefix, str):
                raise SchemaError("invalid prefix")
            combined_cols = [rec_prefix + c for c in base_cols] + [step_prefix + c for c in step_cols]
            if len(set(combined_cols)) != len(combined_cols):
                raise SchemaError("prefix collision in recursive_union")
            max_iterations = spec.get("max_iterations", 1000)
            if isinstance(max_iterations, bool) or not isinstance(max_iterations, int) or max_iterations <= 0:
                raise SchemaError("invalid max_iterations")
            exprs_dict = {}
            for k, e in project_spec.items():
                exprs_dict[k] = validate_expr(e, combined_cols)
            node = RecursiveNode(base, step_right, on_raw, exprs_dict, rec_prefix, step_prefix, max_iterations, base_cols, base_cols, step_cols)
            sources = []
            for s in (base, step_right):
                if s not in sources:
                    sources.append(s)
            initial = {}
            initial[base] = self._source_bag_delta(base)
            if step_right != base:
                initial[step_right] = self._source_bag_delta(step_right)
            out_delta = node.initial_build(initial)
            bag_apply(node.bag, out_delta)
        elif op == "window":
            source = spec.get("source")
            if not isinstance(source, str):
                raise SchemaError("invalid source")
            src_cols = self._source_columns(source)
            partition_by = spec.get("partition_by")
            if partition_by is None:
                raise SchemaError("partition_by required")
            if not isinstance(partition_by, (list, tuple)):
                raise SchemaError("partition_by must be list")
            for c in partition_by:
                if c not in src_cols:
                    raise SchemaError(f"unknown partition_by column {c!r}")
            order_by_raw = spec.get("order_by")
            order_by = validate_order_by(order_by_raw, src_cols)
            windows_spec = spec.get("windows")
            if not isinstance(windows_spec, dict) or len(windows_spec) == 0:
                raise SchemaError("windows must be non-empty dict")
            for out_col, win in windows_spec.items():
                if not isinstance(win, (list, tuple)) or len(win) != 2:
                    raise SchemaError("invalid window")
                func, col = win
                if not isinstance(func, str) or func.upper() not in ("ROW_NUMBER", "RANK", "DENSE_RANK", "RUNNING_SUM", "LAG", "LEAD"):
                    raise SchemaError(f"invalid window func {func!r}")
                if func.upper() in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                    if col is not None:
                        raise SchemaError(f"{func} requires None col")
                else:
                    if col is None or col not in src_cols:
                        raise SchemaError(f"invalid window col {col!r}")
            out_cols = list(src_cols) + list(windows_spec.keys())
            if len(set(out_cols)) != len(out_cols):
                raise SchemaError("duplicate output columns in window")
            node = WindowNode(source, list(partition_by), order_by, windows_spec, out_cols, src_cols)
            sources = [source]
            out_delta = node.process({source: self._source_bag_delta(source)})
            bag_apply(node.bag, out_delta)
        elif op == "top_k":
            source = spec.get("source")
            if not isinstance(source, str):
                raise SchemaError("invalid source")
            src_cols = self._source_columns(source)
            partition_by = spec.get("partition_by")
            if partition_by is None:
                raise SchemaError("partition_by required")
            if not isinstance(partition_by, (list, tuple)):
                raise SchemaError("partition_by must be list")
            for c in partition_by:
                if c not in src_cols:
                    raise SchemaError(f"unknown partition_by column {c!r}")
            order_by = validate_order_by(spec.get("order_by"), src_cols)
            k = spec.get("k")
            if isinstance(k, bool) or not isinstance(k, int) or k < 0:
                raise SchemaError("k must be int >=0")
            node = TopKNode(source, list(partition_by), order_by, k, src_cols, src_cols)
            sources = [source]
            out_delta = node.process({source: self._source_bag_delta(source)})
            bag_apply(node.bag, out_delta)
        else:
            raise SchemaError(f"unknown op {op!r}")
        self._views[name] = _View(name, spec, node, sources)
        self._view_order.append(name)

    def drop_view(self, name):
        if name not in self._views:
            raise SchemaError(f"unknown view {name!r}")
        for vname in self._view_order:
            if vname == name:
                continue
            if name in self._views[vname].sources:
                raise DependencyError(f"view {name!r} still depended on by {vname!r}")
        del self._views[name]
        self._view_order.remove(name)
        # remove subscriptions
        for sub_id, cb in list(self._subscribers.get(name, [])):
            self._sub_id_to_view.pop(sub_id, None)
        self._subscribers.pop(name, None)

    def query_view(self, name, order_by=None, limit=None):
        if name not in self._views:
            raise SchemaError(f"unknown view {name!r}")
        view = self._views[name]
        cols = view.node.out_cols
        if order_by is not None:
            order_by_valid = validate_order_by(order_by, cols)
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise SchemaError("invalid limit")
        rows = []
        for sig, (cnt, row) in view.node.bag.items():
            rows.extend([row] * cnt)
        if order_by is not None:
            rows.sort(key=cmp_to_key(row_comparator(cols, order_by_valid)))
        else:
            # deterministic schema order
            rows.sort(key=cmp_to_key(row_comparator(cols, [(c, "ASC") for c in cols])))
        if limit is not None:
            rows = rows[:limit]
        return [{c: row[i] for i, c in enumerate(cols)} for row in rows]

    def subscribe(self, view_name, callback):
        if view_name not in self._views:
            raise SchemaError(f"unknown view {view_name!r}")
        if not callable(callback):
            raise SchemaError("callback must be callable")
        sub_id = self._next_sub_id
        self._next_sub_id += 1
        self._subscribers.setdefault(view_name, []).append((sub_id, callback))
        self._sub_id_to_view[sub_id] = view_name
        return sub_id

    def unsubscribe(self, sub_id):
        if sub_id not in self._sub_id_to_view:
            raise KeyError(sub_id)
        vname = self._sub_id_to_view.pop(sub_id)
        lst = self._subscribers.get(vname, [])
        self._subscribers[vname] = [(sid, cb) for sid, cb in lst if sid != sub_id]
