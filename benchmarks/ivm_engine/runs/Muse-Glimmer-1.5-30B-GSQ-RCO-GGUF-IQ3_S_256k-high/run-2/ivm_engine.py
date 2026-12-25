from __future__ import annotations
import heapq
import bisect
from collections import deque
from copy import deepcopy
from typing import Any, Callable

class IVMError(Exception):
    pass
class SchemaError(IVMError):
    pass
class ConstraintError(IVMError):
    pass
class DependencyError(IVMError):
    pass

# ---------- canonical / comparison helpers ----------
def canon(v):
    if v is None:
        return (0, 0)
    if isinstance(v, bool):
        return (1, v)
    if isinstance(v, int):
        return (2, v)
    if isinstance(v, float):
        if v != v:  # NaN
            return (2, 'nan')
        if v.is_integer():
            return (2, int(v))
        return (2, v)
    # other hashable values
    try:
        hash(v)
        return (3, type(v).__name__, v)
    except Exception:
        return (3, type(v).__name__, repr(v))

def row_key_of(vals):
    return tuple(canon(v) for v in vals)

def is_number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)

def compare_values(a, b):
    """return -1/0/1 or None if incomparable"""
    if isinstance(a, bool) or isinstance(b, bool):
        if isinstance(a, bool) and isinstance(b, bool):
            return (a > b) - (a < b)
        return None
    if is_number(a) and is_number(b):
        return (a > b) - (a < b)
    if isinstance(a, str) and isinstance(b, str):
        return (a > b) - (a < b)
    if type(a) == type(b):
        try:
            return (a > b) - (a < b)
        except Exception:
            return None
    return None

def compare_for_sort(a, b):
    """total ordering for sort: numeric/string/bool; fallback by type name"""
    c = compare_values(a, b)
    if c is not None:
        return c
    ta, tb = type(a).__name__, type(b).__name__
    if ta != tb:
        return -1 if ta < tb else 1
    return 0

def compare_rows(a_vals, b_vals, order_by, schema, order_by_cols_set=None):
    """order_by: list of (col, dir). schema: list. Tie-break remaining cols ASC None last."""
    # map col -> index
    # order_by already validated; use schema index lookup via dict passed? Build each time is okay
    idx = {c: i for i, c in enumerate(schema)}
    for col, direction in order_by:
        i = idx[col]
        av, bv = a_vals[i], b_vals[i]
        if av is None and bv is None:
            continue
        if av is None:
            return 1 if direction.upper() == "ASC" else -1
        if bv is None:
            return -1 if direction.upper() == "ASC" else 1
        c = compare_for_sort(av, bv)
        if c != 0:
            return c if direction.upper() == "ASC" else -c
    used = set(c for c, _ in order_by)
    for col in schema:
        if col in used:
            continue
        i = idx[col]
        av, bv = a_vals[i], b_vals[i]
        if av is None and bv is None:
            continue
        if av is None:
            return 1
        if bv is None:
            return -1
        c = compare_for_sort(av, bv)
        if c != 0:
            return c
    return 0

PRED_OPS = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}

def validate_pred_op(op):
    if op not in PRED_OPS:
        raise SchemaError(f"invalid predicate operator: {op!r}")
    return op

def check_in_val(val):
    if isinstance(val, (str, bytes)):
        raise SchemaError("IN value must be iterable, not string")
    try:
        iter(val)
    except Exception:
        raise SchemaError("IN value must be iterable")

def eval_pred(value, op, val):
    if op == "IS NULL":
        return value is None
    if op == "IS NOT NULL":
        return value is not None
    if value is None:
        return False
    if val is None:
        return False
    if op == "=":
        return canon(value) == canon(val)
    if op == "!=":
        return canon(value) != canon(val)
    if op == "IN":
        for item in val:
            if canon(item) == canon(value):
                return True
        return False
    # ordering
    c = compare_values(value, val)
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
    raise SchemaError(f"invalid predicate operator: {op!r}")

def eval_expr(expr, row_dict):
    # row_dict: col name -> value
    if isinstance(expr, str):
        return row_dict[expr]
    if isinstance(expr, (tuple, list)):
        if len(expr) == 0:
            raise SchemaError("invalid expression")
        tag = expr[0]
        if tag == "col":
            if len(expr) != 2:
                raise SchemaError("invalid col expression")
            return row_dict[expr[1]]
        if tag == "lit":
            if len(expr) != 2:
                raise SchemaError("invalid lit expression")
            return expr[1]
        if tag in ("add", "sub", "mul", "div"):
            if len(expr) != 3:
                raise SchemaError("invalid arithmetic expression")
            a = eval_expr(expr[1], row_dict)
            b = eval_expr(expr[2], row_dict)
            if a is None or b is None:
                return None
            try:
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
            except Exception:
                return None
        if tag == "coalesce":
            if len(expr) < 2:
                raise SchemaError("coalesce requires >=1 arg")
            for sub in expr[1:]:
                v = eval_expr(sub, row_dict)
                if v is not None:
                    return v
            return None
        raise SchemaError(f"invalid expression tag: {tag!r}")
    raise SchemaError(f"invalid expression: {expr!r}")

def validate_expr(expr, available_cols_set):
    if isinstance(expr, str):
        if expr not in available_cols_set:
            raise SchemaError(f"unknown column in expression: {expr!r}")
        return
    if isinstance(expr, (tuple, list)):
        if len(expr) == 0:
            raise SchemaError("invalid expression")
        tag = expr[0]
        if tag == "col":
            if len(expr) != 2 or expr[1] not in available_cols_set:
                raise SchemaError("invalid col expression")
            return
        if tag == "lit":
            if len(expr) != 2:
                raise SchemaError("invalid lit expression")
            return
        if tag in ("add", "sub", "mul", "div"):
            if len(expr) != 3:
                raise SchemaError("invalid arithmetic expression")
            validate_expr(expr[1], available_cols_set)
            validate_expr(expr[2], available_cols_set)
            return
        if tag == "coalesce":
            if len(expr) < 2:
                raise SchemaError("coalesce requires >=1 arg")
            for sub in expr[1:]:
                validate_expr(sub, available_cols_set)
            return
        raise SchemaError(f"invalid expression tag: {tag!r}")
    raise SchemaError(f"invalid expression: {expr!r}")

def validate_order_by(ob, schema):
    if not isinstance(ob, (list, tuple)) or len(ob) == 0:
        raise SchemaError("order_by must be non-empty list")
    out = []
    for item in ob:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            raise SchemaError("invalid order_by entry")
        col, direction = item
        if col not in schema:
            raise SchemaError(f"unknown column in order_by: {col!r}")
        if not isinstance(direction, str) or direction.upper() not in ("ASC", "DESC"):
            raise SchemaError(f"invalid direction: {direction!r}")
        out.append((col, direction.upper()))
    return out

class RevValue:
    __slots__ = ("v",)
    def __init__(self, v):
        self.v = v
    def __lt__(self, other):
        # reverse order for max-heap via min-heap
        return other.v < self.v
    def __eq__(self, other):
        return isinstance(other, RevValue) and self.v == other.v

# ---------- Table ----------
class TableNode:
    def __init__(self, name, columns, primary_key):
        self.name = name
        self.columns = list(columns)
        self.primary_key = primary_key
        self.pk_index = self.columns.index(primary_key)
        self.rows_by_pk = {}  # pk_canon -> (row_key, tuple)
        self.bag = {}  # row_key -> count (1)
        self.rep = {}  # row_key -> tuple

# ---------- View ----------
class HeapEntry:
    __slots__ = ("vals", "row_key", "seq")
    def __init__(self, vals, row_key, seq):
        self.vals = vals
        self.row_key = row_key
        self.seq = seq
    def __lt__(self, other):
        # need schema/order context stored globally? We'll set attributes via class vars per instance? Instead store schema/order in entry? Simpler: TopK uses comparator stored in partition heap via custom class factory.
        raise NotImplementedError

class ViewNode:
    def __init__(self, engine, name, spec, schema, sources):
        self.engine = engine
        self.name = name
        self.spec = spec
        self.op = spec.get("op")
        self.schema = list(schema)
        self.sources = list(sources)  # names
        self.bag = {}
        self.rep = {}
        # state initialized later
        self.state = {}

    # ----- initialization -----
    @property
    def columns(self):
        return self.schema
    def init_state(self):
        op = self.op
        if op == "distinct":
            self.state["src_counts"] = {}
            for src in self.sources:
                node = self.engine.get_source(src)
                for rk, cnt in node.bag.items():
                    self.state["src_counts"][rk] = cnt
            # build bag
            for rk, cnt in self.state["src_counts"].items():
                if cnt > 0:
                    self.bag[rk] = 1
                    self.rep[rk] = self.engine.get_source(self.sources[0]).rep.get(rk)
            # rep may be missing if source rep? use source rep
        elif op == "aggregate":
            self._agg_init()
        elif op == "join":
            self._join_init()
        elif op == "window":
            self._window_init()
        elif op == "top_k":
            self._topk_init()
        elif op == "recursive_union":
            self._rec_init()
        else:
            # filter/project/union_all: build by full scan using process-like logic
            # Use delta from source bags as initial delta
            incoming = {}
            for src in self.sources:
                node = self.engine.get_source(src)
                delta = {}
                reps = {}
                for rk, cnt in node.bag.items():
                    delta[rk] = cnt
                    reps[rk] = node.rep[rk]
                incoming[src] = (delta, reps)
            delta, reps = self.process(incoming)
            # apply delta to bag (should be all positive)
            self._apply_delta(delta, reps)
        # for others, process not yet; their init builds bag directly
        # For distinct/agg/join/window/topk/rec, _*_init built bag

    def _apply_delta(self, delta, reps):
        for rk, w in delta.items():
            if w == 0:
                continue
            if w > 0:
                if rk not in self.bag:
                    self.bag[rk] = w
                    if rk in reps:
                        self.rep[rk] = reps[rk]
                else:
                    self.bag[rk] += w
            else:
                if rk in self.bag:
                    self.bag[rk] += w
                    if self.bag[rk] <= 0:
                        del self.bag[rk]
                        self.rep.pop(rk, None)

    # ----- helpers -----
    def _source_bag(self, name):
        return self.engine.get_source(name)

    # ----- aggregate -----
    def _agg_init(self):
        self.state["groups"] = {}  # group_key -> state dict
        spec = self.spec
        if spec.get("group_by") == []:
            # global group
            self.state["groups"][()] = self._new_group(())
        # scan source
        src = self.sources[0]
        node = self.engine.get_source(src)
        # Build by feeding delta through _agg_apply with no old output handling? Simpler: use process with delta = full bag
        # But _agg_init called before bag built; use internal method that updates groups and computes bag
        # We'll create delta and call _agg_process_delta directly
        delta = {}
        reps = {}
        for rk, cnt in node.bag.items():
            delta[rk] = cnt
            reps[rk] = node.rep[rk]
        # process and apply
        d, r = self._agg_process(delta, reps)
        self._apply_delta(d, r)
        if spec.get("group_by", []) == [] and not self.bag:
            g = self.state["groups"].get(())
            if g is not None:
                ov = self._agg_output((), g)
                fv = self._agg_filtered(ov)
                if fv is not None:
                    rk = row_key_of(fv)
                    self.bag[rk] = 1; self.rep[rk] = fv

    def _new_group(self, group_key):
        # group_key canon tuple
        spec = self.spec
        aggs = spec["aggs"]
        agg_states = []
        for out_col, (func, col) in aggs.items():
            f = func.upper()
            if f == "COUNT" and col == "*":
                agg_states.append(None)
            elif f == "COUNT":
                agg_states.append({"cnt": 0})
            elif f in ("SUM", "AVG"):
                agg_states.append({"sum": 0, "cnt": 0})
            elif f in ("MIN", "MAX"):
                agg_states.append({"heap": [], "counts": {}})  # counts canon -> [count, value]
            else:
                raise SchemaError("invalid agg func")
        return {"count_star": 0, "agg_states": agg_states, "rep": None}

    def _agg_output(self, group_key, gstate):
        spec = self.spec
        group_by = spec.get("group_by", [])
        if group_by == [] and gstate["count_star"] == 0 and False:
            pass
        # if non-global and count_star==0 -> no output handled by caller
        agg_vals = []
        for idx, (out_col, (func, col)) in enumerate(spec["aggs"].items()):
            f = func.upper()
            st = gstate["agg_states"][idx]
            if f == "COUNT" and col == "*":
                agg_vals.append(gstate["count_star"])
            elif f == "COUNT":
                agg_vals.append(st["cnt"])
            elif f == "SUM":
                agg_vals.append(st["sum"] if st["cnt"] > 0 else None)
            elif f == "AVG":
                agg_vals.append((st["sum"] / st["cnt"]) if st["cnt"] > 0 else None)
            elif f == "MIN":
                # clean heap top
                while st["heap"]:
                    top = st["heap"][0]
                    if st["counts"].get(canon(top), (0, None))[0] > 0:
                        break
                    heapq.heappop(st["heap"])
                agg_vals.append(st["heap"][0] if st["heap"] else None)
            elif f == "MAX":
                while st["heap"]:
                    top = st["heap"][0].v
                    if st["counts"].get(canon(top), (0, None))[0] > 0:
                        break
                    heapq.heappop(st["heap"])
                agg_vals.append(st["heap"][0].v if st["heap"] else None)
        # group rep: stored in gstate["rep"] (tuple of group values) or empty
        if group_by:
            base_vals = gstate["rep"] if gstate["rep"] is not None else tuple(None for _ in group_by)
        else:
            base_vals = ()
        return base_vals + tuple(agg_vals)

    def _agg_filtered(self, out_vals):
        having = self.spec.get("having")
        if not having:
            return out_vals
        idx = {c: i for i, c in enumerate(self.schema)}
        for (col, pred_op, val) in having:
            if not eval_pred(out_vals[idx[col]], pred_op, val):
                return None
        return out_vals

    def _agg_process(self, delta, reps):
        spec = self.spec
        src_schema = self.engine.get_source(self.sources[0]).columns
        group_by = spec.get("group_by", [])
        group_idx = [src_schema.index(c) for c in group_by]
        # group affected rows
        by_group = {}
        for rk, w in delta.items():
            vals = reps[rk]
            gk = tuple(canon(vals[i]) for i in group_idx)
            by_group.setdefault(gk, []).append((rk, w, vals))
        out_delta = {}
        out_reps = {}
        groups = self.state["groups"]
        for gk, items in by_group.items():
            existed = gk in groups
            old_gstate = groups.get(gk)
            old_out = None
            if old_gstate is not None:
                if group_by == [] or old_gstate["count_star"] > 0:
                    ov = self._agg_output(gk, old_gstate)
                    old_out = self._agg_filtered(ov)
            # apply
            if not existed:
                gstate = self._new_group(gk)
                # rep from first item
                gstate["rep"] = tuple(items[0][2][i] for i in group_idx) if group_by else ()
                groups[gk] = gstate
            else:
                gstate = old_gstate
            # update
            for rk, w, vals in items:
                gstate["count_star"] += w
                for ai, (out_col, (func, col)) in enumerate(spec["aggs"].items()):
                    f = func.upper()
                    if f == "COUNT" and col == "*":
                        continue
                    st = gstate["agg_states"][ai]
                    if col == "*":
                        continue
                    ci = src_schema.index(col)
                    v = vals[ci]
                    if f == "COUNT":
                        if v is not None:
                            st["cnt"] += w
                    elif f in ("SUM", "AVG"):
                        if v is not None:
                            st["sum"] += v * w
                            st["cnt"] += w
                    elif f in ("MIN", "MAX"):
                        if v is not None:
                            ck = canon(v)
                            if ck in st["counts"]:
                                st["counts"][ck][0] += w
                                # keep value
                            else:
                                st["counts"][ck] = [w, v]
                            if w > 0:
                                if f == "MIN":
                                    heapq.heappush(st["heap"], v)
                                else:
                                    heapq.heappush(st["heap"], RevValue(v))
            new_out = None
            if group_by == [] or gstate["count_star"] > 0:
                nv = self._agg_output(gk, gstate)
                new_out = self._agg_filtered(nv)
            else:
                # remove group
                del groups[gk]
            # diff
            if old_out is not None:
                ok = row_key_of(old_out)
                out_delta[ok] = out_delta.get(ok, 0) - 1
                out_reps[ok] = old_out
            if new_out is not None:
                nk = row_key_of(new_out)
                out_delta[nk] = out_delta.get(nk, 0) + 1
                out_reps[nk] = new_out
        # prune zero
        out_delta = {k: v for k, v in out_delta.items() if v != 0}
        return out_delta, out_reps

    # ----- join -----
    def _join_key(self, vals, schema, cols):
        idx = {c: i for i, c in enumerate(schema)}
        return tuple(canon(vals[idx[c]]) for c in cols)

    def _join_init(self):
        spec = self.spec
        left_name = spec["left"]; right_name = spec["right"]
        lnode = self.engine.get_source(left_name); rnode = self.engine.get_source(right_name)
        on = spec["on"]
        lcols = [p[0] for p in on]; rcols = [p[1] for p in on]
        self.state["l_index"] = {}
        self.state["r_index"] = {}
        for rk, cnt in lnode.bag.items():
            vals = lnode.rep[rk]
            k = self._join_key(vals, lnode.columns, lcols)
            self.state["l_index"].setdefault(k, {})[rk] = [cnt, vals]
        for rk, cnt in rnode.bag.items():
            vals = rnode.rep[rk]
            k = self._join_key(vals, rnode.columns, rcols)
            self.state["r_index"].setdefault(k, {})[rk] = [cnt, vals]
        # build bag by scanning keys
        # Use contribution logic for all keys
        delta = {}
        reps = {}
        all_keys = set(self.state["l_index"].keys()) | set(self.state["r_index"].keys())
        for k in all_keys:
            ldict = self.state["l_index"].get(k, {})
            rdict = self.state["r_index"].get(k, {})
            for rk, w, rep in self._join_contrib(k, ldict, rdict):
                delta[rk] = delta.get(rk, 0) + w
                reps[rk] = rep
        delta = {k: v for k, v in delta.items() if v != 0}
        self._apply_delta(delta, reps)

    def _join_contrib(self, key, ldict, rdict):
        """return list of (row_key, weight, rep) contributions for this join key group"""
        spec = self.spec
        how = spec.get("how", "inner")
        lp = spec.get("left_prefix", "")
        rp = spec.get("right_prefix", "")
        has_none = any(c[0] == 0 for c in key)  # canon None is (0,0)
        out = []
        if how == "inner":
            if has_none:
                return out
            for lrk, (lcnt, lvals) in ldict.items():
                for rrk, (rcnt, rvals) in rdict.items():
                    vals = lvals + rvals
                    out.append((row_key_of(vals), lcnt * rcnt, vals))
            return out
        if how == "left":
            if has_none:
                for lrk, (lcnt, lvals) in ldict.items():
                    lnode_cols = len(lvals)
                    vals = lvals + tuple(None for _ in range(len(next(iter(rdict.values()))[1]) if rdict else 0))
                    # need right length: get from engine
                    rlen = len(self.engine.get_source(spec["right"]).columns)
                    vals = lvals + tuple(None for _ in range(rlen))
                    out.append((row_key_of(vals), lcnt, vals))
                return out
            if not rdict:
                rlen = len(self.engine.get_source(spec["right"]).columns)
                for lrk, (lcnt, lvals) in ldict.items():
                    vals = lvals + tuple(None for _ in range(rlen))
                    out.append((row_key_of(vals), lcnt, vals))
                return out
            for lrk, (lcnt, lvals) in ldict.items():
                for rrk, (rcnt, rvals) in rdict.items():
                    vals = lvals + rvals
                    out.append((row_key_of(vals), lcnt * rcnt, vals))
            return out
        if how == "semi":
            if has_none or not rdict:
                return out
            for lrk, (lcnt, lvals) in ldict.items():
                out.append((row_key_of(lvals), lcnt, lvals))
            return out
        if how == "anti":
            if has_none or not rdict:
                for lrk, (lcnt, lvals) in ldict.items():
                    out.append((row_key_of(lvals), lcnt, lvals))
                return out
            return out
        raise SchemaError("invalid join how")

    def _join_process_one_side(self, side, delta, reps):
        """side='left' or 'right'. Returns (delta_out, reps_out) and updates index for that side."""
        spec = self.spec
        if side == "left":
            src_name = spec["left"]; own_index = self.state["l_index"]; other_index = self.state["r_index"]
            cols = [p[0] for p in spec["on"]]; schema = self.engine.get_source(src_name).columns
        else:
            src_name = spec["right"]; own_index = self.state["r_index"]; other_index = self.state["l_index"]
            cols = [p[1] for p in spec["on"]]; schema = self.engine.get_source(src_name).columns
        # group delta by join key
        by_key = {}
        for rk, w in delta.items():
            vals = reps[rk]
            k = self._join_key(vals, schema, cols)
            by_key.setdefault(k, []).append((rk, w, vals))
        out_delta = {}
        out_reps = {}
        for k, items in by_key.items():
            old_own = dict(own_index.get(k, {}))  # copy shallow, values [cnt, vals]
            # deep copy values lists
            old_own = {rk: [c, v] for rk, (c, v) in old_own.items()}
            new_own = {rk: [c, v] for rk, (c, v) in old_own.items()}
            for rk, w, vals in items:
                if rk in new_own:
                    new_own[rk][0] += w
                    if new_own[rk][0] <= 0:
                        del new_own[rk]
                else:
                    if w > 0:
                        new_own[rk] = [w, vals]
                    # w<0 and not present shouldn't happen
            other = other_index.get(k, {})
            # contribution old vs new: need dict form {rk:[cnt,vals]}
            old_contrib = self._join_contrib(k, old_own if side == "left" else other, other if side == "left" else old_own) \
                if side == "left" else self._join_contrib(k, other, old_own)
            # Simpler: _join_contrib expects (ldict, rdict)
            if side == "left":
                old_contrib = self._join_contrib(k, old_own, other)
                new_contrib = self._join_contrib(k, new_own, other)
            else:
                old_contrib = self._join_contrib(k, other, old_own)
                new_contrib = self._join_contrib(k, other, new_own)
            for rk, w, rep in old_contrib:
                out_delta[rk] = out_delta.get(rk, 0) - w
                if rk not in out_reps:
                    out_reps[rk] = rep
            for rk, w, rep in new_contrib:
                out_delta[rk] = out_delta.get(rk, 0) + w
                out_reps[rk] = rep
            # update index
            if new_own:
                own_index[k] = new_own
            else:
                own_index.pop(k, None)
        out_delta = {k: v for k, v in out_delta.items() if v != 0}
        return out_delta, out_reps

    # ----- window -----
    def _window_init(self):
        spec = self.spec
        self.state["partitions"] = {}  # part_key -> list of (row_key, vals)
        src = self.sources[0]
        node = self.engine.get_source(src)
        # insert all rows (expand multiplicities)
        for rk, cnt in node.bag.items():
            vals = node.rep[rk]
            pk = self._window_part_key(vals)
            lst = self.state["partitions"].setdefault(pk, [])
            for _ in range(cnt):
                lst.append((rk, vals))
        for pk in list(self.state["partitions"].keys()):
            self.state["partitions"][pk].sort(key=lambda e: 0)  # placeholder, sort below
            # sort using comparator via insertion? Use sorted with cmp
            from functools import cmp_to_key
            lst = self.state["partitions"][pk]
            lst.sort(key=cmp_to_key(lambda a, b: compare_rows(a[1], b[1], self._window_order_by(), self.engine.get_source(src).columns)))
        # build bag
        delta = {}
        reps = {}
        for pk, lst in self.state["partitions"].items():
            for out_vals in self._window_compute_partition(lst):
                rk = row_key_of(out_vals)
                delta[rk] = delta.get(rk, 0) + 1
                reps[rk] = out_vals
        self._apply_delta(delta, reps)

    def _window_order_by(self):
        return [(c, d.upper()) for c, d in self.spec["order_by"]]

    def _window_part_key(self, vals):
        schema = self.engine.get_source(self.sources[0]).columns
        idx = {c: i for i, c in enumerate(schema)}
        return tuple(canon(vals[idx[c]]) for c in self.spec.get("partition_by", []))

    def _window_compute_partition(self, lst):
        """lst sorted list of (row_key, vals). Return list of output vals tuples."""
        spec = self.spec
        schema = self.engine.get_source(self.sources[0]).columns
        idx = {c: i for i, c in enumerate(schema)}
        order_by = self._window_order_by()
        order_idx = [idx[c] for c, _ in order_by]
        out = []
        running = {}
        # precompute peer groups for rank
        rank = 0
        dense = 0
        prev_key = None
        cum = {}
        for i, (rk, vals) in enumerate(lst):
            key = tuple(canon(vals[j]) for j in order_idx)
            if i == 0 or key != prev_key:
                rank = i + 1
                dense += 1
                prev_key = key
            win_vals = []
            for out_col, (func, col) in spec["windows"].items():
                f = func.upper()
                if f == "ROW_NUMBER":
                    win_vals.append(i + 1)
                elif f == "RANK":
                    win_vals.append(rank)
                elif f == "DENSE_RANK":
                    win_vals.append(dense)
                elif f == "RUNNING_SUM":
                    v = vals[idx[col]]
                    if col not in cum:
                        cum[col] = (None, False)  # sum, has
                    s, has = cum[col]
                    if v is not None:
                        s = v if not has else s + v
                        has = True
                    cum[col] = (s, has)
                    win_vals.append(s if has else None)
                elif f == "LAG":
                    win_vals.append(lst[i-1][1][idx[col]] if i > 0 else None)
                elif f == "LEAD":
                    win_vals.append(lst[i+1][1][idx[col]] if i + 1 < len(lst) else None)
                else:
                    raise SchemaError("invalid window func")
            out.append(vals + tuple(win_vals))
        return out

    def _window_insert_pos(self, lst, vals):
        schema = self.engine.get_source(self.sources[0]).columns
        order_by = self._window_order_by()
        lo, hi = 0, len(lst)
        while lo < hi:
            mid = (lo + hi) // 2
            c = compare_rows(vals, lst[mid][1], order_by, schema)
            if c <= 0:
                hi = mid
            else:
                lo = mid + 1
        return lo

    # ----- top_k -----
    def _topk_init(self):
        spec = self.spec
        self.state["partitions"] = {}  # pk -> dict with heap, seq_map, rowkey->set(seq)
        self.state["seq_counter"] = 0
        src = self.sources[0]
        node = self.engine.get_source(src)
        for rk, cnt in node.bag.items():
            vals = node.rep[rk]
            pk = self._topk_part_key(vals)
            part = self._topk_get_part(pk)
            for _ in range(cnt):
                self._topk_insert(part, rk, vals)
        # build bag from topk
        delta = {}
        reps = {}
        for pk, part in self.state["partitions"].items():
            for rk, vals in self._topk_get_topk(part):
                out_rk = rk
                delta[out_rk] = delta.get(out_rk, 0) + 1
                reps[out_rk] = vals
        self._apply_delta(delta, reps)

    def _topk_part_key(self, vals):
        schema = self.engine.get_source(self.sources[0]).columns
        idx = {c: i for i, c in enumerate(schema)}
        return tuple(canon(vals[idx[c]]) for c in self.spec.get("partition_by", []))

    def _topk_get_part(self, pk):
        if pk not in self.state["partitions"]:
            self.state["partitions"][pk] = {"heap": [], "active": {}, "by_row": {}}
        return self.state["partitions"][pk]

    def _topk_insert(self, part, rk, vals):
        seq = self.state["seq_counter"]; self.state["seq_counter"] += 1
        entry = TopKEntry(vals, rk, seq, self._topk_order(), self.engine.get_source(self.sources[0]).columns)
        part["active"][seq] = entry
        part["by_row"].setdefault(rk, set()).add(seq)
        heapq.heappush(part["heap"], entry)

    def _topk_order(self):
        return [(c, d.upper()) for c, d in self.spec["order_by"]]

    def _topk_get_topk(self, part):
        k = self.spec["k"]
        if k == 0:
            return []
        popped = []
        result = []
        heap = part["heap"]
        # clean inactive tops lazily while popping
        while len(result) < k and heap:
            e = heapq.heappop(heap)
            if e.seq not in part["active"]:
                continue
            popped.append(e)
            result.append((e.row_key, e.vals))
        for e in popped:
            heapq.heappush(heap, e)
        return result

    # ----- recursive_union -----
    def _rec_init(self):
        spec = self.spec
        self.state["base_counts"] = {}
        self.state["step_counts"] = {}
        self.state["base_set"] = {}  # rk -> vals
        self.state["step_set"] = {}  # rk -> vals
        self.state["R"] = {}  # rk -> vals
        self.state["supports"] = {}  # derived rk -> set((pred_rk, step_rk))
        self.state["reverse_pred"] = {}  # pred rk -> set(derived rk)
        self.state["reverse_step"] = {}  # step rk -> set(derived rk)
        self.state["step_index"] = {}  # step_key -> set(step rk)
        self.state["rec_index"] = {}  # rec_key -> set(R rk)
        base_node = self.engine.get_source(spec["base"])
        step_node = self.engine.get_source(spec["step_right"])
        for rk, cnt in base_node.bag.items():
            self.state["base_counts"][rk] = cnt
            self.state["base_set"][rk] = base_node.rep[rk]
        for rk, cnt in step_node.bag.items():
            self.state["step_counts"][rk] = cnt
            self.state["step_set"][rk] = step_node.rep[rk]
            sk = self._rec_step_key(step_node.rep[rk])
            self.state["step_index"].setdefault(sk, set()).add(rk)
        # closure from base: seed base facts into R first
        for rk, vals in self.state["base_set"].items():
            self._rec_add_R(rk, vals)
        self._rec_closure(list(self.state["base_set"].keys()))
        # build bag
        delta = {}
        reps = {}
        for rk, vals in self.state["R"].items():
            delta[rk] = 1
            reps[rk] = vals
        self._apply_delta(delta, reps)

    def _rec_step_key(self, vals):
        schema = self.engine.get_source(self.spec["step_right"]).columns
        idx = {c: i for i, c in enumerate(schema)}
        return tuple(canon(vals[idx[c]]) for _, c in self.spec["on"])

    def _rec_rec_key(self, vals):
        schema = self.engine.get_source(self.spec["base"]).columns
        idx = {c: i for i, c in enumerate(schema)}
        return tuple(canon(vals[idx[c]]) for c, _ in self.spec["on"])

    def _rec_add_R(self, rk, vals):
        if rk in self.state["R"]:
            return False
        self.state["R"][rk] = vals
        self.state["supports"][rk] = set()
        key = self._rec_rec_key(vals)
        self.state["rec_index"].setdefault(key, set()).add(rk)
        return True

    def _rec_remove_R(self, rk):
        if rk not in self.state["R"]:
            return
        del self.state["R"][rk]
        # clean rec_index
        vals = None  # need key from supports? recompute via stored? We have removed vals lost. Caller should handle? Store key before.
        # This method is called with rk only; we need vals before removal. Handle in _rec_remove_with_vals
        pass

    def _rec_remove_with_vals(self, rk, vals):
        if rk not in self.state["R"]:
            return
        del self.state["R"][rk]
        key = self._rec_rec_key(vals)
        s = self.state["rec_index"].get(key)
        if s:
            s.discard(rk)
            if not s:
                del self.state["rec_index"][key]
        # clean reverse entries pointing to this derived
        sup = self.state["supports"].pop(rk, set())
        for pred, step in sup:
            rp = self.state["reverse_pred"].get(pred)
            if rp:
                rp.discard(rk)
                if not rp:
                    self.state["reverse_pred"].pop(pred, None)
            rs = self.state["reverse_step"].get(step)
            if rs:
                rs.discard(rk)
                if not rs:
                    self.state["reverse_step"].pop(step, None)

    def _rec_derive(self, pred_rk, pred_vals, step_rk, step_vals):
        spec = self.spec
        rp = spec.get("rec_prefix", "rec_")
        sp = spec.get("step_prefix", "step_")
        base_cols = self.engine.get_source(spec["base"]).columns
        step_cols = self.engine.get_source(spec["step_right"]).columns
        combined = {}
        for c, v in zip(base_cols, pred_vals):
            combined[rp + c] = v
        for c, v in zip(step_cols, step_vals):
            combined[sp + c] = v
        out_vals = []
        for out_col in spec["project"].keys():
            out_vals.append(eval_expr(spec["project"][out_col], combined))
        out_vals = tuple(out_vals)
        out_rk = row_key_of(out_vals)
        # record support
        if out_rk not in self.state["supports"]:
            self.state["supports"][out_rk] = set()
        # add support even if already present
        if (pred_rk, step_rk) not in self.state["supports"][out_rk]:
            self.state["supports"][out_rk].add((pred_rk, step_rk))
            self.state["reverse_pred"].setdefault(pred_rk, set()).add(out_rk)
            self.state["reverse_step"].setdefault(step_rk, set()).add(out_rk)
        is_new = self._rec_add_R(out_rk, out_vals)
        return is_new, out_rk, out_vals

    def _rec_expand_fact(self, pred_rk):
        if pred_rk not in self.state["R"]:
            return []
        pred_vals = self.state["R"][pred_rk]
        rec_key = self._rec_rec_key(pred_vals)
        if any(c[0] == 0 for c in rec_key):
            return []
        step_rks = self.state["step_index"].get(rec_key, set())
        new_facts = []
        for step_rk in list(step_rks):
            step_vals = self.state["step_set"].get(step_rk)
            if step_vals is None:
                continue
            is_new, out_rk, out_vals = self._rec_derive(pred_rk, pred_vals, step_rk, step_vals)
            if is_new:
                new_facts.append(out_rk)
        return new_facts

    def _rec_closure(self, seeds):
        expanded = set()
        queue = deque(seeds)
        while queue:
            rk = queue.popleft()
            if rk in expanded or rk not in self.state["R"]:
                continue
            expanded.add(rk)
            for new_rk in self._rec_expand_fact(rk):
                if new_rk not in expanded:
                    queue.append(new_rk)
            # also if new facts were generated but pred already expanded? handled

    # ----- dispatch -----
    def process(self, incoming):
        op = self.op
        if op == "filter":
            delta, reps = incoming[self.sources[0]]
            out_delta = {}; out_reps = {}
            src_schema = self.engine.get_source(self.sources[0]).columns
            idx = {c: i for i, c in enumerate(src_schema)}
            for rk, w in delta.items():
                vals = reps[rk]
                ok = True
                for (col, pred_op, val) in self.spec["where"]:
                    if not eval_pred(vals[idx[col]], pred_op, val):
                        ok = False; break
                if ok:
                    out_delta[rk] = out_delta.get(rk, 0) + w
                    out_reps[rk] = vals
            return {k: v for k, v in out_delta.items() if v != 0}, out_reps
        if op == "project":
            delta, reps = incoming[self.sources[0]]
            src_schema = self.engine.get_source(self.sources[0]).columns
            out_delta = {}; out_reps = {}
            for rk, w in delta.items():
                vals = reps[rk]
                row_dict = dict(zip(src_schema, vals))
                out_vals = tuple(eval_expr(expr, row_dict) for expr in self.spec["columns"].values())
                ork = row_key_of(out_vals)
                out_delta[ork] = out_delta.get(ork, 0) + w
                if ork not in out_reps:
                    out_reps[ork] = out_vals
            return {k: v for k, v in out_delta.items() if v != 0}, out_reps
        if op == "distinct":
            delta, reps = incoming[self.sources[0]]
            out_delta = {}; out_reps = {}
            counts = self.state["src_counts"]
            for rk, w in delta.items():
                old = counts.get(rk, 0)
                new = old + w
                if old == 0 and new > 0:
                    out_delta[rk] = out_delta.get(rk, 0) + 1
                    out_reps[rk] = reps[rk]
                elif old > 0 and new <= 0:
                    out_delta[rk] = out_delta.get(rk, 0) - 1
                    out_reps[rk] = reps[rk]
                if new <= 0:
                    counts.pop(rk, None)
                else:
                    counts[rk] = new
            return {k: v for k, v in out_delta.items() if v != 0}, out_reps
        if op == "aggregate":
            delta, reps = incoming[self.sources[0]]
            return self._agg_process(delta, reps)
        if op == "join":
            spec = self.spec
            out_delta = {}; out_reps = {}
            # process left then right (if same source, process twice using same delta)
            if spec["left"] == spec["right"]:
                d, r = incoming[spec["left"]]
                dd, rr = self._join_process_one_side("left", d, r)
                for k, v in dd.items(): out_delta[k] = out_delta.get(k, 0) + v
                for k, v in rr.items(): out_reps.setdefault(k, v)
                dd2, rr2 = self._join_process_one_side("right", d, r)
                for k, v in dd2.items(): out_delta[k] = out_delta.get(k, 0) + v
                for k, v in rr2.items(): out_reps.setdefault(k, v)
            else:
                if spec["left"] in incoming:
                    d, r = incoming[spec["left"]]
                    dd, rr = self._join_process_one_side("left", d, r)
                    for k, v in dd.items(): out_delta[k] = out_delta.get(k, 0) + v
                    for k, v in rr.items(): out_reps.setdefault(k, v)
                if spec["right"] in incoming:
                    d, r = incoming[spec["right"]]
                    dd, rr = self._join_process_one_side("right", d, r)
                    for k, v in dd.items(): out_delta[k] = out_delta.get(k, 0) + v
                    for k, v in rr.items(): out_reps.setdefault(k, v)
            return {k: v for k, v in out_delta.items() if v != 0}, out_reps
        if op == "union_all":
            out_delta = {}; out_reps = {}
            for src in self.sources:
                if src not in incoming:
                    continue
                d, r = incoming[src]
                for k, v in d.items():
                    out_delta[k] = out_delta.get(k, 0) + v
                    if k not in out_reps:
                        out_reps[k] = r[k]
            return {k: v for k, v in out_delta.items() if v != 0}, out_reps
        if op == "window":
            delta, reps = incoming[self.sources[0]]
            # group by partition
            by_part = {}
            for rk, w in delta.items():
                pk = self._window_part_key(reps[rk])
                by_part.setdefault(pk, []).append((rk, w, reps[rk]))
            out_delta = {}; out_reps = {}
            for pk, items in by_part.items():
                lst = self.state["partitions"].get(pk, [])
                old_outs = self._window_compute_partition(lst) if lst else []
                # apply mutations
                # deletions first? Apply in any order but need handle net: process each item
                for rk, w, vals in items:
                    if w > 0:
                        for _ in range(w):
                            pos = self._window_insert_pos(lst, vals)
                            lst.insert(pos, (rk, vals))
                    else:
                        for _ in range(-w):
                            # find one occurrence of rk (first)
                            found = None
                            for i, (erk, evals) in enumerate(lst):
                                if erk == rk:
                                    found = i; break
                            if found is not None:
                                lst.pop(found)
                if lst:
                    self.state["partitions"][pk] = lst
                else:
                    self.state["partitions"].pop(pk, None)
                new_outs = self._window_compute_partition(lst) if lst else []
                # diff counts
                from collections import Counter
                old_c = Counter(row_key_of(v) for v in old_outs)
                new_c = Counter(row_key_of(v) for v in new_outs)
                for rk2, cnt in new_c.items():
                    diff = cnt - old_c.get(rk2, 0)
                    if diff != 0:
                        out_delta[rk2] = out_delta.get(rk2, 0) + diff
                        # find rep
                        for v in new_outs:
                            if row_key_of(v) == rk2:
                                out_reps[rk2] = v; break
                for rk2, cnt in old_c.items():
                    diff = -cnt + new_c.get(rk2, 0)
                    # already handled above for keys in new; handle only old-only
                    if rk2 not in new_c:
                        out_delta[rk2] = out_delta.get(rk2, 0) + diff
                        for v in old_outs:
                            if row_key_of(v) == rk2:
                                out_reps[rk2] = v; break
            return {k: v for k, v in out_delta.items() if v != 0}, out_reps
        if op == "top_k":
            delta, reps = incoming[self.sources[0]]
            by_part = {}
            for rk, w in delta.items():
                pk = self._topk_part_key(reps[rk])
                by_part.setdefault(pk, []).append((rk, w, reps[rk]))
            out_delta = {}; out_reps = {}
            for pk, items in by_part.items():
                part = self._topk_get_part(pk)
                old_top = self._topk_get_topk(part)  # list (rk, vals)
                for rk, w, vals in items:
                    if w > 0:
                        for _ in range(w):
                            self._topk_insert(part, rk, vals)
                    else:
                        for _ in range(-w):
                            seqs = part["by_row"].get(rk, set())
                            if seqs:
                                seq = next(iter(seqs))
                                seqs.discard(seq)
                                part["active"].pop(seq, None)
                                if not seqs:
                                    part["by_row"].pop(rk, None)
                new_top = self._topk_get_topk(part)
                from collections import Counter
                old_c = Counter(rk for rk, _ in old_top)
                new_c = Counter(rk for rk, _ in new_top)
                for rk2, cnt in new_c.items():
                    diff = cnt - old_c.get(rk2, 0)
                    if diff != 0:
                        out_delta[rk2] = out_delta.get(rk2, 0) + diff
                        for r2, v2 in new_top:
                            if r2 == rk2:
                                out_reps[rk2] = v2; break
                for rk2, cnt in old_c.items():
                    if rk2 not in new_c:
                        out_delta[rk2] = out_delta.get(rk2, 0) - cnt
                        for r2, v2 in old_top:
                            if r2 == rk2:
                                out_reps[rk2] = v2; break
            return {k: v for k, v in out_delta.items() if v != 0}, out_reps
        if op == "recursive_union":
            return self._rec_process(incoming)
        raise SchemaError(f"unknown op {op}")

    def _rec_process(self, incoming):
        spec = self.spec
        R_before = dict(self.state["R"])  # rk -> vals copy (shallow)
        added_base = set(); removed_base = set()
        added_step = set(); removed_step = set()
        # helper to update distinct set
        def update_distinct(counts, distinct_set, delta, reps, added, removed, is_step=False):
            for rk, w in delta.items():
                old = counts.get(rk, 0)
                new = old + w
                if new <= 0:
                    counts.pop(rk, None)
                else:
                    counts[rk] = new
                if old == 0 and new > 0:
                    distinct_set[rk] = reps[rk]
                    added.add(rk)
                    if is_step:
                        sk = self._rec_step_key(reps[rk])
                        self.state["step_index"].setdefault(sk, set()).add(rk)
                elif old > 0 and new <= 0:
                    distinct_set.pop(rk, None)
                    removed.add(rk)
                    if is_step:
                        # step_index removal needs key from reps
                        sk = self._rec_step_key(reps[rk])
                        s = self.state["step_index"].get(sk)
                        if s:
                            s.discard(rk)
                            if not s:
                                del self.state["step_index"][sk]
        if spec["base"] in incoming:
            d, r = incoming[spec["base"]]
            update_distinct(self.state["base_counts"], self.state["base_set"], d, r, added_base, removed_base, False)
        if spec["step_right"] in incoming:
            d, r = incoming[spec["step_right"]]
            update_distinct(self.state["step_counts"], self.state["step_set"], d, r, added_step, removed_step, True)
        has_deletion = bool(removed_base or removed_step)
        if has_deletion:
            # over-delete
            # Queue of events: ('base', rk) or ('step', rk) or ('fact', rk)
            q = deque()
            for rk in removed_base:
                q.append(("base", rk))
            for rk in removed_step:
                q.append(("step", rk))
            # helper to evaluate derived fact
            def evaluate_derived(d_rk):
                if d_rk not in self.state["R"]:
                    return
                if d_rk in self.state["base_set"]:
                    return
                sup = self.state["supports"].get(d_rk, set())
                for pred, step in sup:
                    if pred in self.state["R"] and step in self.state["step_set"]:
                        return  # supported
                # over-delete
                vals = self.state["R"][d_rk]
                successors = list(self.state["reverse_pred"].get(d_rk, set()))
                self._rec_remove_with_vals(d_rk, vals)
                for succ in successors:
                    q.append(("fact", succ))
            while q:
                kind, rk = q.popleft()
                if kind == "base":
                    if rk in self.state["R"] and rk not in self.state["base_set"]:
                        vals = self.state["R"][rk]
                        successors = list(self.state["reverse_pred"].get(rk, set()))
                        self._rec_remove_with_vals(rk, vals)
                        for succ in successors:
                            q.append(("fact", succ))
                elif kind == "step":
                    for d_rk in list(self.state["reverse_step"].get(rk, set())):
                        evaluate_derived(d_rk)
                elif kind == "fact":
                    evaluate_derived(rk)
            # re-derive from remaining base facts
            seeds = list(self.state["base_set"].keys())
            # ensure base facts are in R (they should be, but if base fact was removed erroneously? base facts are in R if present)
            for rk in seeds:
                if rk not in self.state["R"]:
                    self._rec_add_R(rk, self.state["base_set"][rk])
            self._rec_closure(seeds)
        else:
            # insertion only
            seeds = list(added_base)
            for rk in seeds:
                if rk not in self.state["R"]:
                    self._rec_add_R(rk, self.state["base_set"][rk])
            # predecessors for new step edges
            for step_rk in added_step:
                step_vals = self.state["step_set"][step_rk]
                sk = self._rec_step_key(step_vals)
                for pred_rk in list(self.state["rec_index"].get(sk, set())):
                    seeds.append(pred_rk)
            self._rec_closure(seeds)
        R_after = self.state["R"]
        out_delta = {}; out_reps = {}
        for rk in R_after:
            if rk not in R_before:
                out_delta[rk] = 1
                out_reps[rk] = R_after[rk]
        for rk, vals in R_before.items():
            if rk not in R_after:
                out_delta[rk] = -1
                out_reps[rk] = vals
        return out_delta, out_reps

class TopKEntry:
    __slots__ = ("vals", "row_key", "seq", "_order", "_schema")
    def __init__(self, vals, row_key, seq, order, schema):
        self.vals = vals; self.row_key = row_key; self.seq = seq
        self._order = order; self._schema = schema
    def __lt__(self, other):
        c = compare_rows(self.vals, other.vals, self._order, self._schema)
        if c != 0:
            return c < 0
        return self.seq < other.seq

# ---------- Engine ----------
class IVMEngine:
    def __init__(self):
        self.tables = {}  # name -> TableNode
        self.views = {}  # name -> ViewNode
        self.version = 0
        self._sub_id_counter = 0
        self.subscribers = {}  # view_name -> dict sub_id -> callback
        self.sub_by_id = {}  # sub_id -> (view_name, callback)

    def get_source(self, name):
        if name in self.tables:
            return self.tables[name]
        if name in self.views:
            return self.views[name]
        raise SchemaError(f"unknown source: {name!r}")

    def _exists(self, name):
        return name in self.tables or name in self.views

    def create_table(self, name, columns, primary_key):
        if not isinstance(name, str) or not name:
            raise SchemaError("invalid table name")
        if self._exists(name):
            raise SchemaError(f"duplicate name: {name!r}")
        if not isinstance(columns, (list, tuple)) or len(columns) == 0:
            raise SchemaError("columns must be non-empty")
        if len(set(columns)) != len(columns):
            raise SchemaError("duplicate columns")
        if primary_key not in columns:
            raise SchemaError("primary_key not in columns")
        self.tables[name] = TableNode(name, list(columns), primary_key)

    def table_columns(self, name):
        if name not in self.tables:
            raise SchemaError(f"unknown table: {name!r}")
        return list(self.tables[name].columns)

    def view_columns(self, name):
        if name not in self.views:
            raise SchemaError(f"unknown view: {name!r}")
        return list(self.views[name].schema)

    # ----- view creation -----
    def create_view(self, name, spec):
        if not isinstance(name, str) or not name:
            raise SchemaError("invalid view name")
        if self._exists(name):
            raise SchemaError(f"duplicate name: {name!r}")
        if not isinstance(spec, dict) or "op" not in spec:
            raise SchemaError("invalid spec")
        op = spec["op"]
        if op not in ("filter", "project", "distinct", "join", "aggregate", "union_all", "recursive_union", "window", "top_k"):
            raise SchemaError(f"unknown op: {op!r}")
        # validate and compute schema/sources
        schema, sources = self._validate_spec(spec)
        view = ViewNode(self, name, spec, schema, sources)
        # init state may raise? Validation already done, but init uses process; wrap?
        view.init_state()
        self.views[name] = view

    def _validate_spec(self, spec):
        op = spec["op"]
        if op == "filter":
            if "source" not in spec or "where" not in spec:
                raise SchemaError("filter requires source and where")
            src = spec["source"]
            node = self.get_source(src)
            if not isinstance(spec["where"], (list, tuple)):
                raise SchemaError("where must be list")
            norm = []
            for item in spec["where"]:
                if not isinstance(item, (list, tuple)) or len(item) not in (2, 3):
                    raise SchemaError("invalid where entry")
                col, pred_op = item[0], item[1]
                val = item[2] if len(item) == 3 else None
                if col not in node.columns:
                    raise SchemaError(f"unknown column: {col!r}")
                validate_pred_op(pred_op)
                if pred_op == "IN":
                    check_in_val(val)
                norm.append((col, pred_op, val))
            spec["where"] = norm
            return list(node.columns), [src]
        if op == "project":
            if "source" not in spec or "columns" not in spec:
                raise SchemaError("project requires source and columns")
            node = self.get_source(spec["source"])
            cols = spec["columns"]
            if not isinstance(cols, dict) or len(cols) == 0:
                raise SchemaError("project columns must be non-empty dict")
            for expr in cols.values():
                validate_expr(expr, set(node.columns))
            return list(cols.keys()), [spec["source"]]
        if op == "distinct":
            if "source" not in spec:
                raise SchemaError("distinct requires source")
            node = self.get_source(spec["source"])
            return list(node.columns), [spec["source"]]
        if op == "join":
            if "left" not in spec or "right" not in spec or "on" not in spec:
                raise SchemaError("join requires left, right, on")
            lnode = self.get_source(spec["left"]); rnode = self.get_source(spec["right"])
            on = spec["on"]
            if not isinstance(on, (list, tuple)) or len(on) == 0:
                raise SchemaError("join on must be non-empty")
            for p in on:
                if not isinstance(p, (list, tuple)) or len(p) != 2:
                    raise SchemaError("invalid on entry")
                if p[0] not in lnode.columns or p[1] not in rnode.columns:
                    raise SchemaError("unknown column in join on")
            how = spec.get("how", "inner")
            if how not in ("inner", "left", "semi", "anti"):
                raise SchemaError(f"invalid how: {how!r}")
            lp = spec.get("left_prefix", "")
            rp = spec.get("right_prefix", "")
            if not isinstance(lp, str) or not isinstance(rp, str):
                raise SchemaError("prefix must be string")
            if how in ("inner", "left"):
                out = [lp + c for c in lnode.columns] + [rp + c for c in rnode.columns]
            else:
                out = [lp + c for c in lnode.columns]
            if len(set(out)) != len(out):
                raise SchemaError("column collision in join")
            return out, [spec["left"], spec["right"]] if spec["left"] != spec["right"] else [spec["left"]]
        if op == "aggregate":
            if "source" not in spec or "aggs" not in spec:
                raise SchemaError("aggregate requires source and aggs")
            node = self.get_source(spec["source"])
            gb = spec.get("group_by", [])
            if not isinstance(gb, (list, tuple)):
                raise SchemaError("group_by must be list")
            for c in gb:
                if c not in node.columns:
                    raise SchemaError(f"unknown group_by column: {c!r}")
            if len(set(gb)) != len(gb):
                raise SchemaError("duplicate group_by")
            aggs = spec["aggs"]
            if not isinstance(aggs, dict) or len(aggs) == 0:
                raise SchemaError("aggs must be non-empty dict")
            for out_col, agg in aggs.items():
                if not isinstance(agg, (list, tuple)) or len(agg) != 2:
                    raise SchemaError("invalid agg entry")
                func, col = agg
                if not isinstance(func, str) or func.upper() not in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
                    raise SchemaError(f"invalid agg func: {func!r}")
                if func.upper() == "COUNT" and col == "*":
                    pass
                elif col == "*":
                    raise SchemaError("only COUNT may use *")
                elif col not in node.columns:
                    raise SchemaError(f"unknown agg column: {col!r}")
            out = list(gb) + list(aggs.keys())
            if len(set(out)) != len(out):
                raise SchemaError("duplicate output column in aggregate")
            having = spec.get("having", None)
            if having is not None:
                if not isinstance(having, (list, tuple)):
                    raise SchemaError("having must be list or None")
                norm_h = []
                for item in having:
                    if not isinstance(item, (list, tuple)) or len(item) not in (2, 3):
                        raise SchemaError("invalid having entry")
                    col, pred_op = item[0], item[1]
                    val = item[2] if len(item) == 3 else None
                    norm_h.append((col, pred_op, val))
                spec["having"] = norm_h
                for col, pred_op, val in norm_h:
                    if col not in out:
                        raise SchemaError(f"unknown having column: {col!r}")
                    validate_pred_op(pred_op)
                    if pred_op == "IN":
                        check_in_val(val)
            return out, [spec["source"]]
        if op == "union_all":
            if "sources" not in spec:
                raise SchemaError("union_all requires sources")
            srcs = spec["sources"]
            if not isinstance(srcs, (list, tuple)) or len(srcs) < 2:
                raise SchemaError("union_all requires >=2 sources")
            first_cols = None
            for s in srcs:
                node = self.get_source(s)
                if first_cols is None:
                    first_cols = list(node.columns)
                elif list(node.columns) != first_cols:
                    raise SchemaError("union_all schema mismatch")
            return first_cols, list(srcs)
        if op == "recursive_union":
            if "base" not in spec or "step_right" not in spec or "on" not in spec or "project" not in spec:
                raise SchemaError("recursive_union requires base, step_right, on, project")
            bnode = self.get_source(spec["base"]); snode = self.get_source(spec["step_right"])
            on = spec["on"]
            if not isinstance(on, (list, tuple)) or len(on) == 0:
                raise SchemaError("recursive on must be non-empty")
            for p in on:
                if not isinstance(p, (list, tuple)) or len(p) != 2:
                    raise SchemaError("invalid on entry")
                if p[0] not in bnode.columns or p[1] not in snode.columns:
                    raise SchemaError("unknown column in recursive on")
            proj = spec["project"]
            if not isinstance(proj, dict) or len(proj) == 0:
                raise SchemaError("recursive project must be non-empty dict")
            if list(proj.keys()) != list(bnode.columns):
                raise SchemaError("recursive project must match base columns exactly")
            rp = spec.get("rec_prefix", "rec_"); sp = spec.get("step_prefix", "step_")
            if not isinstance(rp, str) or not isinstance(sp, str):
                raise SchemaError("prefix must be string")
            rec_cols = [rp + c for c in bnode.columns]
            step_cols = [sp + c for c in snode.columns]
            if set(rec_cols) & set(step_cols):
                raise SchemaError("prefix collision in recursive_union")
            for expr in proj.values():
                validate_expr(expr, set(rec_cols) | set(step_cols))
            mi = spec.get("max_iterations", 1000)
            if isinstance(mi, bool) or not isinstance(mi, int) or mi < 1:
                raise SchemaError("invalid max_iterations")
            return list(bnode.columns), ([spec["base"], spec["step_right"]] if spec["base"] != spec["step_right"] else [spec["base"]])
        if op == "window":
            if "source" not in spec or "order_by" not in spec or "windows" not in spec:
                raise SchemaError("window requires source, order_by, windows")
            node = self.get_source(spec["source"])
            pb = spec.get("partition_by", [])
            if not isinstance(pb, (list, tuple)):
                raise SchemaError("partition_by must be list")
            for c in pb:
                if c not in node.columns:
                    raise SchemaError(f"unknown partition column: {c!r}")
            validate_order_by(spec["order_by"], node.columns)
            wins = spec["windows"]
            if not isinstance(wins, dict) or len(wins) == 0:
                raise SchemaError("windows must be non-empty dict")
            for out_col, w in wins.items():
                if not isinstance(w, (list, tuple)) or len(w) != 2:
                    raise SchemaError("invalid window entry")
                func, col = w
                if not isinstance(func, str) or func.upper() not in ("ROW_NUMBER", "RANK", "DENSE_RANK", "RUNNING_SUM", "LAG", "LEAD"):
                    raise SchemaError(f"invalid window func: {func!r}")
                if func.upper() in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                    if col is not None:
                        raise SchemaError(f"{func} requires None col")
                else:
                    if col is None or col not in node.columns:
                        raise SchemaError(f"invalid window col: {col!r}")
            out = list(node.columns) + list(wins.keys())
            if len(set(out)) != len(out):
                raise SchemaError("duplicate output column in window")
            return out, [spec["source"]]
        if op == "top_k":
            if "source" not in spec or "order_by" not in spec or "k" not in spec:
                raise SchemaError("top_k requires source, order_by, k")
            node = self.get_source(spec["source"])
            pb = spec.get("partition_by", [])
            if not isinstance(pb, (list, tuple)):
                raise SchemaError("partition_by must be list")
            for c in pb:
                if c not in node.columns:
                    raise SchemaError(f"unknown partition column: {c!r}")
            validate_order_by(spec["order_by"], node.columns)
            k = spec["k"]
            if isinstance(k, bool) or not isinstance(k, int) or k < 0:
                raise SchemaError("k must be int >=0")
            return list(node.columns), [spec["source"]]
        raise SchemaError(f"unknown op: {op!r}")

    def drop_view(self, name):
        if name not in self.views:
            raise SchemaError(f"unknown view: {name!r}")
        for vname, v in self.views.items():
            if vname == name:
                continue
            if name in v.sources:
                raise DependencyError(f"view {name!r} is depended on by {vname!r}")
        del self.views[name]
        # remove subscribers
        for sid in list(self.subscribers.get(name, {}).keys()):
            self.sub_by_id.pop(sid, None)
        self.subscribers.pop(name, None)

    # ----- apply_batch -----
    def apply_batch(self, ops):
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be list")
        undo=[]  # (kind, tname, pk_canon, old_rk, old_vals) ; kind insert/update/delete
        pending={}  # tname -> [delta dict, reps dict]
        def note(tname, rk, w, vals):
            d, reps = pending.setdefault(tname, ({}, {}))
            d[rk]=d.get(rk,0)+w
            if rk not in reps:
                reps[rk]=vals
            # if later change overwrites rep for same rk, keep latest vals for insertions; for deletions old vals already captured first time
        try:
            for op in ops:
                if not isinstance(op, (list, tuple)) or len(op)==0:
                    raise SchemaError("invalid operation")
                tag=op[0]
                if tag=="insert":
                    if len(op)!=3: raise SchemaError("invalid insert op")
                    _, tname, row = op
                    if tname not in self.tables: raise SchemaError(f"unknown table: {tname!r}")
                    if not isinstance(row, dict): raise SchemaError("insert row must be dict")
                    tbl=self.tables[tname]
                    for c in row.keys():
                        if c not in tbl.columns: raise SchemaError(f"unknown column: {c!r}")
                    if tbl.primary_key not in row or row[tbl.primary_key] is None:
                        raise ConstraintError("missing primary key")
                    pk_canon=canon(row[tbl.primary_key])
                    if pk_canon in tbl.rows_by_pk: raise ConstraintError("duplicate primary key")
                    vals=tuple(row.get(c, None) for c in tbl.columns)
                    rk=row_key_of(vals)
                    undo.append(("insert", tname, pk_canon, None, None))
                    tbl.rows_by_pk[pk_canon]=(rk, vals)
                    tbl.bag[rk]=tbl.bag.get(rk,0)+1; tbl.rep[rk]=vals
                    note(tname, rk, 1, vals)
                elif tag=="update":
                    if len(op)!=4: raise SchemaError("invalid update op")
                    _, tname, pk, updates = op
                    if tname not in self.tables: raise SchemaError(f"unknown table: {tname!r}")
                    if not isinstance(updates, dict): raise SchemaError("updates must be dict")
                    tbl=self.tables[tname]
                    for c in updates.keys():
                        if c not in tbl.columns: raise SchemaError(f"unknown column: {c!r}")
                    pk_canon=canon(pk)
                    if pk_canon not in tbl.rows_by_pk: raise ConstraintError("missing primary key on update")
                    if tbl.primary_key in updates and canon(updates[tbl.primary_key])!=pk_canon:
                        raise ConstraintError("cannot modify primary key")
                    old_rk, old_vals = tbl.rows_by_pk[pk_canon]
                    undo.append(("update", tname, pk_canon, old_rk, old_vals))
                    new_list=list(old_vals)
                    for c,v in updates.items():
                        if c==tbl.primary_key: continue
                        new_list[tbl.columns.index(c)]=v
                    new_vals=tuple(new_list); new_rk=row_key_of(new_vals)
                    if new_rk!=old_rk:
                        # capture old rep before removal
                        if old_rk in tbl.rep: note(tname, old_rk, -1, tbl.rep[old_rk])
                        else: note(tname, old_rk, -1, old_vals)
                        tbl.bag[old_rk]-=1
                        if tbl.bag[old_rk]<=0: del tbl.bag[old_rk]; tbl.rep.pop(old_rk,None)
                        tbl.bag[new_rk]=tbl.bag.get(new_rk,0)+1; tbl.rep[new_rk]=new_vals
                        note(tname, new_rk, 1, new_vals)
                    tbl.rows_by_pk[pk_canon]=(new_rk, new_vals)
                elif tag=="delete":
                    if len(op)!=3: raise SchemaError("invalid delete op")
                    _, tname, pk = op
                    if tname not in self.tables: raise SchemaError(f"unknown table: {tname!r}")
                    pk_canon=canon(pk)
                    tbl=self.tables[tname]
                    if pk_canon not in tbl.rows_by_pk:
                        raise ConstraintError("missing primary key on delete")
                    rk, vals = tbl.rows_by_pk.pop(pk_canon)
                    undo.append(("delete", tname, pk_canon, rk, vals))
                    if rk in tbl.rep: note(tname, rk, -1, tbl.rep[rk])
                    else: note(tname, rk, -1, vals)
                    tbl.bag[rk]-=1
                    if tbl.bag[rk]<=0: del tbl.bag[rk]; tbl.rep.pop(rk,None)
                else:
                    raise SchemaError(f"unknown operation: {tag!r}")
        except Exception:
            # rollback in reverse
            for kind, tname, pk_canon, old_rk, old_vals in reversed(undo):
                tbl=self.tables[tname]
                if kind=="insert":
                    rk,_=tbl.rows_by_pk.pop(pk_canon)
                    tbl.bag[rk]-=1
                    if tbl.bag[rk]<=0: del tbl.bag[rk]; tbl.rep.pop(rk,None)
                elif kind=="delete":
                    rk, vals = old_rk, old_vals
                    tbl.rows_by_pk[pk_canon]=(rk, vals)
                    tbl.bag[rk]=tbl.bag.get(rk,0)+1; tbl.rep[rk]=vals
                elif kind=="update":
                    cur_rk, _ = tbl.rows_by_pk[pk_canon]
                    if cur_rk!=old_rk:
                        tbl.bag[cur_rk]-=1
                        if tbl.bag[cur_rk]<=0: del tbl.bag[cur_rk]; tbl.rep.pop(cur_rk,None)
                        tbl.bag[old_rk]=tbl.bag.get(old_rk,0)+1; tbl.rep[old_rk]=old_vals
                    tbl.rows_by_pk[pk_canon]=(old_rk, old_vals)
            raise
        deltas={}
        for tname,(delta,reps) in pending.items():
            delta={k:v for k,v in delta.items() if v!=0}
            if delta: deltas[tname]=(delta, reps)
        self.version+=1
        if not deltas:
            return self.version
        # topological order of views
        order = self._topo_order()
        view_deltas = {}  # name -> (delta, reps)
        for vname in order:
            view = self.views[vname]
            incoming = {}
            for src in view.sources:
                if src in deltas:
                    incoming[src] = deltas[src]
                elif src in view_deltas:
                    incoming[src] = view_deltas[src]
            if not incoming:
                continue
            # For join/recursive with duplicate source handling, sources list deduplicated but incoming covers it
            # Need also handle case where view has left==right but sources deduped: incoming has one entry, process handles
            delta_out, reps_out = view.process(incoming)
            if delta_out:
                merged_reps = dict(reps_out)
                for rk in delta_out:
                    if rk not in merged_reps and rk in view.rep:
                        merged_reps[rk] = view.rep[rk]
                view._apply_delta(delta_out, merged_reps)
                view_deltas[vname] = (delta_out, merged_reps)
        # notifications in topo order
        for vname in order:
            if vname not in view_deltas:
                continue
            subs = self.subscribers.get(vname, {})
            if not subs:
                continue
            delta, reps = view_deltas[vname]
            # Build payload once (fresh dicts per callback? spec: fresh copies; create per callback)
            for sid, cb in list(subs.items()):
                payload = []
                for rk, w in delta.items():
                    vals = reps.get(rk) or view.rep.get(rk)
                    # For negative delta, reps should contain old rep; view.rep may have been removed. Use reps.
                    if vals is None:
                        # fallback: try old? shouldn't happen
                        continue
                    payload.append((w, dict(zip(view.schema, deepcopy(vals)))))
                cb(vname, payload)
        return self.version

    def _topo_order(self):
        # Kahn / DFS
        visited = set(); order = []
        def visit(n):
            if n in visited:
                return
            visited.add(n)
            v = self.views.get(n)
            if v:
                for src in v.sources:
                    if src in self.views:
                        visit(src)
            order.append(n)
        for name in list(self.views.keys()):
            visit(name)
        return order

    def query_view(self, name, order_by=None, limit=None):
        if name not in self.views:
            raise SchemaError(f"unknown view: {name!r}")
        view = self.views[name]
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise SchemaError("invalid limit")
        ob = None
        if order_by is not None:
            ob = validate_order_by(order_by, view.schema)
        rows = []
        for rk, cnt in view.bag.items():
            vals = view.rep[rk]
            for _ in range(cnt):
                rows.append(vals)
        if ob is not None:
            from functools import cmp_to_key
            rows.sort(key=cmp_to_key(lambda a, b: compare_rows(a, b, ob, view.schema)))
        else:
            from functools import cmp_to_key
            rows.sort(key=cmp_to_key(lambda a, b: compare_rows(a, b, [(c, "ASC") for c in view.schema], view.schema)))
        if limit is not None:
            rows = rows[:limit]
        return [dict(zip(view.schema, vals)) for vals in rows]

    def subscribe(self, view_name, callback):
        if view_name not in self.views:
            raise SchemaError(f"unknown view: {view_name!r}")
        self._sub_id_counter += 1
        sid = self._sub_id_counter
        self.subscribers.setdefault(view_name, {})[sid] = callback
        self.sub_by_id[sid] = (view_name, callback)
        return sid

    def unsubscribe(self, sub_id):
        if sub_id not in self.sub_by_id:
            raise KeyError(sub_id)
        view_name, _ = self.sub_by_id.pop(sub_id)
        if view_name in self.subscribers:
            self.subscribers[view_name].pop(sub_id, None)
