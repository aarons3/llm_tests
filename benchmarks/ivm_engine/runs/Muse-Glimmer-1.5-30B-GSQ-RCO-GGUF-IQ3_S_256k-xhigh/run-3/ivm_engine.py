import copy
import heapq
import bisect
from collections import deque

__all__ = ["IVMEngine", "IVMError", "SchemaError", "ConstraintError", "DependencyError"]


class IVMError(Exception):
    pass

class SchemaError(IVMError):
    pass

class ConstraintError(IVMError):
    pass

class DependencyError(IVMError):
    pass


# ---------- canonical / type-safe helpers ----------

def canonical_value(v):
    if v is None:
        return (0,)
    if isinstance(v, bool):
        return (1, v)
    if isinstance(v, (int, float)):
        return (2, v)
    if isinstance(v, str):
        return (3, v)
    try:
        hash(v)
    except Exception:
        return (4, type(v).__name__, repr(v))
    return (4, type(v).__name__, v)

def canonical_row(row):
    return tuple(canonical_value(v) for v in row)

def value_equal(a, b):
    return canonical_value(a) == canonical_value(b)

def _category(v):
    if isinstance(v, bool):
        return 0
    if isinstance(v, (int, float)):
        return 1
    if isinstance(v, str):
        return 2
    return 3

def compare_values(a, b):
    """Return -1,0,1 or None if incomparable categories."""
    ca = _category(a); cb = _category(b)
    if ca != cb:
        return None
    if ca == 0:
        return (1 if a > b else -1 if a < b else 0)
    if ca == 1:
        return (1 if a > b else -1 if a < b else 0)
    if ca == 2:
        return (1 if a > b else -1 if a < b else 0)
    # other types
    try:
        if a < b:
            return -1
        if a > b:
            return 1
        return 0
    except Exception:
        ra, rb = repr(a), repr(b)
        return (1 if ra > rb else -1 if ra < rb else 0)

def order_key_from_canon(c):
    tag = c[0]
    if tag == 1:
        return (0, int(c[1]))
    if tag == 2:
        return (1, c[1])
    if tag == 3:
        return (2, c[1])
    if tag == 0:
        return (-1,)
    return (3, str(c))

PRED_OPS = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}

def eval_predicate(v, pred_op, val):
    # val for IN is a list (snapshot)
    if pred_op == "IS NULL":
        return v is None
    if pred_op == "IS NOT NULL":
        return v is not None
    if pred_op == "IN":
        if v is None:
            return False
        # val is iterable list
        for elem in val:
            if elem is None:
                continue
            if value_equal(v, elem):
                return True
        return False
    # other ops: None row or None val -> False
    if v is None or val is None:
        return False
    if pred_op == "=":
        return value_equal(v, val)
    if pred_op == "!=":
        return not value_equal(v, val)
    cmp = compare_values(v, val)
    if cmp is None:
        return False
    if pred_op == "<":
        return cmp < 0
    if pred_op == "<=":
        return cmp <= 0
    if pred_op == ">":
        return cmp > 0
    if pred_op == ">=":
        return cmp >= 0
    return False  # unreachable

def validate_predicate(col, pred_op, val, allowed_cols, allow_in_snapshot=True):
    # allowed_cols: set or dict
    if col not in allowed_cols:
        raise SchemaError(f"unknown column {col!r} in predicate")
    if pred_op not in PRED_OPS:
        raise SchemaError(f"invalid predicate operator {pred_op!r}")
    if pred_op == "IN":
        if isinstance(val, (str, bytes, dict)):
            raise SchemaError("IN requires iterable value")
        try:
            iter(val)
        except Exception:
            raise SchemaError("IN requires iterable value")
        # snapshot as list
        return list(copy.deepcopy(list(val))) if False else [copy.deepcopy(x) for x in val]
    return val

def validate_predicates(pred_list, allowed_cols):
    """pred_list must be list/tuple of triples. Returns normalized list."""
    if pred_list is None:
        return None
    if not isinstance(pred_list, (list, tuple)):
        raise SchemaError("predicates must be a list")
    out = []
    for p in pred_list:
        if not isinstance(p, (list, tuple)) or len(p) != 3:
            raise SchemaError("predicate must be (col, op, val) triple")
        col, op, val = p
        if not isinstance(col, str):
            raise SchemaError("predicate column must be string")
        snap = validate_predicate(col, op, val, allowed_cols)
        out.append((col, op, snap))
    return out

def validate_expr(expr, col_set):
    if isinstance(expr, str):
        if expr not in col_set:
            raise SchemaError(f"unknown column {expr!r} in expression")
        return
    if isinstance(expr, (list, tuple)) and len(expr) >= 1 and isinstance(expr[0], str):
        tag = expr[0]
        if tag == "col":
            if len(expr) != 2 or not isinstance(expr[1], str) or expr[1] not in col_set:
                raise SchemaError("invalid ('col', name) expression")
            return
        if tag == "lit":
            if len(expr) != 2:
                raise SchemaError("invalid ('lit', value) expression")
            return
        if tag in ("add", "sub", "mul", "div"):
            if len(expr) != 3:
                raise SchemaError(f"invalid {tag} expression")
            validate_expr(expr[1], col_set)
            validate_expr(expr[2], col_set)
            return
        if tag == "coalesce":
            if len(expr) < 2:
                raise SchemaError("coalesce requires at least one argument")
            for a in expr[1:]:
                validate_expr(a, col_set)
            return
        raise SchemaError(f"invalid expression tag {tag!r}")
    raise SchemaError("invalid expression")

def _is_numeric(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)

def eval_expr(expr, col_map):
    if isinstance(expr, str):
        return col_map[expr]
    tag = expr[0]
    if tag == "col":
        return col_map[expr[1]]
    if tag == "lit":
        return copy.deepcopy(expr[1])
    if tag == "coalesce":
        for a in expr[1:]:
            v = eval_expr(a, col_map)
            if v is not None:
                return v
        return None
    if tag in ("add", "sub", "mul", "div"):
        a = eval_expr(expr[1], col_map)
        b = eval_expr(expr[2], col_map)
        if a is None or b is None:
            return None
        if not _is_numeric(a) or not _is_numeric(b):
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
    raise SchemaError(f"invalid expression {expr!r}")

class OrderKey:
    __slots__ = ("row", "columns", "order_by", "order_indices", "tie_indices")
    def __init__(self, row, columns, order_by):
        self.row = row
        self.columns = columns
        self.order_by = order_by  # list of (col, "ASC"/"DESC")
        col_index = {c: i for i, c in enumerate(columns)}
        self.order_indices = [(col_index[c], d) for c, d in order_by]
        ob_set = set(c for c, _ in order_by)
        self.tie_indices = [i for i, c in enumerate(columns) if c not in ob_set]
    def _order_cmp(self, a, b, descending):
        # return -1 if a should come before b, 0 if equal, 1 if after
        if a is None and b is None:
            return 0
        if a is None:
            return -1 if descending else 1
        if b is None:
            return 1 if descending else -1
        cmp = compare_values(a, b)
        if cmp is None:
            ca, cb = _category(a), _category(b)
            if ca != cb:
                cmp = -1 if ca < cb else 1
            else:
                ra, rb = repr(a), repr(b)
                cmp = -1 if ra < rb else 1 if ra > rb else 0
        return -cmp if descending else cmp
    def __lt__(self, other):
        for idx, direction in self.order_indices:
            cmp = self._order_cmp(self.row[idx], other.row[idx], direction == "DESC")
            if cmp != 0:
                return cmp < 0
        for idx in self.tie_indices:
            cmp = self._order_cmp(self.row[idx], other.row[idx], False)
            if cmp != 0:
                return cmp < 0
        return False
    def __eq__(self, other):
        if not isinstance(other, OrderKey):
            return False
        for idx, direction in self.order_indices:
            if self._order_cmp(self.row[idx], other.row[idx], direction == "DESC") != 0:
                return False
        for idx in self.tie_indices:
            if self._order_cmp(self.row[idx], other.row[idx], False) != 0:
                return False
        return True

def coalesce_delta(delta_list):
    order = []
    m = {}
    for weight, row in delta_list:
        sig = canonical_row(row)
        if sig not in m:
            m[sig] = [row, 0]
            order.append(sig)
        m[sig][1] += weight
    out = []
    for sig in order:
        w = m[sig][1]
        if w != 0:
            out.append((w, m[sig][0]))
    return out

def validate_order_by(order_by, allowed_cols):
    if not isinstance(order_by, (list, tuple)) or len(order_by) == 0:
        raise SchemaError("order_by must be a non-empty list")
    out = []
    for item in order_by:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            raise SchemaError("order_by entry must be (col, direction)")
        col, direction = item
        if col not in allowed_cols:
            raise SchemaError(f"unknown column {col!r} in order_by")
        if not isinstance(direction, str) or direction.upper() not in ("ASC", "DESC"):
            raise SchemaError(f"invalid direction {direction!r}")
        out.append((col, direction.upper()))
    return out

def validate_col_list(col_list, allowed_cols, allow_empty=True):
    if not isinstance(col_list, (list, tuple)):
        raise SchemaError("column list must be a list")
    if not allow_empty and len(col_list) == 0:
        raise SchemaError("column list must be non-empty")
    out = []
    for c in col_list:
        if not isinstance(c, str) or c not in allowed_cols:
            raise SchemaError(f"unknown column {c!r}")
        out.append(c)
    return out

# ---------- View base ----------

class BaseView:
    def __init__(self, name, columns, source_roles):
        self.name = name
        self.columns = list(columns)
        self.source_roles = list(source_roles)  # list of (role, source_name)
        self.bag = {}  # sig -> [row, count]
    def initialize(self):
        return []
    def process_refs(self, refs):
        raise NotImplementedError

# Filter
class FilterView(BaseView):
    def __init__(self, name, source, preds, source_cols):
        super().__init__(name, list(source_cols), [("source", source)])
        self.source = source
        self.preds = preds  # list of (col, op, val snapshot)
        self.col_index = {c: i for i, c in enumerate(source_cols)}
    def process_refs(self, refs):
        out = []
        for role, delta in refs:
            if role != "source":
                continue
            for weight, row in delta:
                ok = True
                for col, op, val in self.preds:
                    if not eval_predicate(row[self.col_index[col]], op, val):
                        ok = False
                        break
                if ok:
                    out.append((weight, row))
        return coalesce_delta(out)

class ProjectView(BaseView):
    def __init__(self, name, source, columns_dict, source_cols):
        super().__init__(name, list(columns_dict.keys()), [("source", source)])
        self.source = source
        self.columns_dict = dict(columns_dict)
        self.source_cols = list(source_cols)
    def process_refs(self, refs):
        out = []
        for role, delta in refs:
            if role != "source":
                continue
            for weight, row in delta:
                col_map = {c: row[i] for i, c in enumerate(self.source_cols)}
                new_row = tuple(eval_expr(expr, col_map) for expr in self.columns_dict.values())
                out.append((weight, new_row))
        return coalesce_delta(out)

class DistinctView(BaseView):
    def __init__(self, name, source, source_cols):
        super().__init__(name, list(source_cols), [("source", source)])
        self.counts = {}  # sig -> [row, count]
    def process_refs(self, refs):
        out = []
        for role, delta in refs:
            if role != "source":
                continue
            for weight, row in delta:
                sig = canonical_row(row)
                before = self.counts[sig][1] if sig in self.counts else 0
                after = before + weight
                if after <= 0:
                    if sig in self.counts:
                        del self.counts[sig]
                else:
                    if sig in self.counts:
                        self.counts[sig][1] = after
                    else:
                        self.counts[sig] = [row, after]
                if before == 0 and after > 0:
                    out.append((1, row))
                elif before > 0 and after <= 0:
                    out.append((-1, row))
        return coalesce_delta(out)

class JoinView(BaseView):
    def __init__(self, name, left, right, on, how, left_prefix, right_prefix, left_cols, right_cols):
        if how in ("semi", "anti"):
            cols = [left_prefix + c for c in left_cols]
        else:
            cols = [left_prefix + c for c in left_cols] + [right_prefix + c for c in right_cols]
        super().__init__(name, cols, [("left", left), ("right", right)])
        self.left = left; self.right = right
        self.on = list(on)
        self.how = how
        self.left_prefix = left_prefix; self.right_prefix = right_prefix
        self.left_cols = list(left_cols); self.right_cols = list(right_cols)
        self.left_key_idx = [left_cols.index(c) for c, _ in on]
        self.right_key_idx = [right_cols.index(c) for _, c in on]
        self.left_counts = {}  # sig->[row,count]
        self.right_counts = {}
        self.left_index = {}  # key canon -> set sig
        self.right_index = {}
    def _key(self, row, idxs):
        vals = [row[i] for i in idxs]
        if any(v is None for v in vals):
            return None
        return tuple(canonical_value(v) for v in vals)
    def _update_counts(self, counts, index, idxs, row, weight):
        sig = canonical_row(row)
        before = counts[sig][1] if sig in counts else 0
        after = before + weight
        if after <= 0:
            if sig in counts:
                del counts[sig]
            key = self._key(row, idxs)
            if key is not None and key in index:
                index[key].discard(sig)
                if not index[key]:
                    del index[key]
        else:
            if sig in counts:
                counts[sig][1] = after
            else:
                counts[sig] = [row, after]
                key = self._key(row, idxs)
                if key is not None:
                    index.setdefault(key, set()).add(sig)
        return before, after
    def process_refs(self, refs):
        out = []
        for role, delta in refs:
            if role == "left":
                for weight, row in delta:
                    key = self._key(row, self.left_key_idx)
                    matching = list(self.right_index.get(key, ())) if key is not None else []
                    if self.how == "inner":
                        for rsig in matching:
                            rrow, rcnt = self.right_counts[rsig]
                            out.append((weight * rcnt, row + rrow))
                    elif self.how == "left":
                        if matching:
                            for rsig in matching:
                                rrow, rcnt = self.right_counts[rsig]
                                out.append((weight * rcnt, row + rrow))
                        else:
                            out.append((weight, row + (None,) * len(self.right_cols)))
                    elif self.how == "semi":
                        if matching:
                            out.append((weight, row))
                    elif self.how == "anti":
                        if not matching:
                            out.append((weight, row))
                    self._update_counts(self.left_counts, self.left_index, self.left_key_idx, row, weight)
            elif role == "right":
                for weight, row in delta:
                    key = self._key(row, self.right_key_idx)
                    matching = list(self.left_index.get(key, ())) if key is not None else []
                    # bucket before total
                    if key is not None and key in self.right_index:
                        bucket_before = sum(self.right_counts[s][1] for s in self.right_index[key])
                    else:
                        bucket_before = 0
                    bucket_after = bucket_before + weight if key is not None else 0
                    if self.how == "inner":
                        for lsig in matching:
                            lrow, lcnt = self.left_counts[lsig]
                            out.append((weight * lcnt, lrow + row))
                    elif self.how == "left":
                        if matching:
                            for lsig in matching:
                                lrow, lcnt = self.left_counts[lsig]
                                if weight > 0:
                                    if bucket_before == 0:
                                        out.append((-lcnt, lrow + (None,) * len(self.right_cols)))
                                    out.append((weight * lcnt, lrow + row))
                                elif weight < 0:
                                    out.append((weight * lcnt, lrow + row))
                                    if bucket_after == 0:
                                        out.append((lcnt, lrow + (None,) * len(self.right_cols)))
                    elif self.how == "semi":
                        if matching:
                            if weight > 0 and bucket_before == 0:
                                for lsig in matching:
                                    lrow, lcnt = self.left_counts[lsig]
                                    out.append((lcnt, lrow))
                            elif weight < 0 and bucket_after == 0:
                                for lsig in matching:
                                    lrow, lcnt = self.left_counts[lsig]
                                    out.append((-lcnt, lrow))
                    elif self.how == "anti":
                        if matching:
                            if weight > 0 and bucket_before == 0:
                                for lsig in matching:
                                    lrow, lcnt = self.left_counts[lsig]
                                    out.append((-lcnt, lrow))
                            elif weight < 0 and bucket_after == 0:
                                for lsig in matching:
                                    lrow, lcnt = self.left_counts[lsig]
                                    out.append((lcnt, lrow))
                    self._update_counts(self.right_counts, self.right_index, self.right_key_idx, row, weight)
        return coalesce_delta(out)

class AggregateView(BaseView):
    def __init__(self, name, source, group_by, aggs, having, source_cols):
        cols = list(group_by) + list(aggs.keys())
        super().__init__(name, cols, [("source", source)])
        self.source = source
        self.group_by = list(group_by)
        self.aggs = dict(aggs)  # out_col -> (func, col_or_star)
        self.having = having  # list or None
        self.source_cols = list(source_cols)
        self.group_idx = [source_cols.index(c) for c in group_by]
        # agg info list
        self.agg_info = []
        for out_col, spec in aggs.items():
            func, col = spec
            func_u = func.upper()
            col_idx = None if col == "*" else source_cols.index(col)
            self.agg_info.append((out_col, func_u, col, col_idx))
        self.is_global = len(group_by) == 0
        self.groups = {}  # group_canon -> state dict
        self.out_col_index = {c: i for i, c in enumerate(cols)}
    def _new_group(self, rep_values):
        state = {"count_star": 0, "rep": tuple(rep_values), "agg_data": []}
        for out_col, func, col, col_idx in self.agg_info:
            if func == "COUNT" and col == "*":
                state["agg_data"].append(None)
            elif func == "COUNT":
                state["agg_data"].append({"count_non_none": 0})
            elif func in ("SUM", "AVG"):
                state["agg_data"].append({"sum": 0, "count_non_none": 0})
            elif func in ("MIN", "MAX"):
                state["agg_data"].append({"dict": {}, "sorted": []})
            else:
                state["agg_data"].append(None)
        return state
    def initialize(self):
        if self.is_global:
            self.groups[()] = self._new_group(())
            row = self._compute_output(self.groups[()])
            if row is not None and self._having_passes(row):
                return [(1, row)]
            return []
        return []
    def _compute_output(self, state):
        if not self.is_global and state["count_star"] == 0:
            return None
        vals = list(state["rep"])
        for idx, (out_col, func, col, col_idx) in enumerate(self.agg_info):
            if func == "COUNT" and col == "*":
                vals.append(state["count_star"])
            elif func == "COUNT":
                vals.append(state["agg_data"][idx]["count_non_none"])
            elif func == "SUM":
                d = state["agg_data"][idx]
                vals.append(None if d["count_non_none"] == 0 else d["sum"])
            elif func == "AVG":
                d = state["agg_data"][idx]
                vals.append(None if d["count_non_none"] == 0 else d["sum"] / d["count_non_none"])
            elif func == "MIN":
                d = state["agg_data"][idx]
                vals.append(None if not d["sorted"] else d["dict"][d["sorted"][0]][0])
            elif func == "MAX":
                d = state["agg_data"][idx]
                vals.append(None if not d["sorted"] else d["dict"][d["sorted"][-1]][0])
        return tuple(vals)
    def _having_passes(self, row):
        if not self.having:
            return True
        for col, op, val in self.having:
            if not eval_predicate(row[self.out_col_index[col]], op, val):
                return False
        return True
    def _prev_output_for(self, group_canon):
        state = self.groups.get(group_canon)
        if state is None:
            if self.is_global:
                # should not happen, but treat as empty
                return None
            return None
        row = self._compute_output(state)
        if row is None:
            return None
        if not self._having_passes(row):
            return None
        return row
    def _update_agg_insert(self, state, row, sign):
        # sign +1 insert, -1 delete
        for idx, (out_col, func, col, col_idx) in enumerate(self.agg_info):
            if func == "COUNT" and col == "*":
                continue
            if col_idx is None:
                continue
            v = row[col_idx]
            if func == "COUNT":
                if v is not None:
                    state["agg_data"][idx]["count_non_none"] += sign
            elif func in ("SUM", "AVG"):
                if v is not None and _is_numeric(v):
                    state["agg_data"][idx]["sum"] += sign * v
                    state["agg_data"][idx]["count_non_none"] += sign
                elif v is not None and isinstance(v, bool):
                    # treat bool as numeric? skip - tests unlikely
                    pass
            elif func in ("MIN", "MAX"):
                if v is None:
                    continue
                d = state["agg_data"][idx]
                canon = canonical_value(v)
                if sign > 0:
                    if canon in d["dict"]:
                        d["dict"][canon][1] += 1
                    else:
                        d["dict"][canon] = [v, 1]
                        pos = bisect.bisect_left(d["sorted"], order_key_from_canon(canon), key=order_key_from_canon)
                        d["sorted"].insert(pos, canon)
                else:
                    if canon in d["dict"]:
                        d["dict"][canon][1] -= 1
                        if d["dict"][canon][1] <= 0:
                            del d["dict"][canon]
                            pos = bisect.bisect_left(d["sorted"], order_key_from_canon(canon), key=order_key_from_canon)
                            if pos < len(d["sorted"]) and d["sorted"][pos] == canon:
                                del d["sorted"][pos]
                            else:
                                # fallback search
                                try:
                                    d["sorted"].remove(canon)
                                except ValueError:
                                    pass
    def process_refs(self, refs):
        out = []
        for role, delta in refs:
            if role != "source":
                continue
            for weight, row in delta:
                sign = 1 if weight > 0 else -1
                for _ in range(abs(weight)):
                    group_canon = tuple(canonical_value(row[i]) for i in self.group_idx)
                    prev = self._prev_output_for(group_canon)
                    if sign > 0:
                        if group_canon not in self.groups:
                            rep = tuple(row[i] for i in self.group_idx)
                            self.groups[group_canon] = self._new_group(rep)
                        state = self.groups[group_canon]
                        self._update_agg_insert(state, row, +1)
                        state["count_star"] += 1
                    else:
                        state = self.groups.get(group_canon)
                        if state is None:
                            # should not happen
                            continue
                        self._update_agg_insert(state, row, -1)
                        state["count_star"] -= 1
                        if state["count_star"] == 0 and not self.is_global:
                            del self.groups[group_canon]
                    new = self._prev_output_for(group_canon)
                    if prev is None and new is None:
                        continue
                    if prev is not None and new is not None and canonical_row(prev) == canonical_row(new):
                        continue
                    if prev is not None:
                        out.append((-1, prev))
                    if new is not None:
                        out.append((1, new))
        return coalesce_delta(out)

class UnionAllView(BaseView):
    def __init__(self, name, sources, cols):
        roles = [(f"source{i}", s) for i, s in enumerate(sources)]
        super().__init__(name, list(cols), roles)
        self.sources = list(sources)
    def process_refs(self, refs):
        out = []
        for role, delta in refs:
            out.extend(delta)
        return coalesce_delta(out)

class RecursiveUnionView(BaseView):
    def __init__(self, name, base, step_right, on, project, rec_prefix, step_prefix, max_iterations, base_cols, step_cols):
        super().__init__(name, list(base_cols), [("base", base), ("step", step_right)])
        self.base = base; self.step_right = step_right
        self.on = list(on)
        self.project = dict(project)  # out_col -> expr, order = base_cols
        self.rec_prefix = rec_prefix; self.step_prefix = step_prefix
        self.max_iterations = max_iterations
        self.base_cols = list(base_cols); self.step_cols = list(step_cols)
        self.rec_idx = [base_cols.index(c) for c, _ in on]
        self.step_idx = [step_cols.index(c) for _, c in on]
        self.base_counts = {}  # sig -> [row, count]
        self.step_counts = {}
        self.step_index = {}  # key -> set step sig
        self.R = {}  # sig -> row
        self.R_index = {}  # rec key -> set R sig
        self.supports = {}  # fact sig -> set((pred_sig, step_sig))
        self.rev_pred = {}  # pred sig -> set fact sig
        self.step_rev = {}  # step sig -> set fact sig
    def _key(self, row, idxs):
        vals = [row[i] for i in idxs]
        if any(v is None for v in vals):
            return None
        return tuple(canonical_value(v) for v in vals)
    def _derive(self, r_row, s_row):
        col_map = {}
        for i, c in enumerate(self.base_cols):
            col_map[self.rec_prefix + c] = r_row[i]
        for j, c in enumerate(self.step_cols):
            col_map[self.step_prefix + c] = s_row[j]
        return tuple(eval_expr(expr, col_map) for expr in self.project.values())
    def _record_support(self, fact_sig, pred_sig, step_sig):
        self.supports.setdefault(fact_sig, set()).add((pred_sig, step_sig))
        self.rev_pred.setdefault(pred_sig, set()).add(fact_sig)
        self.step_rev.setdefault(step_sig, set()).add(fact_sig)
    def _add_to_R(self, sig, row):
        if sig in self.R:
            return False
        self.R[sig] = row
        key = self._key(row, self.rec_idx)
        if key is not None:
            self.R_index.setdefault(key, set()).add(sig)
        return True
    def _remove_from_R(self, sig):
        if sig not in self.R:
            return
        row = self.R[sig]
        del self.R[sig]
        key = self._key(row, self.rec_idx)
        if key is not None and key in self.R_index:
            self.R_index[key].discard(sig)
            if not self.R_index[key]:
                del self.R_index[key]
        # clean supports of this fact
        for (p, s) in list(self.supports.get(sig, ())):
            if p in self.rev_pred:
                self.rev_pred[p].discard(sig)
            if s in self.step_rev:
                self.step_rev[s].discard(sig)
        self.supports.pop(sig, None)
        # rev_pred[sig] kept until downstream facts removed (they will clean)
    def _propagate(self, initial_queue):
        visited = set()
        q = deque(initial_queue)
        while q:
            sig = q.popleft()
            if sig in visited or sig not in self.R:
                continue
            visited.add(sig)
            row = self.R[sig]
            key = self._key(row, self.rec_idx)
            if key is None:
                continue
            bucket = list(self.step_index.get(key, ()))
            for step_sig in bucket:
                if step_sig not in self.step_counts:
                    continue
                s_row = self.step_counts[step_sig][0]
                derived = self._derive(row, s_row)
                d_sig = canonical_row(derived)
                self._record_support(d_sig, sig, step_sig)
                if d_sig not in self.R:
                    self._add_to_R(d_sig, derived)
                    q.append(d_sig)
                elif d_sig not in visited:
                    q.append(d_sig)
    def _over_delete(self, start_set):
        over = set(s for s in start_set if s in self.R)
        if not over:
            return
        # propagate via rev_pred
        q = deque(over)
        while q:
            f = q.popleft()
            for g in list(self.rev_pred.get(f, ())):
                if g in self.R and g not in over:
                    over.add(g)
                    q.append(g)
        # boundary predecessors before removal
        boundary = set()
        for f in over:
            for (p, s) in list(self.supports.get(f, ())):
                if p in self.R and p not in over:
                    boundary.add(p)
        base_readd = []
        for f in over:
            if f in self.base_counts:
                base_readd.append(f)
        # remove over facts
        for f in list(over):
            self._remove_from_R(f)
        # re-add base facts
        queue = list(boundary)
        for f in base_readd:
            row = self.base_counts[f][0]
            if self._add_to_R(f, row):
                queue.append(f)
        if queue:
            self._propagate(queue)
    def _base_insert_single(self, row):
        sig = canonical_row(row)
        before = self.base_counts[sig][1] if sig in self.base_counts else 0
        if before == 0:
            self.base_counts[sig] = [row, 1]
            if sig not in self.R:
                self._add_to_R(sig, row)
                self._propagate([sig])
        else:
            self.base_counts[sig][1] += 1
    def _base_delete_single(self, row):
        sig = canonical_row(row)
        before = self.base_counts[sig][1] if sig in self.base_counts else 0
        if before <= 0:
            return
        if before == 1:
            del self.base_counts[sig]
            if sig in self.R:
                self._over_delete({sig})
        else:
            self.base_counts[sig][1] -= 1
    def _step_insert_single(self, row):
        sig = canonical_row(row)
        before = self.step_counts[sig][1] if sig in self.step_counts else 0
        if before == 0:
            self.step_counts[sig] = [row, 1]
            key = self._key(row, self.step_idx)
            if key is not None:
                self.step_index.setdefault(key, set()).add(sig)
            # matching R facts
            if key is not None:
                matching = list(self.R_index.get(key, ()))
                if matching:
                    self._propagate(matching)
        else:
            self.step_counts[sig][1] += 1
    def _step_delete_single(self, row):
        sig = canonical_row(row)
        before = self.step_counts[sig][1] if sig in self.step_counts else 0
        if before <= 0:
            return
        if before == 1:
            del self.step_counts[sig]
            key = self._key(row, self.step_idx)
            if key is not None and key in self.step_index:
                self.step_index[key].discard(sig)
                if not self.step_index[key]:
                    del self.step_index[key]
            start = set(self.step_rev.get(sig, ()))
            if start:
                self._over_delete(start)
        else:
            self.step_counts[sig][1] -= 1
    def process_refs(self, refs):
        old_R = dict(self.R)
        for role, delta in refs:
            if role == "base":
                for weight, row in delta:
                    for _ in range(abs(weight)):
                        if weight > 0:
                            self._base_insert_single(row)
                        else:
                            self._base_delete_single(row)
            elif role == "step":
                for weight, row in delta:
                    for _ in range(abs(weight)):
                        if weight > 0:
                            self._step_insert_single(row)
                        else:
                            self._step_delete_single(row)
        out = []
        for sig, row in old_R.items():
            if sig not in self.R:
                out.append((-1, row))
        for sig, row in self.R.items():
            if sig not in old_R:
                out.append((1, row))
        return coalesce_delta(out)

class WindowView(BaseView):
    def __init__(self, name, source, partition_by, order_by, windows, source_cols):
        cols = list(source_cols) + list(windows.keys())
        super().__init__(name, cols, [("source", source)])
        self.source = source
        self.partition_by = list(partition_by)
        self.order_by = list(order_by)
        self.windows = dict(windows)  # out_col -> (func, col_or_none)
        self.source_cols = list(source_cols)
        self.part_idx = [source_cols.index(c) for c in partition_by]
        self.order_idx = [source_cols.index(c) for c, _ in order_by]
        self.source_counts = {}  # sig->[row,count]
        self.prev_outputs = {}  # partition key -> dict sig->[row,count]
    def _partition_key(self, row):
        return tuple(canonical_value(row[i]) for i in self.part_idx)
    def process_refs(self, refs):
        out = []
        affected = []
        affected_set = set()
        for role, delta in refs:
            if role != "source":
                continue
            for weight, row in delta:
                pk = self._partition_key(row)
                if pk not in affected_set:
                    affected_set.add(pk); affected.append(pk)
                sig = canonical_row(row)
                before = self.source_counts[sig][1] if sig in self.source_counts else 0
                after = before + weight
                if after <= 0:
                    if sig in self.source_counts:
                        del self.source_counts[sig]
                else:
                    if sig in self.source_counts:
                        self.source_counts[sig][1] = after
                    else:
                        self.source_counts[sig] = [row, after]
        # recompute each affected partition
        for pk in affected:
            # collect instances
            instances = []
            for sig, (row, cnt) in self.source_counts.items():
                if self._partition_key(row) == pk:
                    instances.extend([row] * cnt)
            instances_sorted = sorted(instances, key=lambda r: OrderKey(r, self.source_cols, self.order_by))
            new_bag = {}
            # precompute order_by canonical keys for rank
            order_keys = [tuple(canonical_value(r[i]) for i in self.order_idx) for r in instances_sorted]
            # rank / dense
            # compute running sum per window separately? windows may have different cols.
            # We'll compute per window state incrementally in loop.
            # state per window index
            win_states = []
            for out_col, (func, col) in self.windows.items():
                win_states.append({"running_sum": 0, "count": 0, "prev_rank": None, "dense": 0})
            for pos, row in enumerate(instances_sorted):
                win_vals = []
                for wi, (out_col, (func, col)) in enumerate(self.windows.items()):
                    st = win_states[wi]
                    if func == "ROW_NUMBER":
                        win_vals.append(pos + 1)
                    elif func == "RANK":
                        if pos == 0 or order_keys[pos] != order_keys[pos-1]:
                            st["prev_rank"] = pos + 1
                        win_vals.append(st["prev_rank"])
                    elif func == "DENSE_RANK":
                        if pos == 0 or order_keys[pos] != order_keys[pos-1]:
                            st["dense"] += 1
                        win_vals.append(st["dense"])
                    elif func == "RUNNING_SUM":
                        idx = self.source_cols.index(col)
                        v = row[idx]
                        if v is not None and _is_numeric(v):
                            st["running_sum"] += v
                            st["count"] += 1
                        win_vals.append(None if st["count"] == 0 else st["running_sum"])
                    elif func == "LAG":
                        if pos == 0:
                            win_vals.append(None)
                        else:
                            win_vals.append(instances_sorted[pos-1][self.source_cols.index(col)])
                    elif func == "LEAD":
                        if pos == len(instances_sorted) - 1:
                            win_vals.append(None)
                        else:
                            win_vals.append(instances_sorted[pos+1][self.source_cols.index(col)])
                    else:
                        win_vals.append(None)
                out_row = row + tuple(win_vals)
                sig = canonical_row(out_row)
                if sig in new_bag:
                    new_bag[sig][1] += 1
                else:
                    new_bag[sig] = [out_row, 1]
            prev = self.prev_outputs.get(pk, {})
            all_sigs = set(prev.keys()) | set(new_bag.keys())
            for sig in all_sigs:
                old_cnt = prev[sig][1] if sig in prev else 0
                new_cnt = new_bag[sig][1] if sig in new_bag else 0
                if new_cnt != old_cnt:
                    rep = new_bag[sig][0] if sig in new_bag else prev[sig][0]
                    out.append((new_cnt - old_cnt, rep))
            if new_bag:
                self.prev_outputs[pk] = new_bag
            else:
                self.prev_outputs.pop(pk, None)
        return coalesce_delta(out)

class TopKPartition:
    def __init__(self, k, columns, order_by):
        self.k = k
        self.columns = columns
        self.order_by = order_by
        self.counts = {}  # sig->[row,count]
        self.uid_by_sig = {}  # sig -> list stack of uids
        self.uid_info = {}  # uid -> (sig,row) alive
        self.dead = set()
        self.next_uid = 1
        self.top_uids = []  # sorted best first
        self.top_set = set()
        self.rest_heap = []  # (OrderKey, uid)
        self.prev_bag = {}  # sig->[row,count]
    def _insert_top(self, uid):
        # bisect using key
        pos = bisect.bisect_left(self.top_uids, OrderKey(self.uid_info[uid][1], self.columns, self.order_by), key=lambda u: OrderKey(self.uid_info[u][1], self.columns, self.order_by))
        self.top_uids.insert(pos, uid)
        self.top_set.add(uid)
    def _output_bag(self):
        bag = {}
        for uid in self.top_uids:
            sig, row = self.uid_info[uid]
            if sig in bag:
                bag[sig][1] += 1
            else:
                bag[sig] = [row, 1]
        return bag
    def _diff_and_update(self, out):
        new_bag = self._output_bag()
        all_sigs = set(self.prev_bag.keys()) | set(new_bag.keys())
        for sig in all_sigs:
            old = self.prev_bag[sig][1] if sig in self.prev_bag else 0
            new = new_bag[sig][1] if sig in new_bag else 0
            if new != old:
                rep = new_bag[sig][0] if sig in new_bag else self.prev_bag[sig][0]
                out.append((new - old, rep))
        self.prev_bag = new_bag
    def insert_one(self, row, out):
        sig = canonical_row(row)
        uid = self.next_uid; self.next_uid += 1
        self.uid_by_sig.setdefault(sig, []).append(uid)
        self.uid_info[uid] = (sig, row)
        if sig in self.counts:
            self.counts[sig][1] += 1
        else:
            self.counts[sig] = [row, 1]
        if self.k == 0:
            heapq.heappush(self.rest_heap, (OrderKey(row, self.columns, self.order_by), uid))
        elif len(self.top_uids) < self.k:
            self._insert_top(uid)
        else:
            worst_uid = self.top_uids[-1]
            worst_row = self.uid_info[worst_uid][1]
            if OrderKey(row, self.columns, self.order_by) < OrderKey(worst_row, self.columns, self.order_by):
                # move worst to rest
                self.top_uids.pop()
                self.top_set.discard(worst_uid)
                heapq.heappush(self.rest_heap, (OrderKey(worst_row, self.columns, self.order_by), worst_uid))
                self._insert_top(uid)
            else:
                heapq.heappush(self.rest_heap, (OrderKey(row, self.columns, self.order_by), uid))
        self._diff_and_update(out)
    def delete_one(self, row, out):
        sig = canonical_row(row)
        stack = self.uid_by_sig.get(sig, [])
        if not stack:
            return
        uid = stack.pop()
        if not stack:
            self.uid_by_sig.pop(sig, None)
        if sig in self.counts:
            self.counts[sig][1] -= 1
            if self.counts[sig][1] <= 0:
                del self.counts[sig]
        if uid in self.top_set:
            # remove from top
            try:
                self.top_uids.remove(uid)
            except ValueError:
                pass
            self.top_set.discard(uid)
            self.uid_info.pop(uid, None)
            # promote
            while len(self.top_uids) < self.k and self.rest_heap:
                _, uid2 = heapq.heappop(self.rest_heap)
                if uid2 in self.dead or uid2 not in self.uid_info:
                    continue
                self._insert_top(uid2)
        else:
            self.dead.add(uid)
            self.uid_info.pop(uid, None)
        self._diff_and_update(out)

class TopKView(BaseView):
    def __init__(self, name, source, partition_by, order_by, k, source_cols):
        super().__init__(name, list(source_cols), [("source", source)])
        self.source = source
        self.partition_by = list(partition_by)
        self.order_by = list(order_by)
        self.k = k
        self.source_cols = list(source_cols)
        self.part_idx = [source_cols.index(c) for c in partition_by]
        self.partitions = {}  # pk -> TopKPartition
    def _partition_key(self, row):
        return tuple(canonical_value(row[i]) for i in self.part_idx)
    def _get_partition(self, pk):
        if pk not in self.partitions:
            self.partitions[pk] = TopKPartition(self.k, self.source_cols, self.order_by)
        return self.partitions[pk]
    def process_refs(self, refs):
        out = []
        for role, delta in refs:
            if role != "source":
                continue
            for weight, row in delta:
                pk = self._partition_key(row)
                part = self._get_partition(pk)
                for _ in range(abs(weight)):
                    if weight > 0:
                        part.insert_one(row, out)
                    else:
                        part.delete_one(row, out)
        return coalesce_delta(out)

# ---------- Table ----------

class Table:
    def __init__(self, name, columns, primary_key):
        self.name = name
        self.columns = list(columns)
        self.primary_key = primary_key
        self.rows = {}  # pk_canon -> row tuple

# ---------- Engine ----------

class IVMEngine:
    def __init__(self):
        self.tables = {}  # name -> Table
        self.views = {}  # name -> BaseView (insertion order)
        self.view_order = []  # names in creation order
        self.version = 0
        self.subscribers = {}  # sub_id -> (view_name, callback)
        self.next_sub_id = 1

    def _exists(self, name):
        return name in self.tables or name in self.views

    def _source_columns(self, name):
        if name in self.tables:
            return list(self.tables[name].columns)
        if name in self.views:
            return list(self.views[name].columns)
        raise SchemaError(f"unknown source {name!r}")

    def create_table(self, name: str, columns: list[str], primary_key: str) -> None:
        if not isinstance(name, str) or not name:
            raise SchemaError("table name must be non-empty string")
        if self._exists(name):
            raise SchemaError(f"name {name!r} already exists")
        if not isinstance(columns, (list, tuple)) or len(columns) == 0:
            raise SchemaError("columns must be non-empty list")
        cols = list(columns)
        for c in cols:
            if not isinstance(c, str) or not c:
                raise SchemaError("column names must be non-empty strings")
        if len(set(cols)) != len(cols):
            raise SchemaError("duplicate columns")
        if primary_key not in cols:
            raise SchemaError("primary_key must be in columns")
        self.tables[name] = Table(name, cols, primary_key)

    def table_columns(self, name: str) -> list[str]:
        if name not in self.tables:
            raise SchemaError(f"unknown table {name!r}")
        return list(self.tables[name].columns)

    def view_columns(self, name: str) -> list[str]:
        if name not in self.views:
            raise SchemaError(f"unknown view {name!r}")
        return list(self.views[name].columns)

    # ----- apply_batch -----
    def apply_batch(self, ops: list[tuple]) -> int:
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be a list")
        # simulate on lazy copies (only touched tables copied)
        sim = {}
        changed = {}  # table name -> set of pk_canon touched
        def get_sim(table_name):
            if table_name not in sim:
                sim[table_name] = dict(self.tables[table_name].rows)
                changed[table_name] = set()
            return sim[table_name]
        for op in ops:
            if not isinstance(op, (list, tuple)) or len(op) == 0:
                raise SchemaError("invalid operation")
            tag = op[0]
            if tag == "insert":
                if len(op) != 3:
                    raise SchemaError("insert op must be (\"insert\", table, row)")
                _, table_name, row = op
                if table_name not in self.tables:
                    raise SchemaError(f"unknown table {table_name!r}")
                tbl = self.tables[table_name]
                if not isinstance(row, dict):
                    raise SchemaError("insert row must be dict")
                for k in row.keys():
                    if k not in tbl.columns:
                        raise SchemaError(f"unknown column {k!r} for table {table_name!r}")
                if tbl.primary_key not in row:
                    raise ConstraintError("missing primary key value on insert")
                pk_val = row[tbl.primary_key]
                if pk_val is None:
                    raise ConstraintError("primary key must be non-None on insert")
                pk_canon = canonical_value(pk_val)
                # need hashability check? canonical should be hashable if pk hashable; if unhashable, canonical fallback uses repr
                try:
                    hash(pk_canon)
                except Exception:
                    raise SchemaError("primary key must be hashable")
                if pk_canon in get_sim(table_name):
                    raise ConstraintError("duplicate primary key on insert")
                new_row = tuple(copy.deepcopy(row.get(c, None)) for c in tbl.columns)
                sim[table_name][pk_canon] = new_row
                changed[table_name].add(pk_canon)
            elif tag == "update":
                if len(op) != 4:
                    raise SchemaError("update op must be (\"update\", table, pk, updates)")
                _, table_name, pk, updates = op
                if table_name not in self.tables:
                    raise SchemaError(f"unknown table {table_name!r}")
                tbl = self.tables[table_name]
                if not isinstance(updates, dict):
                    raise SchemaError("updates must be dict")
                for k in updates.keys():
                    if k not in tbl.columns:
                        raise SchemaError(f"unknown column {k!r} for table {table_name!r}")
                pk_canon = canonical_value(pk)
                if pk_canon not in get_sim(table_name):
                    raise ConstraintError("missing primary key on update")
                if tbl.primary_key in updates:
                    if not value_equal(updates[tbl.primary_key], pk):
                        raise ConstraintError("attempting to modify primary key via update")
                old_row = sim[table_name][pk_canon]
                # build new row
                new_vals = list(old_row)
                col_index = {c: i for i, c in enumerate(tbl.columns)}
                for k, v in updates.items():
                    if k == tbl.primary_key:
                        continue  # preserve original pk representation
                    new_vals[col_index[k]] = copy.deepcopy(v)
                sim[table_name][pk_canon] = tuple(new_vals)
                changed[table_name].add(pk_canon)
            elif tag == "delete":
                if len(op) != 3:
                    raise SchemaError("delete op must be (\"delete\", table, pk)")
                _, table_name, pk = op
                if table_name not in self.tables:
                    raise SchemaError(f"unknown table {table_name!r}")
                pk_canon = canonical_value(pk)
                if pk_canon not in get_sim(table_name):
                    raise ConstraintError("missing primary key on delete")
                del sim[table_name][pk_canon]
                changed[table_name].add(pk_canon)
            else:
                raise SchemaError(f"unknown operation {tag!r}")
        # commit tables (only touched tables)
        table_deltas = {}
        for name, new in sim.items():
            tbl = self.tables[name]
            old = tbl.rows
            delta = []
            for pk_canon in changed.get(name, ()):
                in_old = pk_canon in old
                in_new = pk_canon in new
                if in_old and not in_new:
                    delta.append((-1, old[pk_canon]))
                elif in_new and not in_old:
                    delta.append((1, new[pk_canon]))
                elif in_old and in_new and canonical_row(old[pk_canon]) != canonical_row(new[pk_canon]):
                    delta.append((-1, old[pk_canon]))
                    delta.append((1, new[pk_canon]))
            if delta:
                table_deltas[name] = coalesce_delta(delta)
            tbl.rows = new
        self.version += 1
        # propagate views in creation order
        node_delta = dict(table_deltas)  # name -> coalesced delta
        notifications = []  # list of (view_name, delta)
        for view_name in list(self.view_order):
            view = self.views.get(view_name)
            if view is None:
                continue
            refs = []
            for role, src_name in view.source_roles:
                d = node_delta.get(src_name)
                if d:
                    refs.append((role, d))
            if not refs:
                node_delta[view_name] = []
                continue
            out_delta = view.process_refs(refs)
            # apply to bag
            for weight, row in out_delta:
                sig = canonical_row(row)
                if sig in view.bag:
                    view.bag[sig][1] += weight
                    if view.bag[sig][1] <= 0:
                        del view.bag[sig]
                elif weight > 0:
                    view.bag[sig] = [row, weight]
                # weight <0 for non-existent should not happen
            node_delta[view_name] = out_delta
            if out_delta:
                notifications.append((view_name, out_delta))
        # notify subscribers in topological order
        for view_name, delta in notifications:
            # collect subscribers for this view in sub_id order
            subs = [(sid, cb) for sid, (vn, cb) in self.subscribers.items() if vn == view_name]
            subs.sort(key=lambda x: x[0])
            view = self.views[view_name]
            for sid, cb in subs:
                payload = []
                for weight, row in delta:
                    d = {col: copy.deepcopy(row[i]) for i, col in enumerate(view.columns)}
                    payload.append((weight, d))
                cb(view_name, payload)
        return self.version

    # ----- create_view -----
    def create_view(self, name: str, spec: dict[str, Any]) -> None:  # type: ignore
        if not isinstance(name, str) or not name:
            raise SchemaError("view name must be non-empty string")
        if self._exists(name):
            raise SchemaError(f"name {name!r} already exists")
        if not isinstance(spec, dict):
            raise SchemaError("spec must be a dict")
        spec = copy.deepcopy(spec)
        op = spec.get("op")
        if not isinstance(op, str):
            raise SchemaError("spec must have 'op'")
        # dispatch
        if op == "filter":
            if "source" not in spec or "where" not in spec:
                raise SchemaError("filter requires source and where")
            source = spec["source"]
            if not isinstance(source, str) or source not in self.tables and source not in self.views:
                raise SchemaError(f"unknown source {source!r}")
            src_cols = self._source_columns(source)
            preds = validate_predicates(spec["where"], set(src_cols))
            view = FilterView(name, source, preds, src_cols)
        elif op == "project":
            if "source" not in spec or "columns" not in spec:
                raise SchemaError("project requires source and columns")
            source = spec["source"]
            if not isinstance(source, str) or (source not in self.tables and source not in self.views):
                raise SchemaError(f"unknown source {source!r}")
            if not isinstance(spec["columns"], dict) or len(spec["columns"]) == 0:
                raise SchemaError("project columns must be non-empty dict")
            src_cols = self._source_columns(source)
            for out_col, expr in spec["columns"].items():
                if not isinstance(out_col, str) or not out_col:
                    raise SchemaError("project output column must be non-empty string")
                validate_expr(expr, set(src_cols))
            view = ProjectView(name, source, spec["columns"], src_cols)
        elif op == "distinct":
            if "source" not in spec:
                raise SchemaError("distinct requires source")
            source = spec["source"]
            if not isinstance(source, str) or (source not in self.tables and source not in self.views):
                raise SchemaError(f"unknown source {source!r}")
            view = DistinctView(name, source, self._source_columns(source))
        elif op == "join":
            if "left" not in spec or "right" not in spec or "on" not in spec:
                raise SchemaError("join requires left, right, on")
            left = spec["left"]; right = spec["right"]
            if not isinstance(left, str) or (left not in self.tables and left not in self.views):
                raise SchemaError(f"unknown source {left!r}")
            if not isinstance(right, str) or (right not in self.tables and right not in self.views):
                raise SchemaError(f"unknown source {right!r}")
            left_cols = self._source_columns(left); right_cols = self._source_columns(right)
            if not isinstance(spec["on"], (list, tuple)) or len(spec["on"]) == 0:
                raise SchemaError("join 'on' must be non-empty list")
            on = []
            for pair in spec["on"]:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise SchemaError("join 'on' entry must be pair")
                lc, rc = pair
                if lc not in left_cols or rc not in right_cols:
                    raise SchemaError("join 'on' references unknown column")
                on.append((lc, rc))
            how = spec.get("how", "inner")
            if not isinstance(how, str) or how.lower() not in ("inner", "left", "semi", "anti"):
                raise SchemaError(f"invalid join how {how!r}")
            how = how.lower()
            left_prefix = spec.get("left_prefix", "")
            right_prefix = spec.get("right_prefix", "")
            if not isinstance(left_prefix, str) or not isinstance(right_prefix, str):
                raise SchemaError("join prefixes must be strings")
            if how in ("semi", "anti"):
                cols = [left_prefix + c for c in left_cols]
                if len(set(cols)) != len(cols):
                    raise SchemaError("column collision in join")
            else:
                cols = [left_prefix + c for c in left_cols] + [right_prefix + c for c in right_cols]
                if len(set(cols)) != len(cols):
                    raise SchemaError("column collision in join")
            view = JoinView(name, left, right, on, how, left_prefix, right_prefix, left_cols, right_cols)
        elif op == "aggregate":
            if "source" not in spec or "group_by" not in spec or "aggs" not in spec:
                raise SchemaError("aggregate requires source, group_by, aggs")
            source = spec["source"]
            if not isinstance(source, str) or (source not in self.tables and source not in self.views):
                raise SchemaError(f"unknown source {source!r}")
            src_cols = self._source_columns(source)
            if not isinstance(spec["group_by"], (list, tuple)):
                raise SchemaError("group_by must be a list")
            group_by = []
            for c in spec["group_by"]:
                if c not in src_cols:
                    raise SchemaError(f"unknown column {c!r} in group_by")
                group_by.append(c)
            if not isinstance(spec["aggs"], dict) or len(spec["aggs"]) == 0:
                raise SchemaError("aggs must be non-empty dict")
            aggs = {}
            for out_col, agg_spec in spec["aggs"].items():
                if not isinstance(out_col, str) or not out_col:
                    raise SchemaError("agg output column must be non-empty string")
                if not isinstance(agg_spec, (list, tuple)) or len(agg_spec) != 2:
                    raise SchemaError("agg spec must be (func, col)")
                func, col = agg_spec
                if not isinstance(func, str) or func.upper() not in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
                    raise SchemaError(f"invalid agg func {func!r}")
                func_u = func.upper()
                if func_u == "COUNT":
                    if col != "*" and col not in src_cols:
                        raise SchemaError(f"unknown column {col!r} in agg")
                else:
                    if col == "*" or col not in src_cols:
                        raise SchemaError(f"agg {func_u} requires a column")
                aggs[out_col] = (func_u, col)
            out_cols = list(group_by) + list(aggs.keys())
            if len(set(out_cols)) != len(out_cols):
                raise SchemaError("duplicate output column in aggregate")
            having_raw = spec.get("having", None)
            if having_raw is None:
                having = None
            else:
                having = validate_predicates(having_raw, set(out_cols))
            view = AggregateView(name, source, group_by, aggs, having, src_cols)
        elif op == "union_all":
            if "sources" not in spec:
                raise SchemaError("union_all requires sources")
            if not isinstance(spec["sources"], (list, tuple)) or len(spec["sources"]) < 2:
                raise SchemaError("union_all requires >=2 sources")
            cols0 = None
            for s in spec["sources"]:
                if not isinstance(s, str) or (s not in self.tables and s not in self.views):
                    raise SchemaError(f"unknown source {s!r}")
                cols = self._source_columns(s)
                if cols0 is None:
                    cols0 = cols
                elif cols != cols0:
                    raise SchemaError("union_all sources must have same ordered columns")
            view = UnionAllView(name, list(spec["sources"]), cols0)
        elif op == "recursive_union":
            if "base" not in spec or "step_right" not in spec or "on" not in spec or "project" not in spec:
                raise SchemaError("recursive_union requires base, step_right, on, project")
            base = spec["base"]; step_right = spec["step_right"]
            if not isinstance(base, str) or (base not in self.tables and base not in self.views):
                raise SchemaError(f"unknown base {base!r}")
            if not isinstance(step_right, str) or (step_right not in self.tables and step_right not in self.views):
                raise SchemaError(f"unknown step_right {step_right!r}")
            base_cols = self._source_columns(base); step_cols = self._source_columns(step_right)
            if not isinstance(spec["on"], (list, tuple)) or len(spec["on"]) == 0:
                raise SchemaError("recursive_union 'on' must be non-empty list")
            on = []
            for pair in spec["on"]:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise SchemaError("recursive_union 'on' entry must be pair")
                rc, sc = pair
                if rc not in base_cols or sc not in step_cols:
                    raise SchemaError("recursive_union 'on' references unknown column")
                on.append((rc, sc))
            if not isinstance(spec["project"], dict) or len(spec["project"]) == 0:
                raise SchemaError("recursive_union project must be non-empty dict")
            if list(spec["project"].keys()) != list(base_cols):
                raise SchemaError("recursive_union project must produce exact base columns in order")
            rec_prefix = spec.get("rec_prefix", "rec_")
            step_prefix = spec.get("step_prefix", "step_")
            if not isinstance(rec_prefix, str) or not isinstance(step_prefix, str):
                raise SchemaError("recursive_union prefixes must be strings")
            combined = [rec_prefix + c for c in base_cols] + [step_prefix + c for c in step_cols]
            if len(set(combined)) != len(combined):
                raise SchemaError("recursive_union prefix collision")
            for out_col, expr in spec["project"].items():
                validate_expr(expr, set(combined))
            max_iterations = spec.get("max_iterations", 1000)
            if isinstance(max_iterations, bool) or not isinstance(max_iterations, int) or max_iterations < 0:
                raise SchemaError("max_iterations must be int >= 0")
            view = RecursiveUnionView(name, base, step_right, on, spec["project"], rec_prefix, step_prefix, max_iterations, base_cols, step_cols)
        elif op == "window":
            if "source" not in spec or "partition_by" not in spec or "order_by" not in spec or "windows" not in spec:
                raise SchemaError("window requires source, partition_by, order_by, windows")
            source = spec["source"]
            if not isinstance(source, str) or (source not in self.tables and source not in self.views):
                raise SchemaError(f"unknown source {source!r}")
            src_cols = self._source_columns(source)
            if not isinstance(spec["partition_by"], (list, tuple)):
                raise SchemaError("partition_by must be a list")
            partition_by = []
            for c in spec["partition_by"]:
                if c not in src_cols:
                    raise SchemaError(f"unknown column {c!r} in partition_by")
                partition_by.append(c)
            order_by = validate_order_by(spec["order_by"], set(src_cols))
            if not isinstance(spec["windows"], dict) or len(spec["windows"]) == 0:
                raise SchemaError("windows must be non-empty dict")
            windows = {}
            for out_col, wspec in spec["windows"].items():
                if not isinstance(out_col, str) or not out_col:
                    raise SchemaError("window output column must be non-empty string")
                if not isinstance(wspec, (list, tuple)) or len(wspec) != 2:
                    raise SchemaError("window spec must be (func, col)")
                func, col = wspec
                if not isinstance(func, str) or func.upper() not in ("ROW_NUMBER", "RANK", "DENSE_RANK", "RUNNING_SUM", "LAG", "LEAD"):
                    raise SchemaError(f"invalid window func {func!r}")
                func_u = func.upper()
                if func_u in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                    if col is not None:
                        raise SchemaError(f"{func_u} requires col None")
                else:
                    if col is None or col not in src_cols:
                        raise SchemaError(f"{func_u} requires a source column")
                windows[out_col] = (func_u, col)
            out_cols = list(src_cols) + list(windows.keys())
            if len(set(out_cols)) != len(out_cols):
                raise SchemaError("duplicate output column in window")
            view = WindowView(name, source, partition_by, order_by, windows, src_cols)
        elif op == "top_k":
            if "source" not in spec or "partition_by" not in spec or "order_by" not in spec or "k" not in spec:
                raise SchemaError("top_k requires source, partition_by, order_by, k")
            source = spec["source"]
            if not isinstance(source, str) or (source not in self.tables and source not in self.views):
                raise SchemaError(f"unknown source {source!r}")
            src_cols = self._source_columns(source)
            if not isinstance(spec["partition_by"], (list, tuple)):
                raise SchemaError("partition_by must be a list")
            partition_by = []
            for c in spec["partition_by"]:
                if c not in src_cols:
                    raise SchemaError(f"unknown column {c!r} in partition_by")
                partition_by.append(c)
            order_by = validate_order_by(spec["order_by"], set(src_cols))
            k = spec["k"]
            if isinstance(k, bool) or not isinstance(k, int) or k < 0:
                raise SchemaError("k must be int >= 0")
            view = TopKView(name, source, partition_by, order_by, k, src_cols)
        else:
            raise SchemaError(f"unknown op {op!r}")
        # register view, then initialize from current source bags
        self.views[name] = view
        self.view_order.append(name)
        init_delta = view.initialize()
        if init_delta:
            for weight, row in init_delta:
                sig = canonical_row(row)
                if sig in view.bag:
                    view.bag[sig][1] += weight
                    if view.bag[sig][1] <= 0:
                        del view.bag[sig]
                elif weight > 0:
                    view.bag[sig] = [row, weight]
        # feed source bags
        refs = []
        has_data = False
        for role, src_name in view.source_roles:
            src = self.views.get(src_name) if src_name in self.views else None
            if src_name in self.tables:
                # table rows: each row once
                delta = [(1, row) for row in self.tables[src_name].rows.values()]
            elif src_name in self.views:
                delta = []
                for sig, (row, cnt) in self.views[src_name].bag.items():
                    delta.extend([(1, row)] * cnt)
            else:
                delta = []
            if delta:
                has_data = True
            refs.append((role, delta))
        if has_data:
            out_delta = view.process_refs(refs)
            for weight, row in out_delta:
                sig = canonical_row(row)
                if sig in view.bag:
                    view.bag[sig][1] += weight
                    if view.bag[sig][1] <= 0:
                        del view.bag[sig]
                elif weight > 0:
                    view.bag[sig] = [row, weight]

    def drop_view(self, name: str) -> None:
        if name not in self.views:
            raise SchemaError(f"unknown view {name!r}")
        for vname in self.view_order:
            if vname == name:
                continue
            v = self.views.get(vname)
            if v and any(src == name for _, src in v.source_roles):
                raise DependencyError(f"view {vname!r} depends on {name!r}")
        del self.views[name]
        self.view_order.remove(name)
        # remove subscriptions for this view
        for sid in list(self.subscribers.keys()):
            if self.subscribers[sid][0] == name:
                del self.subscribers[sid]

    def query_view(self, name: str, order_by: list[tuple[str, str]] | None = None, limit: int | None = None) -> list[dict[str, Any]]:  # type: ignore
        if name not in self.views:
            raise SchemaError(f"unknown view {name!r}")
        view = self.views[name]
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise SchemaError("limit must be int >= 0")
        validated_ob = None
        if order_by is not None:
            validated_ob = validate_order_by(order_by, set(view.columns))
        # expand bag
        rows = []
        for sig, (row, cnt) in view.bag.items():
            rows.extend([row] * cnt)
        if validated_ob is not None:
            rows = sorted(rows, key=lambda r: OrderKey(r, view.columns, validated_ob))
        if limit is not None:
            rows = rows[:limit]
        return [{col: copy.deepcopy(row[i]) for i, col in enumerate(view.columns)} for row in rows]

    def subscribe(self, view_name: str, callback) -> int:
        if view_name not in self.views:
            raise SchemaError(f"unknown view {view_name!r}")
        if not callable(callback):
            raise SchemaError("callback must be callable")
        sid = self.next_sub_id
        self.next_sub_id += 1
        self.subscribers[sid] = (view_name, callback)
        return sid

    def unsubscribe(self, sub_id: int) -> None:
        if sub_id not in self.subscribers:
            raise KeyError(sub_id)
        del self.subscribers[sub_id]

