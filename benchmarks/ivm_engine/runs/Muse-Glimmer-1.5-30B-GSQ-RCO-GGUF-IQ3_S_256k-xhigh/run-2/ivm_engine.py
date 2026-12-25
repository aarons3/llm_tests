from __future__ import annotations
import copy
import heapq
import math
from bisect import bisect_left, insort
from collections import deque
from fractions import Fraction

class IVMError(Exception):
    pass
class SchemaError(IVMError):
    pass
class ConstraintError(IVMError):
    pass
class DependencyError(IVMError):
    pass

# ---------- canonical / equality ----------
def canon(v):
    if v is None:
        return ('N',)
    if isinstance(v, bool):
        return ('B', v)
    if type(v) is int:
        return ('Num', v)
    if type(v) is float:
        if math.isnan(v) or math.isinf(v):
            return ('NumInf', str(v))
        # integral floats unify with ints; -0.0 -> 0
        if v == int(v) and abs(v) < 9007199254740992:
            return ('Num', int(v))
        return ('Num', Fraction(v))
    if isinstance(v, str):
        return ('S', v)
    if isinstance(v, (int, float)):
        try:
            return ('Num', Fraction(v))
        except Exception:
            return ('NumOther', str(v))
    return ('Other', type(v).__name__, repr(v))

def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)

def value_sort_key(v):
    if isinstance(v, bool):
        return (0, int(v))
    if type(v) is int:
        return (1, v)
    if type(v) is float:
        if math.isnan(v) or math.isinf(v):
            return (1, str(v))
        if v == int(v) and abs(v) < 9007199254740992:
            return (1, int(v))
        return (1, Fraction(v))
    if isinstance(v, str):
        return (2, v)
    return (3, repr(v))

class RevVal:
    __slots__ = ('inner',)
    def __init__(self, inner):
        self.inner = inner
    def __lt__(self, other):
        if isinstance(other, RevVal):
            return self.inner > other.inner
        return NotImplemented
    def __le__(self, other):
        if isinstance(other, RevVal):
            return self.inner >= other.inner
        return NotImplemented
    def __gt__(self, other):
        if isinstance(other, RevVal):
            return self.inner < other.inner
        return NotImplemented
    def __ge__(self, other):
        if isinstance(other, RevVal):
            return self.inner <= other.inner
        return NotImplemented
    def __eq__(self, other):
        if isinstance(other, RevVal):
            return self.inner == other.inner
        return NotImplemented
    def __hash__(self):
        return hash(self.inner)

def make_sort_key_func(schema, order_by):
    # order_by: list of (col, dir_str_upper)
    idx = {c:i for i,c in enumerate(schema)}
    used = set()
    ob = []
    for col, d in order_by:
        ob.append((idx[col], d))
        used.add(col)
    tie_idx = [idx[c] for c in schema if c not in used]
    def sort_key(row):
        parts = []
        for i, d in ob:
            v = row[i]
            if v is None:
                if d == 'ASC':
                    parts.append((1, None))
                else:
                    parts.append((0, None))
            else:
                if d == 'ASC':
                    parts.append((0, value_sort_key(v)))
                else:
                    parts.append((1, RevVal(value_sort_key(v))))
        for i in tie_idx:
            v = row[i]
            if v is None:
                parts.append((1, None))
            else:
                parts.append((0, value_sort_key(v)))
        return tuple(parts)
    return sort_key

def sig_of(row):
    return tuple(canon(v) for v in row)

# ---------- predicates ----------
PRED_OPS = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}
def check_pred_op(op):
    if op not in PRED_OPS:
        raise SchemaError(f"invalid predicate operator {op!r}")
    return op

def check_in_val(val):
    if isinstance(val, (str, bytes)):
        raise SchemaError("IN value must be iterable collection")
    try:
        iter(val)
    except Exception:
        raise SchemaError("IN value must be iterable")
    return val

def pred_match(v, op, val):
    if op == "IS NULL":
        return v is None
    if op == "IS NOT NULL":
        return v is not None
    if v is None:
        return False
    if op == "IN":
        # val iterable validated earlier; materialize check
        for item in val:
            if canon(v) == canon(item):
                return True
        return False
    if val is None:
        return False
    if op == "=":
        return canon(v) == canon(val)
    if op == "!=":
        return canon(v) != canon(val)
    # comparisons
    if is_num(v) and is_num(val):
        if op == "<": return v < val
        if op == "<=": return v <= val
        if op == ">": return v > val
        if op == ">=": return v >= val
    if isinstance(v, str) and isinstance(val, str):
        if op == "<": return v < val
        if op == "<=": return v <= val
        if op == ">": return v > val
        if op == ">=": return v >= val
    if isinstance(v, bool) and isinstance(val, bool):
        if op == "<": return int(v) < int(val)
        if op == "<=": return int(v) <= int(val)
        if op == ">": return int(v) > int(val)
        if op == ">=": return int(v) >= int(val)
    return False

def validate_where(where, schema):
    if not isinstance(where, (list, tuple)):
        raise SchemaError("where must be a list")
    schema_set = set(schema)
    out = []
    for entry in where:
        if not isinstance(entry, (list, tuple)) or len(entry) not in (2, 3):
            raise SchemaError("where entry must be (col, op, val)")
        if len(entry) == 2:
            col, op = entry
            val = None
            if op not in ("IS NULL", "IS NOT NULL"):
                raise SchemaError("where entry must be (col, op, val)")
        else:
            col, op, val = entry
        if col not in schema_set:
            raise SchemaError(f"unknown column {col!r} in where")
        check_pred_op(op)
        if op == "IN":
            check_in_val(val)
        out.append((col, op, val))
    return out

def eval_where(row, schema, where_valid):
    # where_valid list of (col, op, val); row tuple, schema list
    idx = {c:i for i,c in enumerate(schema)}
    for col, op, val in where_valid:
        if not pred_match(row[idx[col]], op, val):
            return False
    return True

# ---------- expressions ----------
def validate_expr(expr, allowed):
    if isinstance(expr, str):
        if expr not in allowed:
            raise SchemaError(f"unknown column {expr!r} in expression")
        return
    if isinstance(expr, (tuple, list)):
        if len(expr) == 0:
            raise SchemaError("empty expression")
        op = expr[0]
        if not isinstance(op, str):
            raise SchemaError("invalid expression")
        if op == "col":
            if len(expr) != 2:
                raise SchemaError("col expression must have 2 elements")
            if expr[1] not in allowed:
                raise SchemaError(f"unknown column {expr[1]!r} in expression")
            return
        if op == "lit":
            if len(expr) != 2:
                raise SchemaError("lit expression must have 2 elements")
            return
        if op in ("add", "sub", "mul", "div"):
            if len(expr) != 3:
                raise SchemaError(f"{op} expression must have 3 elements")
            validate_expr(expr[1], allowed)
            validate_expr(expr[2], allowed)
            return
        if op == "coalesce":
            if len(expr) < 2:
                raise SchemaError("coalesce needs at least 1 argument")
            for sub in expr[1:]:
                validate_expr(sub, allowed)
            return
        raise SchemaError(f"unknown expression operator {op!r}")
    raise SchemaError(f"invalid expression {expr!r}")

def eval_expr(expr, row_dict):
    if isinstance(expr, str):
        return row_dict.get(expr)
    # tuple/list
    op = expr[0]
    if op == "col":
        return row_dict.get(expr[1])
    if op == "lit":
        return copy.deepcopy(expr[1])
    if op in ("add", "sub", "mul", "div"):
        a = eval_expr(expr[1], row_dict)
        b = eval_expr(expr[2], row_dict)
        if a is None or b is None:
            return None
        if not is_num(a) or not is_num(b):
            return None
        if op == "add": return a + b
        if op == "sub": return a - b
        if op == "mul": return a * b
        if op == "div":
            if b == 0:
                return None
            return float(a) / float(b)
    if op == "coalesce":
        for sub in expr[1:]:
            v = eval_expr(sub, row_dict)
            if v is not None:
                return v
        return None
    raise SchemaError(f"unknown expression operator {op!r}")

def validate_order_by(ob, schema):
    if not isinstance(ob, (list, tuple)) or len(ob) == 0:
        raise SchemaError("order_by must be non-empty list")
    schema_set = set(schema)
    out = []
    for entry in ob:
        if not isinstance(entry, (list, tuple)) or len(entry) != 2:
            raise SchemaError("order_by entry must be (col, direction)")
        col, d = entry
        if col not in schema_set:
            raise SchemaError(f"unknown column {col!r} in order_by")
        if not isinstance(d, str) or d.upper() not in ("ASC", "DESC"):
            raise SchemaError(f"invalid direction {d!r}")
        out.append((col, d.upper()))
    return out

def validate_partition_by(pb, schema):
    if not isinstance(pb, (list, tuple)):
        raise SchemaError("partition_by must be a list")
    schema_set = set(schema)
    for c in pb:
        if c not in schema_set:
            raise SchemaError(f"unknown column {c!r} in partition_by")
    return list(pb)

# ---------- Table ----------
class _Table:
    __slots__ = ('name','columns','primary_key','rows')
    def __init__(self, name, columns, primary_key):
        self.name = name
        self.columns = list(columns)
        self.primary_key = primary_key
        self.rows = {}  # pk canon -> row tuple

# ---------- View Node ----------
class ViewNode:
    def __init__(self, name, spec, output_columns, sources_occ):
        self.name = name
        self.spec = copy.deepcopy(spec)
        self.op = spec.get("op")
        self.output_columns = list(output_columns)
        self.sources_occ = list(sources_occ)  # in processing order
        self.bag = {}  # sig -> [count, row]
        self.state = {}
        # op-specific parsed data stored in self.parsed
        self.parsed = {}
        self._next_inst = 1

    def apply_output(self, sig, row, w, out_delta):
        if w == 0:
            return
        # update bag
        entry = self.bag.get(sig)
        if entry is None:
            if w < 0:
                # should not happen, but guard: create negative? clamp
                # treat as error internal
                self.bag[sig] = [w, row]
            else:
                self.bag[sig] = [w, row]
        else:
            entry[0] += w
            if entry[0] == 0:
                del self.bag[sig]
            # keep representative row
        # out_delta accumulate
        ent = out_delta.get(sig)
        if ent is None:
            if w != 0:
                out_delta[sig] = [w, row]
        else:
            ent[0] += w
            if ent[0] == 0:
                del out_delta[sig]
            # keep first row representative

    # ---------- dispatch ----------
    def process(self, occ_deltas):
        # occ_deltas: list of delta dicts aligned with sources_occ
        out_delta = {}
        op = self.op
        if op == "filter":
            self._proc_filter(occ_deltas[0], out_delta)
        elif op == "project":
            self._proc_project(occ_deltas[0], out_delta)
        elif op == "distinct":
            self._proc_distinct(occ_deltas[0], out_delta)
        elif op == "join":
            # first left, then right
            if len(occ_deltas) >= 1:
                self._join_left(occ_deltas[0], out_delta)
            if len(occ_deltas) >= 2:
                self._join_right(occ_deltas[1], out_delta)
        elif op == "aggregate":
            self._proc_aggregate(occ_deltas[0], out_delta)
        elif op == "union_all":
            for d in occ_deltas:
                for sig, (w, row) in d.items():
                    if w != 0:
                        self.apply_output(sig, row, w, out_delta)
        elif op == "recursive_union":
            # base then step
            if len(occ_deltas) >= 1:
                self._rec_base_delta(occ_deltas[0], out_delta)
            if len(occ_deltas) >= 2:
                self._rec_step_delta(occ_deltas[1], out_delta)
        elif op == "window":
            self._proc_window(occ_deltas[0], out_delta)
        elif op == "top_k":
            self._proc_topk(occ_deltas[0], out_delta)
        else:
            raise SchemaError(f"unknown op {op!r}")
        return out_delta

    # filter
    def _proc_filter(self, delta, out_delta):
        schema = self.parsed['source_schema']
        where = self.parsed['where']
        for sig, (w, row) in delta.items():
            if w == 0: continue
            if eval_where(row, schema, where):
                self.apply_output(sig, row, w, out_delta)

    # project
    def _proc_project(self, delta, out_delta):
        schema = self.parsed['source_schema']
        cols_spec = self.parsed['columns']  # dict out->expr in order
        out_cols = self.output_columns
        for sig, (w, row) in delta.items():
            if w == 0: continue
            row_dict = dict(zip(schema, row))
            out_row = tuple(eval_expr(expr, row_dict) for expr in cols_spec.values())
            out_sig = sig_of(out_row)
            self.apply_output(out_sig, out_row, w, out_delta)

    # distinct
    def _proc_distinct(self, delta, out_delta):
        src_counts = self.state.setdefault('src_counts', {})
        for sig, (w, row) in delta.items():
            if w == 0: continue
            old = src_counts.get(sig, 0)
            new = old + w
            if new == 0:
                src_counts.pop(sig, None)
            else:
                src_counts[sig] = new
            if old == 0 and new > 0:
                self.apply_output(sig, row, 1, out_delta)
            elif old > 0 and new == 0:
                self.apply_output(sig, row, -1, out_delta)

    # ---------- join ----------
    def _join_key(self, row, col_idx_list):
        vals = []
        for i in col_idx_list:
            v = row[i]
            if v is None:
                return None
            vals.append(canon(v))
        return tuple(vals)

    def _join_left(self, delta, out_delta):
        how = self.parsed['how']
        left_idx = self.parsed['left_on_idx']
        right_by_key = self.state.setdefault('right_by_key', {})
        left_bag = self.state.setdefault('left_bag', {})
        left_by_key = self.state.setdefault('left_by_key', {})
        right_cols_len = self.parsed['right_cols_len']
        for sig, (w, row) in delta.items():
            if w == 0: continue
            key = self._join_key(row, left_idx)
            matching = right_by_key.get(key, {}) if key is not None else {}
            # snapshot matching list (copy items)
            matching_items = list(matching.items()) if matching else []
            if how == "inner":
                for r_sig, (r_cnt, r_row) in matching_items:
                    out_row = row + r_row
                    self.apply_output(sig_of(out_row), out_row, w * r_cnt, out_delta)
            elif how == "left":
                if not matching_items:
                    out_row = row + (None,) * right_cols_len
                    self.apply_output(sig_of(out_row), out_row, w, out_delta)
                else:
                    for r_sig, (r_cnt, r_row) in matching_items:
                        out_row = row + r_row
                        self.apply_output(sig_of(out_row), out_row, w * r_cnt, out_delta)
            elif how == "semi":
                if matching_items:
                    self.apply_output(sig, row, w, out_delta)
            elif how == "anti":
                if not matching_items:
                    self.apply_output(sig, row, w, out_delta)
            # update left_bag / left_by_key
            entry = left_bag.get(sig)
            if entry is None:
                left_bag[sig] = [w, row]
                new_cnt = w
            else:
                entry[0] += w
                new_cnt = entry[0]
                if new_cnt == 0:
                    del left_bag[sig]
            if key is not None:
                if new_cnt > 0:
                    if key not in left_by_key:
                        left_by_key[key] = {}
                    left_by_key[key][sig] = [new_cnt, row]
                else:
                    # remove
                    d = left_by_key.get(key)
                    if d and sig in d:
                        del d[sig]
                        if not d:
                            del left_by_key[key]
            # if key None, no index

    def _join_right(self, delta, out_delta):
        how = self.parsed['how']
        right_idx = self.parsed['right_on_idx']
        right_bag = self.state.setdefault('right_bag', {})
        right_by_key = self.state.setdefault('right_by_key', {})
        left_by_key = self.state.setdefault('left_by_key', {})
        right_cols_len = self.parsed['right_cols_len']
        for sig, (w, row) in delta.items():
            if w == 0: continue
            key = self._join_key(row, right_idx)
            before_present = False
            if key is not None:
                d = right_by_key.get(key)
                before_present = bool(d)
            matching_left_items = []
            if key is not None:
                d = left_by_key.get(key)
                if d:
                    matching_left_items = list(d.items())
            # pair outputs for inner/left
            if how in ("inner", "left"):
                for l_sig, (l_cnt, l_row) in matching_left_items:
                    out_row = l_row + row
                    self.apply_output(sig_of(out_row), out_row, w * l_cnt, out_delta)
            # update right_bag / right_by_key
            entry = right_bag.get(sig)
            if entry is None:
                right_bag[sig] = [w, row]
                new_cnt = w
            else:
                entry[0] += w
                new_cnt = entry[0]
                if new_cnt == 0:
                    del right_bag[sig]
            if key is not None:
                if new_cnt > 0:
                    if key not in right_by_key:
                        right_by_key[key] = {}
                    right_by_key[key][sig] = [new_cnt, row]
                else:
                    d = right_by_key.get(key)
                    if d and sig in d:
                        del d[sig]
                        if not d:
                            del right_by_key[key]
            after_present = False
            if key is not None:
                after_present = bool(right_by_key.get(key))
            if how in ("left", "semi", "anti") and before_present != after_present:
                for l_sig, (l_cnt, l_row) in matching_left_items:
                    if how == "left":
                        if after_present:
                            # remove padded
                            padded = l_row + (None,) * right_cols_len
                            self.apply_output(sig_of(padded), padded, -l_cnt, out_delta)
                        else:
                            padded = l_row + (None,) * right_cols_len
                            self.apply_output(sig_of(padded), padded, l_cnt, out_delta)
                    elif how == "semi":
                        if after_present:
                            self.apply_output(l_sig, l_row, l_cnt, out_delta)
                        else:
                            self.apply_output(l_sig, l_row, -l_cnt, out_delta)
                    elif how == "anti":
                        if after_present:
                            self.apply_output(l_sig, l_row, -l_cnt, out_delta)
                        else:
                            self.apply_output(l_sig, l_row, l_cnt, out_delta)

    # ---------- aggregate ----------
    def _agg_init_group(self, rep):
        aggs = self.parsed['agg_list']  # list of dicts
        agg_states = []
        for a in aggs:
            func = a['func']
            if func == "COUNT" and a['col'] == "*":
                agg_states.append({})
            elif func == "COUNT":
                agg_states.append({'cnt': 0})
            elif func in ("SUM", "AVG"):
                agg_states.append({'total': 0, 'cnt': 0})
            elif func in ("MIN", "MAX"):
                agg_states.append({'counts': {}, 'sorted': []})  # sorted list of (sort_key, canon)
            else:
                agg_states.append({})
        return {'count': 0, 'rep': rep, 'agg_states': agg_states}

    def _agg_compute_output(self, group):
        # returns row or None if having fails
        aggs = self.parsed['agg_list']
        vals = []
        for a, st in zip(aggs, group['agg_states']):
            func = a['func']
            if func == "COUNT" and a['col'] == "*":
                vals.append(group['count'])
            elif func == "COUNT":
                vals.append(st.get('cnt', 0))
            elif func == "SUM":
                if st.get('cnt', 0) == 0:
                    vals.append(None)
                else:
                    vals.append(st['total'])
            elif func == "AVG":
                if st.get('cnt', 0) == 0:
                    vals.append(None)
                else:
                    vals.append(st['total'] / st['cnt'])
            elif func == "MIN":
                if not st['sorted']:
                    vals.append(None)
                else:
                    vals.append(st['counts'][st['sorted'][0][1]][1])
            elif func == "MAX":
                if not st['sorted']:
                    vals.append(None)
                else:
                    vals.append(st['counts'][st['sorted'][-1][1]][1])
            else:
                vals.append(None)
        row = tuple(group['rep']) + tuple(vals)
        having = self.parsed.get('having')
        if having:
            # having list of (col, op, val) where col is output col
            out_schema = self.output_columns
            if not eval_where(row, out_schema, having):
                return None
        return row

    def _agg_apply_to_group(self, group, row, w):
        group['count'] += w
        aggs = self.parsed['agg_list']
        for a, st in zip(aggs, group['agg_states']):
            func = a['func']
            if func == "COUNT" and a['col'] == "*":
                continue
            col_idx = a['col_idx']
            v = row[col_idx]
            if func == "COUNT":
                if v is not None:
                    st['cnt'] = st.get('cnt', 0) + w
            elif func in ("SUM", "AVG"):
                if v is not None and is_num(v):
                    st['total'] = st.get('total', 0) + w * v
                    st['cnt'] = st.get('cnt', 0) + w
                # non-numeric ignored
            elif func in ("MIN", "MAX"):
                if v is not None:
                    c = canon(v)
                    counts = st['counts']
                    old_cnt = counts.get(c, (0, None))[0]
                    new_cnt = old_cnt + w
                    if new_cnt == 0:
                        counts.pop(c, None)
                        # remove from sorted
                        sk = value_sort_key(v)
                        # find entry
                        idx = bisect_left(st['sorted'], (sk, c))
                        if idx < len(st['sorted']) and st['sorted'][idx] == (sk, c):
                            del st['sorted'][idx]
                        else:
                            # linear search fallback
                            for i, ent in enumerate(st['sorted']):
                                if ent[1] == c:
                                    del st['sorted'][i]
                                    break
                    else:
                        if old_cnt == 0:
                            counts[c] = [new_cnt, v]
                            insort(st['sorted'], (value_sort_key(v), c))
                        else:
                            counts[c][0] = new_cnt

    def _proc_aggregate(self, delta, out_delta):
        groups = self.state.setdefault('groups', {})
        group_by_idx = self.parsed['group_by_idx']
        is_global = len(group_by_idx) == 0
        for sig, (w, row) in delta.items():
            if w == 0: continue
            if is_global:
                key = ()
            else:
                key = tuple(canon(row[i]) for i in group_by_idx)
            group = groups.get(key)
            if group is None:
                # create
                if w <= 0:
                    # deleting from non-existent group - ignore
                    continue
                rep = tuple(row[i] for i in group_by_idx)
                group = self._agg_init_group(rep)
                groups[key] = group
                old_row = None
            else:
                old_row = self._agg_compute_output(group)
            self._agg_apply_to_group(group, row, w)
            if group['count'] == 0 and not is_global:
                # group disappears
                del groups[key]
                new_row = None
            else:
                new_row = self._agg_compute_output(group)
            if old_row is not None and new_row is not None and sig_of(old_row) == sig_of(new_row):
                continue
            if old_row is not None:
                self.apply_output(sig_of(old_row), old_row, -1, out_delta)
            if new_row is not None:
                self.apply_output(sig_of(new_row), new_row, 1, out_delta)

    # ---------- window ----------
    def _window_compute_outputs(self, sorted_list):
        # returns bag dict sig->[count,row]
        bag = {}
        order_idx = self.parsed['order_idx']
        windows = self.parsed['windows_list']  # list of (out_col, func, col_idx_or_None)
        # state for rank etc
        prev_order_key = None
        prev_rank = 0
        prev_dense = 0
        running = {}  # out_col -> [sum, cnt]
        for i, row in enumerate(sorted_list):
            vals = []
            order_key = tuple(canon(row[j]) for j in order_idx)
            is_peer = (i > 0 and order_key == prev_order_key)
            if i == 0:
                rank = 1; dense = 1
            else:
                if is_peer:
                    rank = prev_rank; dense = prev_dense
                else:
                    rank = i + 1; dense = prev_dense + 1
            for out_col, func, col_idx in windows:
                if func == "ROW_NUMBER":
                    vals.append(i + 1)
                elif func == "RANK":
                    vals.append(rank)
                elif func == "DENSE_RANK":
                    vals.append(dense)
                elif func == "RUNNING_SUM":
                    v = row[col_idx]
                    st = running.setdefault(out_col, [0, 0])
                    if v is not None and is_num(v):
                        st[0] += v; st[1] += 1
                    if st[1] == 0:
                        vals.append(None)
                    else:
                        vals.append(st[0])
                elif func == "LAG":
                    if i == 0:
                        vals.append(None)
                    else:
                        vals.append(sorted_list[i-1][col_idx])
                elif func == "LEAD":
                    if i == len(sorted_list) - 1:
                        vals.append(None)
                    else:
                        vals.append(sorted_list[i+1][col_idx])
                else:
                    vals.append(None)
            out_row = row + tuple(vals)
            s = sig_of(out_row)
            if s in bag:
                bag[s][0] += 1
            else:
                bag[s] = [1, out_row]
            prev_order_key = order_key
            prev_rank = rank
            prev_dense = dense
        return bag

    def _proc_window(self, delta, out_delta):
        partitions = self.state.setdefault('partitions', {})
        part_idx = self.parsed['part_idx']
        sort_key_func = self.parsed['sort_key_func']
        # group by partition
        grouped = {}
        for sig, (w, row) in delta.items():
            if w == 0: continue
            pk = tuple(canon(row[i]) for i in part_idx)
            grouped.setdefault(pk, []).append((w, row))
        for pk, items in grouped.items():
            old_list = partitions.get(pk, [])
            old_bag = self._window_compute_outputs(old_list) if old_list else {}
            new_list = list(old_list)
            for w, row in items:
                if w > 0:
                    for _ in range(w):
                        pos = bisect_left(new_list, sort_key_func(row), key=sort_key_func)
                        new_list.insert(pos, row)
                elif w < 0:
                    for _ in range(-w):
                        pos = bisect_left(new_list, sort_key_func(row), key=sort_key_func)
                        # verify: if pos out of range or sort key mismatch, linear search
                        if pos < len(new_list) and sig_of(new_list[pos]) == sig_of(row):
                            del new_list[pos]
                        else:
                            # find any occurrence with same sig
                            found = None
                            for ii, r in enumerate(new_list):
                                if sig_of(r) == sig_of(row):
                                    found = ii; break
                            if found is not None:
                                del new_list[found]
            if new_list:
                partitions[pk] = new_list
            else:
                partitions.pop(pk, None)
            new_bag = self._window_compute_outputs(new_list) if new_list else {}
            # diff
            keys = set(old_bag.keys()) | set(new_bag.keys())
            for s in keys:
                oc = old_bag.get(s, (0, None))[0]
                nc = new_bag.get(s, (0, None))[0]
                if oc != nc:
                    diff = nc - oc
                    rep_row = new_bag[s][1] if s in new_bag else old_bag[s][1]
                    self.apply_output(s, rep_row, diff, out_delta)

    # ---------- top_k ----------
    def _proc_topk(self, delta, out_delta):
        partitions = self.state.setdefault('partitions', {})
        part_idx = self.parsed['part_idx']
        sort_key_func = self.parsed['sort_key_func']
        k = self.parsed['k']
        grouped = {}
        for sig, (w, row) in delta.items():
            if w == 0: continue
            pk = tuple(canon(row[i]) for i in part_idx)
            grouped.setdefault(pk, []).append((w, row))
        for pk, items in grouped.items():
            st = partitions.get(pk)
            if st is None:
                st = {'heap': [], 'alive': set(), 'alive_by_sig': {}, 'instance_row': {}, 'top': {}}
                partitions[pk] = st
            # old top counts
            old_top_snapshot = dict(st['top'])
            old_counts = {}
            for inst_id, r in st['top'].items():
                s = sig_of(r)
                old_counts[s] = old_counts.get(s, 0) + 1
            for w, row in items:
                if w > 0:
                    for _ in range(w):
                        inst_id = self._next_inst; self._next_inst += 1
                        st['instance_row'][inst_id] = row
                        st['alive'].add(inst_id)
                        s = sig_of(row)
                        st['alive_by_sig'].setdefault(s, set()).add(inst_id)
                        heapq.heappush(st['heap'], (sort_key_func(row), inst_id))
                elif w < 0:
                    for _ in range(-w):
                        s = sig_of(row)
                        ids = st['alive_by_sig'].get(s)
                        if not ids:
                            continue
                        inst_id = ids.pop()
                        if not ids:
                            del st['alive_by_sig'][s]
                        st['alive'].discard(inst_id)
                        st['instance_row'].pop(inst_id, None)
                        # lazy heap entry remains
            # recompute top
            popped = []
            while len(popped) < k and st['heap']:
                key, inst_id = heapq.heappop(st['heap'])
                if inst_id not in st['alive']:
                    continue
                popped.append((key, inst_id))
            for key, inst_id in popped:
                heapq.heappush(st['heap'], (key, inst_id))
            new_top = {}
            for _, inst_id in popped:
                if inst_id in st['instance_row']:
                    new_top[inst_id] = st['instance_row'][inst_id]
            st['top'] = new_top
            new_counts = {}
            for r in new_top.values():
                s = sig_of(r)
                new_counts[s] = new_counts.get(s, 0) + 1
            keys = set(old_counts.keys()) | set(new_counts.keys())
            for s in keys:
                if old_counts.get(s, 0) != new_counts.get(s, 0):
                    diff = new_counts.get(s, 0) - old_counts.get(s, 0)
                    # representative row: find in new_top or old
                    rep = None
                    for r in new_top.values():
                        if sig_of(r) == s:
                            rep = r; break
                    if rep is None:
                        for r in old_top_snapshot.values():
                            if sig_of(r) == s:
                                rep = r; break
                        if rep is None:
                            for _, r in items:
                                if sig_of(r) == s:
                                    rep = r; break
                        if rep is None:
                            continue
                    self.apply_output(s, rep, diff, out_delta)

    # ---------- recursive_union ----------
    def _rec_key(self, row, idx_list):
        vals = []
        for i in idx_list:
            v = row[i]
            if v is None:
                return None
            vals.append(canon(v))
        return tuple(vals)

    def _rec_add_deriv(self, child_sig, source):
        d = self.state.setdefault('deriv', {})
        if child_sig not in d:
            d[child_sig] = set()
        if source in d[child_sig]:
            return
        d[child_sig].add(source)
        if source[0] != 'base':
            parent_sig, step_sig = source
            self.state.setdefault('children_by_parent', {}).setdefault(parent_sig, set()).add(child_sig)
            self.state.setdefault('children_by_step', {}).setdefault(step_sig, set()).add(child_sig)

    def _rec_r_add(self, sig, row, out_delta):
        # returns True if newly added
        R = self.state.setdefault('R', {})
        if sig in R:
            return False
        R[sig] = row
        # index by rec key
        key = self._rec_key(row, self.parsed['rec_on_idx'])
        if key is not None:
            self.state.setdefault('R_by_key', {}).setdefault(key, {})[sig] = row
        self.apply_output(sig, row, 1, out_delta)
        return True

    def _rec_r_remove(self, sig, out_delta):
        R = self.state.get('R', {})
        if sig not in R:
            return
        row = R.pop(sig)
        key = self._rec_key(row, self.parsed['rec_on_idx'])
        if key is not None:
            d = self.state.get('R_by_key', {}).get(key)
            if d and sig in d:
                del d[sig]
                if not d:
                    self.state['R_by_key'].pop(key, None)
        self.apply_output(sig, row, -1, out_delta)

    def _rec_derive(self, parent_row, step_row):
        # returns child row or None
        p = self.parsed
        for pi, si in zip(p['rec_on_idx'], p['step_on_idx']):
            pv = parent_row[pi]; sv = step_row[si]
            if pv is None or sv is None:
                return None
            if canon(pv) != canon(sv):
                return None
        combined = {}
        for c, v in zip(self.parsed['base_schema'], parent_row):
            combined[p['rec_prefix'] + c] = v
        for c, v in zip(self.parsed['step_schema'], step_row):
            combined[p['step_prefix'] + c] = v
        out_row = tuple(eval_expr(expr, combined) for expr in self.parsed['project_list'])
        return out_row

    def _rec_expand_parent(self, parent_row, queue, out_delta, counter):
        # expand parent against all steps (by key)
        key = self._rec_key(parent_row, self.parsed['rec_on_idx'])
        if key is None:
            return
        steps = list(self.state.get('step_by_key', {}).get(key, {}).items())
        for step_sig, step_row in steps:
            if counter[0] >= self.parsed['max_iterations']:
                return
            counter[0] += 1
            child_row = self._rec_derive(parent_row, step_row)
            if child_row is None:
                continue
            child_sig = sig_of(child_row)
            if child_sig in self.state.get('R', {}):
                self._rec_add_deriv(child_sig, (sig_of(parent_row), step_sig))
            else:
                self._rec_add_deriv(child_sig, (sig_of(parent_row), step_sig))
                self._rec_r_add(child_sig, child_row, out_delta)
                queue.append(child_row)

    def _rec_process_queue(self, queue, out_delta):
        counter = [0]
        while queue:
            parent_row = queue.popleft()
            if counter[0] >= self.parsed['max_iterations']:
                break
            self._rec_expand_parent(parent_row, queue, out_delta, counter)

    def _rec_add_base_distinct(self, sig, row, out_delta):
        base_distinct = self.state.setdefault('base_distinct', {})
        if sig in base_distinct:
            return
        base_distinct[sig] = row
        if sig in self.state.get('R', {}):
            self._rec_add_deriv(sig, ('base',))
            return
        self._rec_add_deriv(sig, ('base',))
        self._rec_r_add(sig, row, out_delta)
        queue = deque([row])
        self._rec_process_queue(queue, out_delta)

    def _rec_add_step_distinct(self, sig, row, out_delta):
        step_distinct = self.state.setdefault('step_distinct', {})
        if sig in step_distinct:
            return
        step_distinct[sig] = row
        key = self._rec_key(row, self.parsed['step_on_idx'])
        if key is not None:
            self.state.setdefault('step_by_key', {}).setdefault(key, {})[sig] = row
        # expand all current R parents against this step
        if key is None:
            return
        parents = list(self.state.get('R_by_key', {}).get(key, {}).items())
        queue = deque()
        counter = [0]
        for parent_sig, parent_row in parents:
            if counter[0] >= self.parsed['max_iterations']:
                break
            counter[0] += 1
            child_row = self._rec_derive(parent_row, row)
            if child_row is None:
                continue
            child_sig = sig_of(child_row)
            if child_sig in self.state.get('R', {}):
                self._rec_add_deriv(child_sig, (parent_sig, sig))
            else:
                self._rec_add_deriv(child_sig, (parent_sig, sig))
                self._rec_r_add(child_sig, child_row, out_delta)
                queue.append(child_row)
        self._rec_process_queue(queue, out_delta)

    def _rec_overdelete_rederive(self, affected, affected_rows, out_delta):
        if not affected:
            return
        # remove from R
        for sig in list(affected):
            if sig in self.state.get('R', {}):
                self._rec_r_remove(sig, out_delta)
        remaining = set(affected)
        queue = deque(list(affected))
        # To avoid infinite loop, track attempts: each pop either restores or stays.
        # Parent restoration pushes children, so progress guaranteed.
        while queue:
            cur = queue.popleft()
            if cur not in remaining:
                continue
            # check rederivable
            rederivable = False
            if cur in self.state.get('base_distinct', {}):
                rederivable = True
            else:
                for source in list(self.state.get('deriv', {}).get(cur, ())):
                    if source[0] == 'base':
                        if cur in self.state.get('base_distinct', {}):
                            rederivable = True; break
                    else:
                        parent_sig, step_sig = source
                        if parent_sig in self.state.get('R', {}) and step_sig in self.state.get('step_distinct', {}):
                            rederivable = True; break
            if rederivable:
                remaining.discard(cur)
                row = affected_rows[cur]
                # restore: add back without deriv change
                self.state.setdefault('R', {})[cur] = row
                key = self._rec_key(row, self.parsed['rec_on_idx'])
                if key is not None:
                    self.state.setdefault('R_by_key', {}).setdefault(key, {})[cur] = row
                self.apply_output(cur, row, 1, out_delta)
                for child in list(self.state.get('children_by_parent', {}).get(cur, ())):
                    if child in remaining:
                        queue.append(child)
            else:
                continue
        # permanent deletions prune
        for sig in remaining:
            sources = self.state.get('deriv', {}).pop(sig, set())
            for source in sources:
                if source[0] == 'base':
                    continue
                parent_sig, step_sig = source
                cbp = self.state.get('children_by_parent', {}).get(parent_sig)
                if cbp:
                    cbp.discard(sig)
                cbs = self.state.get('children_by_step', {}).get(step_sig)
                if cbs:
                    cbs.discard(sig)
            self.state.get('children_by_parent', {}).pop(sig, None)

    def _rec_delete_base_distinct(self, sig, row, out_delta):
        base_distinct = self.state.get('base_distinct', {})
        if sig not in base_distinct:
            return
        del base_distinct[sig]
        affected = set()
        affected_rows = {}
        queue = deque()
        if sig in self.state.get('R', {}):
            queue.append(sig)
        while queue:
            cur = queue.popleft()
            if cur in affected:
                continue
            affected.add(cur)
            affected_rows[cur] = self.state.get('R', {}).get(cur, row)
            for child in list(self.state.get('children_by_parent', {}).get(cur, ())):
                if child in self.state.get('R', {}) and child not in affected:
                    queue.append(child)
        self._rec_overdelete_rederive(affected, affected_rows, out_delta)

    def _rec_delete_step_distinct(self, sig, row, out_delta):
        step_distinct = self.state.get('step_distinct', {})
        if sig not in step_distinct:
            return
        del step_distinct[sig]
        key = self._rec_key(row, self.parsed['step_on_idx'])
        if key is not None:
            d = self.state.get('step_by_key', {}).get(key)
            if d and sig in d:
                del d[sig]
                if not d:
                    self.state.get('step_by_key', {}).pop(key, None)
        affected = set(); affected_rows = {}
        queue = deque()
        for child in list(self.state.get('children_by_step', {}).get(sig, ())):
            if child in self.state.get('R', {}):
                queue.append(child)
        while queue:
            cur = queue.popleft()
            if cur in affected:
                continue
            affected.add(cur)
            affected_rows[cur] = self.state.get('R', {}).get(cur, row)
            for child in list(self.state.get('children_by_parent', {}).get(cur, ())):
                if child in self.state.get('R', {}) and child not in affected:
                    queue.append(child)
        self._rec_overdelete_rederive(affected, affected_rows, out_delta)

    def _rec_base_delta(self, delta, out_delta):
        counts = self.state.setdefault('base_counts', {})
        for sig, (w, row) in sorted(delta.items(), key=lambda kv: 0 if kv[1][0] > 0 else 1):
            if w == 0: continue
            old = counts.get(sig, 0)
            new = old + w
            if new == 0:
                counts.pop(sig, None)
            else:
                counts[sig] = new
            if old == 0 and new > 0:
                self._rec_add_base_distinct(sig, row, out_delta)
            elif old > 0 and new == 0:
                self._rec_delete_base_distinct(sig, row, out_delta)
    def _rec_step_delta(self, delta, out_delta):
        counts = self.state.setdefault('step_counts', {})
        for sig, (w, row) in sorted(delta.items(), key=lambda kv: 0 if kv[1][0] > 0 else 1):
            if w == 0: continue
            old = counts.get(sig, 0)
            new = old + w
            if new == 0:
                counts.pop(sig, None)
            else:
                counts[sig] = new
            if old == 0 and new > 0:
                self._rec_add_step_distinct(sig, row, out_delta)
            elif old > 0 and new == 0:
                self._rec_delete_step_distinct(sig, row, out_delta)

    def init_state(self):
        # aggregate global initial bag
        if self.op == "aggregate" and len(self.parsed.get('group_by_idx', [])) == 0:
            groups = {}
            group = self._agg_init_group(())
            groups[()] = group
            self.state['groups'] = groups
            out_row = self._agg_compute_output(group)
            if out_row is not None:
                self.bag[sig_of(out_row)] = [1, out_row]
        # other ops empty state is fine

# ---------- Engine ----------
class IVMEngine:
    def __init__(self):
        self._tables = {}
        self._views = {}
        self._view_order = []
        self._version = 0
        self._subs = {}  # sub_id -> (view_name, callback)
        self._next_sub = 1

    # helpers
    def _schema_of(self, name):
        if name in self._tables:
            return list(self._tables[name].columns)
        if name in self._views:
            return list(self._views[name].output_columns)
        raise SchemaError(f"unknown table/view {name!r}")

    def _bag_delta_for_source(self, name):
        # returns dict sig -> (count, row)
        if name in self._tables:
            delta = {}
            for row in self._tables[name].rows.values():
                delta[sig_of(row)] = (1, row)
            return delta
        if name in self._views:
            return {s: (entry[0], entry[1]) for s, entry in self._views[name].bag.items()}
        raise SchemaError(f"unknown source {name!r}")

    def create_table(self, name: str, columns: list[str], primary_key: str) -> None:
        if not isinstance(name, str) or not name:
            raise SchemaError("invalid table name")
        if name in self._tables or name in self._views:
            raise SchemaError(f"duplicate table/view {name!r}")
        if not isinstance(columns, (list, tuple)) or len(columns) == 0:
            raise SchemaError("columns must be non-empty list")
        if len(set(columns)) != len(columns):
            raise SchemaError("duplicate columns")
        if not all(isinstance(c, str) and c for c in columns):
            raise SchemaError("invalid column name")
        if primary_key not in columns:
            raise SchemaError("primary_key must be in columns")
        self._tables[name] = _Table(name, list(columns), primary_key)

    def table_columns(self, name: str) -> list[str]:
        if name not in self._tables:
            raise SchemaError(f"unknown table {name!r}")
        return list(self._tables[name].columns)

    def view_columns(self, name: str) -> list[str]:
        if name not in self._views:
            raise SchemaError(f"unknown view {name!r}")
        return list(self._views[name].output_columns)

    def apply_batch(self, ops: list[tuple]) -> int:
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be a list")
        # simulate with overlay (only touched PKs) for O(delta) atomicity
        _DELETED = object()
        pending = {}  # table -> {pk_c: row or _DELETED}
        def _lookup(table, pk_c):
            p = pending.get(table)
            if p is not None and pk_c in p:
                v = p[pk_c]
                if v is _DELETED:
                    return None
                return v
            return self._tables[table].rows.get(pk_c)
        for op in ops:
            if not isinstance(op, (list, tuple)) or len(op) == 0:
                raise SchemaError("invalid operation")
            tag = op[0]
            if tag == "insert":
                if len(op) != 3:
                    raise SchemaError("insert must be (insert, table, row)")
                _, table, row = op
                if table not in self._tables:
                    raise SchemaError(f"unknown table {table!r}")
                tbl = self._tables[table]
                if not isinstance(row, dict):
                    raise SchemaError("insert row must be dict")
                for k in row.keys():
                    if k not in tbl.columns:
                        raise SchemaError(f"unknown column {k!r}")
                if tbl.primary_key not in row or row[tbl.primary_key] is None:
                    raise ConstraintError("missing or None primary key on insert")
                pk_val = row[tbl.primary_key]
                pk_c = canon(pk_val)
                if _lookup(table, pk_c) is not None:
                    raise ConstraintError("duplicate primary key")
                new_row = tuple(copy.deepcopy(row.get(c, None)) for c in tbl.columns)
                pending.setdefault(table, {})[pk_c] = new_row
            elif tag == "update":
                if len(op) != 4:
                    raise SchemaError("update must be (update, table, pk, updates)")
                _, table, pk, updates = op
                if table not in self._tables:
                    raise SchemaError(f"unknown table {table!r}")
                tbl = self._tables[table]
                if not isinstance(updates, dict):
                    raise SchemaError("updates must be dict")
                for k in updates.keys():
                    if k not in tbl.columns:
                        raise SchemaError(f"unknown column {k!r}")
                pk_c = canon(pk)
                _old = _lookup(table, pk_c)
                if _old is None:
                    raise ConstraintError("primary key not found on update")
                if tbl.primary_key in updates and canon(updates[tbl.primary_key]) != pk_c:
                    raise ConstraintError("cannot modify primary key")
                old_row = _old
                new_vals = list(old_row)
                for k, v in updates.items():
                    if k == tbl.primary_key:
                        continue  # canonically equal, keep old representative
                    idx = tbl.columns.index(k)
                    new_vals[idx] = copy.deepcopy(v)
                pending.setdefault(table, {})[pk_c] = tuple(new_vals)
            elif tag == "delete":
                if len(op) != 3:
                    raise SchemaError("delete must be (delete, table, pk)")
                _, table, pk = op
                if table not in self._tables:
                    raise SchemaError(f"unknown table {table!r}")
                pk_c = canon(pk)
                if _lookup(table, pk_c) is None:
                    raise ConstraintError("primary key not found on delete")
                pending.setdefault(table, {})[pk_c] = _DELETED
            else:
                raise SchemaError(f"unknown operation {tag!r}")
        # compute net deltas only for touched PKs
        table_deltas = {}
        for name, pend in pending.items():
            tbl = self._tables[name]
            delta = {}
            for pk_c, new_val in pend.items():
                old_row = tbl.rows.get(pk_c)
                new_row = None if new_val is _DELETED else new_val
                if old_row is not None and new_row is not None and sig_of(old_row) == sig_of(new_row):
                    continue
                if old_row is not None:
                    s = sig_of(old_row)
                    if s in delta:
                        delta[s][0] -= 1
                    else:
                        delta[s] = [-1, old_row]
                if new_row is not None:
                    s = sig_of(new_row)
                    if s in delta:
                        delta[s][0] += 1
                        delta[s][1] = new_row
                    else:
                        delta[s] = [1, new_row]
            delta = {s: (v[0], v[1]) for s, v in delta.items() if v[0] != 0}
            if delta:
                table_deltas[name] = delta
        # commit base tables (only touched PKs)
        for name, pend in pending.items():
            rows = self._tables[name].rows
            for pk_c, new_val in pend.items():
                if new_val is _DELETED:
                    rows.pop(pk_c, None)
                else:
                    rows[pk_c] = new_val
        self._version += 1
        new_version = self._version
        if not table_deltas:
            return new_version
        # propagate
        changed = dict(table_deltas)  # name -> delta dict sig->(w,row)
        notifications = []  # list of (view_name, out_delta dict)
        for view in self._view_order:
            occ_deltas = []
            has = False
            for src in view.sources_occ:
                if src in changed:
                    occ_deltas.append(changed[src])
                    has = True
                else:
                    occ_deltas.append({})
            if not has:
                continue
            out_delta = view.process(occ_deltas)
            # convert out_delta internal [w,row] to tuple format for changed
            if out_delta:
                conv = {s: (v[0], v[1]) for s, v in out_delta.items() if v[0] != 0}
                if conv:
                    changed[view.name] = conv
                    notifications.append((view.name, conv))
        # notify subscribers in topo order
        for view_name, delta in notifications:
            # build coalesced list sorted deterministically by repr
            pairs = []
            for sig, (w, row) in delta.items():
                if w == 0:
                    continue
                # find view schema
                v = self._views[view_name]
                d = {col: copy.deepcopy(val) for col, val in zip(v.output_columns, row)}
                pairs.append((w, d))
            if not pairs:
                continue
            # sort by repr of row values for determinism
            pairs.sort(key=lambda p: repr(sorted(p[1].items())))
            # collect subs for this view
            subs = [(sid, cb) for sid, (vn, cb) in list(self._subs.items()) if vn == view_name]
            for sid, cb in subs:
                # fresh copies per subscriber
                fresh = []
                for w, d in pairs:
                    fresh.append((w, copy.deepcopy(d)))
                cb(view_name, fresh)
        return new_version

    # ---------- create_view ----------
    def create_view(self, name: str, spec: dict[str, Any]) -> None:
        if not isinstance(name, str) or not name:
            raise SchemaError("invalid view name")
        if name in self._tables or name in self._views:
            raise SchemaError(f"duplicate table/view {name!r}")
        if not isinstance(spec, dict):
            raise SchemaError("spec must be dict")
        op = spec.get("op")
        if op not in ("filter","project","distinct","join","aggregate","union_all","recursive_union","window","top_k"):
            raise SchemaError(f"invalid op {op!r}")

        # helper to get source schema
        def src_schema(s):
            if not isinstance(s, str) or s not in self._tables and s not in self._views:
                raise SchemaError(f"unknown source {s!r}")
            return self._schema_of(s)

        output_columns = None
        sources_occ = []
        parsed = {}

        if op == "filter":
            if "source" not in spec or "where" not in spec:
                raise SchemaError("filter requires source and where")
            src = spec["source"]; schema = src_schema(src)
            where = validate_where(spec["where"], schema)
            output_columns = list(schema); sources_occ = [src]
            parsed = {'source_schema': schema, 'where': where}
        elif op == "project":
            if "source" not in spec or "columns" not in spec:
                raise SchemaError("project requires source and columns")
            src = spec["source"]; schema = src_schema(src)
            cols = spec["columns"]
            if not isinstance(cols, dict) or len(cols) == 0:
                raise SchemaError("project columns must be non-empty dict")
            allowed = set(schema)
            for out_col, expr in cols.items():
                if not isinstance(out_col, str) or not out_col:
                    raise SchemaError("invalid output column")
                validate_expr(expr, allowed)
            output_columns = list(cols.keys()); sources_occ = [src]
            parsed = {'source_schema': schema, 'columns': dict(cols)}
        elif op == "distinct":
            if "source" not in spec:
                raise SchemaError("distinct requires source")
            src = spec["source"]; schema = src_schema(src)
            output_columns = list(schema); sources_occ = [src]
            parsed = {'source_schema': schema}
        elif op == "join":
            if "left" not in spec or "right" not in spec or "on" not in spec:
                raise SchemaError("join requires left, right, on")
            left = spec["left"]; right = spec["right"]
            l_schema = src_schema(left); r_schema = src_schema(right)
            on = spec["on"]
            if not isinstance(on, (list, tuple)) or len(on) == 0:
                raise SchemaError("join on must be non-empty list")
            for pair in on:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise SchemaError("join on entry must be pair")
                if pair[0] not in l_schema or pair[1] not in r_schema:
                    raise SchemaError("join on column unknown")
            how = spec.get("how", "inner")
            if not isinstance(how, str) or how.lower() not in ("inner","left","semi","anti"):
                raise SchemaError(f"invalid how {how!r}")
            how = how.lower()
            lp = spec.get("left_prefix", "")
            rp = spec.get("right_prefix", "")
            if not isinstance(lp, str) or not isinstance(rp, str):
                raise SchemaError("prefix must be str")
            if how in ("inner","left"):
                output_columns = [lp+c for c in l_schema] + [rp+c for c in r_schema]
            else:
                output_columns = [lp+c for c in l_schema]
            if len(set(output_columns)) != len(output_columns):
                raise SchemaError("column collision in join")
            sources_occ = [left, right]
            parsed = {
                'how': how,
                'left_on_idx': [l_schema.index(c) for c,_ in on],
                'right_on_idx': [r_schema.index(c) for _,c in on],
                'right_cols_len': len(r_schema),
                'left_schema': l_schema, 'right_schema': r_schema,
            }
        elif op == "aggregate":
            if "source" not in spec or "aggs" not in spec:
                raise SchemaError("aggregate requires source and aggs")
            src = spec["source"]; schema = src_schema(src)
            gb = spec.get("group_by", [])
            if not isinstance(gb, (list, tuple)):
                raise SchemaError("group_by must be list")
            for c in gb:
                if c not in schema:
                    raise SchemaError(f"unknown group_by column {c!r}")
            if len(set(gb)) != len(gb):
                raise SchemaError("duplicate group_by columns")
            aggs = spec["aggs"]
            if not isinstance(aggs, dict) or len(aggs) == 0:
                raise SchemaError("aggs must be non-empty dict")
            agg_list = []
            for out_col, val in aggs.items():
                if not isinstance(out_col, str) or not out_col:
                    raise SchemaError("invalid agg output column")
                if out_col in gb:
                    raise SchemaError("duplicate output column in aggregate")
                if not isinstance(val, (list, tuple)) or len(val) != 2:
                    raise SchemaError("agg must be (func, col)")
                func, col = val
                if not isinstance(func, str) or func.upper() not in ("COUNT","SUM","AVG","MIN","MAX"):
                    raise SchemaError(f"invalid agg func {func!r}")
                func = func.upper()
                if col == "*":
                    if func != "COUNT":
                        raise SchemaError("only COUNT may use *")
                    agg_list.append({'out': out_col, 'func': func, 'col': "*", 'col_idx': None})
                else:
                    if col not in schema:
                        raise SchemaError(f"unknown agg column {col!r}")
                    agg_list.append({'out': out_col, 'func': func, 'col': col, 'col_idx': schema.index(col)})
            output_columns = list(gb) + list(aggs.keys())
            if len(set(output_columns)) != len(output_columns):
                raise SchemaError("duplicate output columns in aggregate")
            having = spec.get("having", None)
            having_valid = None
            if having is not None:
                having_valid = validate_where(having, output_columns)
            sources_occ = [src]
            parsed = {
                'group_by_idx': [schema.index(c) for c in gb],
                'agg_list': agg_list,
                'having': having_valid,
                'source_schema': schema,
            }
        elif op == "union_all":
            if "sources" not in spec:
                raise SchemaError("union_all requires sources")
            srcs = spec["sources"]
            if not isinstance(srcs, (list, tuple)) or len(srcs) < 2:
                raise SchemaError("union_all requires >=2 sources")
            schemas = [src_schema(s) for s in srcs]
            if any(s != schemas[0] for s in schemas):
                raise SchemaError("union_all schema mismatch")
            output_columns = list(schemas[0]); sources_occ = list(srcs)
            parsed = {}
        elif op == "recursive_union":
            if "base" not in spec or "step_right" not in spec or "on" not in spec or "project" not in spec:
                raise SchemaError("recursive_union requires base, step_right, on, project")
            base = spec["base"]; step = spec["step_right"]
            base_schema = src_schema(base); step_schema = src_schema(step)
            on = spec["on"]
            if not isinstance(on, (list, tuple)) or len(on) == 0:
                raise SchemaError("recursive_union on must be non-empty")
            for pair in on:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise SchemaError("recursive_union on entry must be pair")
                if pair[0] not in base_schema or pair[1] not in step_schema:
                    raise SchemaError("recursive_union on column unknown")
            proj = spec["project"]
            if not isinstance(proj, dict) or len(proj) == 0:
                raise SchemaError("recursive_union project must be non-empty dict")
            if list(proj.keys()) != list(base_schema):
                raise SchemaError("recursive_union project must match base columns exactly")
            rec_prefix = spec.get("rec_prefix", "rec_")
            step_prefix = spec.get("step_prefix", "step_")
            if not isinstance(rec_prefix, str) or not isinstance(step_prefix, str):
                raise SchemaError("prefix must be str")
            combined = [rec_prefix+c for c in base_schema] + [step_prefix+c for c in step_schema]
            if len(set(combined)) != len(combined):
                raise SchemaError("prefix collision in recursive_union")
            allowed = set(combined)
            for out_col, expr in proj.items():
                validate_expr(expr, allowed)
            max_it = spec.get("max_iterations", 1000)
            if isinstance(max_it, bool) or not isinstance(max_it, int) or max_it < 0:
                raise SchemaError("max_iterations must be int >=0")
            output_columns = list(base_schema); sources_occ = [base, step]
            parsed = {
                'base_schema': base_schema, 'step_schema': step_schema,
                'rec_on_idx': [base_schema.index(c) for c,_ in on],
                'step_on_idx': [step_schema.index(c) for _,c in on],
                'rec_prefix': rec_prefix, 'step_prefix': step_prefix,
                'project_list': list(proj.values()),
                'max_iterations': max_it,
            }
        elif op == "window":
            if "source" not in spec or "order_by" not in spec or "windows" not in spec:
                raise SchemaError("window requires source, order_by, windows")
            src = spec["source"]; schema = src_schema(src)
            pb = spec.get("partition_by", [])
            pb_valid = validate_partition_by(pb, schema)
            ob_valid = validate_order_by(spec["order_by"], schema)
            wins = spec["windows"]
            if not isinstance(wins, dict) or len(wins) == 0:
                raise SchemaError("windows must be non-empty dict")
            windows_list = []
            for out_col, val in wins.items():
                if out_col in schema:
                    raise SchemaError("window output column duplicates source")
                if not isinstance(val, (list, tuple)) or len(val) != 2:
                    raise SchemaError("window must be (func, col)")
                func, col = val
                if not isinstance(func, str) or func.upper() not in ("ROW_NUMBER","RANK","DENSE_RANK","RUNNING_SUM","LAG","LEAD"):
                    raise SchemaError(f"invalid window func {func!r}")
                func = func.upper()
                if func in ("ROW_NUMBER","RANK","DENSE_RANK"):
                    if col is not None:
                        raise SchemaError(f"{func} requires None col")
                    windows_list.append((out_col, func, None))
                else:
                    if col not in schema:
                        raise SchemaError(f"unknown window column {col!r}")
                    windows_list.append((out_col, func, schema.index(col)))
            output_columns = list(schema) + list(wins.keys())
            if len(set(output_columns)) != len(output_columns):
                raise SchemaError("duplicate output columns in window")
            sources_occ = [src]
            parsed = {
                'part_idx': [schema.index(c) for c in pb_valid],
                'order_idx': [schema.index(c) for c,_ in ob_valid],
                'windows_list': windows_list,
                'sort_key_func': make_sort_key_func(schema, ob_valid),
                'source_schema': schema,
            }
        elif op == "top_k":
            if "source" not in spec or "order_by" not in spec or "k" not in spec:
                raise SchemaError("top_k requires source, order_by, k")
            src = spec["source"]; schema = src_schema(src)
            pb = spec.get("partition_by", [])
            pb_valid = validate_partition_by(pb, schema)
            ob_valid = validate_order_by(spec["order_by"], schema)
            k = spec["k"]
            if isinstance(k, bool) or not isinstance(k, int) or k < 0:
                raise SchemaError("k must be int >=0")
            output_columns = list(schema); sources_occ = [src]
            parsed = {
                'part_idx': [schema.index(c) for c in pb_valid],
                'sort_key_func': make_sort_key_func(schema, ob_valid),
                'k': k,
                'source_schema': schema,
            }
        else:
            raise SchemaError(f"invalid op {op!r}")

        view = ViewNode(name, spec, output_columns, sources_occ)
        view.parsed = parsed
        view.init_state()
        # materialize from current sources
        occ_deltas = []
        for src in sources_occ:
            occ_deltas.append(self._bag_delta_for_source(src))
        # process only if needed? For aggregate global empty source, process with empty delta would do nothing but init already set.
        # For others, process full delta
        # Detect if all occ_deltas empty and op != aggregate global - skip
        if any(d for d in occ_deltas):
            view.process(occ_deltas)
        elif op == "aggregate":
            # already init, nothing
            pass
        self._views[name] = view
        self._view_order.append(view)

    def drop_view(self, name: str) -> None:
        if name not in self._views:
            raise SchemaError(f"unknown view {name!r}")
        for v in self._views.values():
            if v.name != name and name in v.sources_occ:
                raise DependencyError(f"view {name!r} still has dependents")
        del self._views[name]
        self._view_order = [v for v in self._view_order if v.name != name]
        # remove subscriptions
        for sid in [sid for sid, (vn, cb) in self._subs.items() if vn == name]:
            del self._subs[sid]

    def query_view(self, name: str, order_by: list[tuple[str, str]] | None = None, limit: int | None = None) -> list[dict[str, Any]]:
        if name not in self._views:
            raise SchemaError(f"unknown view {name!r}")
        view = self._views[name]
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise SchemaError("invalid limit")
        if order_by is not None:
            ob_valid = validate_order_by(order_by, view.output_columns)
        else:
            ob_valid = None
        rows = []
        for sig, (cnt, row) in view.bag.items():
            for _ in range(cnt):
                rows.append(row)
        if ob_valid is not None:
            sk = make_sort_key_func(view.output_columns, ob_valid)
            rows.sort(key=sk)
        else:
            # deterministic sort by all columns ASC
            ob_all = [(c, "ASC") for c in view.output_columns]
            sk = make_sort_key_func(view.output_columns, ob_all)
            rows.sort(key=sk)
        if limit is not None:
            rows = rows[:limit]
        return [{col: copy.deepcopy(val) for col, val in zip(view.output_columns, row)} for row in rows]

    def subscribe(self, view_name: str, callback) -> int:
        if view_name not in self._views:
            raise SchemaError(f"unknown view {view_name!r}")
        if not callable(callback):
            raise SchemaError("callback must be callable")
        sid = self._next_sub; self._next_sub += 1
        self._subs[sid] = (view_name, callback)
        return sid

    def unsubscribe(self, sub_id: int) -> None:
        if sub_id not in self._subs:
            raise KeyError(sub_id)
        del self._subs[sub_id]

# for type hints used above (Any)
from typing import Any
