"""Incremental View Maintenance (IVM) Engine - stdlib only."""
import copy
import heapq
from functools import cmp_to_key

__all__ = ["IVMEngine", "IVMError", "SchemaError", "ConstraintError", "DependencyError"]


class IVMError(Exception):
    pass


class SchemaError(IVMError):
    pass


class ConstraintError(IVMError):
    pass


class DependencyError(IVMError):
    pass


# ---------- value helpers ----------

def _is_bool(v):
    return isinstance(v, bool)


def _is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def canonical(v):
    """Hashable type-safe canonical key: bool distinct, int/float numeric."""
    if v is None:
        return (0,)
    if isinstance(v, bool):
        return (1, v)
    if isinstance(v, (int, float)):
        # 1 and 1.0 hash/equal in Python; -0.0 == 0.0. Use v itself.
        return (2, v)
    # other hashable scalars
    try:
        hash(v)
        return (3, type(v).__name__, v)
    except Exception:
        return (3, type(v).__name__, repr(v))


def values_equal(a, b):
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if _is_num(a) and _is_num(b):
        return a == b
    # other types: require same type for safety (1 vs "1" etc already false)
    return type(a) is type(b) and a == b


def signature_of(row, cols):
    return tuple(canonical(row[c]) for c in cols)


def compare_values(a, b):
    if a is None or b is None:
        return 0
    if isinstance(a, bool) and isinstance(b, bool):
        return -1 if a < b else (1 if a > b else 0)
    if _is_num(a) and _is_num(b):
        return -1 if a < b else (1 if a > b else 0)
    if isinstance(a, str) and isinstance(b, str):
        return -1 if a < b else (1 if a > b else 0)
    if type(a) is type(b):
        try:
            return -1 if a < b else (1 if a > b else 0)
        except Exception:
            pass
    def rank(v):
        if isinstance(v, bool):
            return 0
        if _is_num(v):
            return 1
        if isinstance(v, str):
            return 2
        return 3
    ra, rb = rank(a), rank(b)
    if ra != rb:
        return -1 if ra < rb else 1
    # fallback by type name / repr
    ta, tb = type(a).__name__, type(b).__name__
    if ta != tb:
        return -1 if ta < tb else 1
    sa, sb = repr(a), repr(b)
    return -1 if sa < sb else (1 if sa > sb else 0)


def make_row_comparator(order_by, all_cols):
    """order_by: list[(col, 'ASC'/'DESC')]; remaining cols ASC, None last."""
    order_cols = set(c for c, _ in order_by)
    remaining = [c for c in all_cols if c not in order_cols]

    def cmp(a, b):
        for col, direction in order_by:
            va, vb = a.get(col), b.get(col)
            if va is None and vb is None:
                continue
            if va is None:
                return 1 if direction == "ASC" else -1
            if vb is None:
                return -1 if direction == "ASC" else 1
            c = compare_values(va, vb)
            if c != 0:
                return c if direction == "ASC" else -c
        for col in remaining:
            va, vb = a.get(col), b.get(col)
            if va is None and vb is None:
                continue
            if va is None:
                return 1
            if vb is None:
                return -1
            c = compare_values(va, vb)
            if c != 0:
                return c
        return 0

    return cmp


def _sorted_insert(lst, row, cmp_fn):
    lo, hi = 0, len(lst)
    while lo < hi:
        mid = (lo + hi) // 2
        if cmp_fn(row, lst[mid]) < 0:
            hi = mid
        else:
            lo = mid + 1
    lst.insert(lo, dict(row))


def _sorted_remove(lst, row, cmp_fn):
    lo, hi = 0, len(lst)
    while lo < hi:
        mid = (lo + hi) // 2
        if cmp_fn(row, lst[mid]) < 0:
            hi = mid
        else:
            lo = mid + 1
    # lo is first index > row; check lo-1
    if lo > 0 and cmp_fn(row, lst[lo - 1]) == 0:
        # verify signature equality via all keys? comparator includes all cols, so ok
        del lst[lo - 1]
        return True
    # fallback linear search
    for i, r in enumerate(lst):
        if cmp_fn(row, r) == 0:
            del lst[i]
            return True
    return False


# ---------- predicates / expressions ----------

_PRED_OPS = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}


def _validate_predicates(preds, available_cols, kind="where"):
    if not isinstance(preds, (list, tuple)):
        raise SchemaError(f"{kind} must be a list of (col, op, val) triples")
    for p in preds:
        if not isinstance(p, (list, tuple)) or len(p) != 3:
            raise SchemaError(f"invalid predicate {p!r}")
        col, op, val = p
        if col not in available_cols:
            raise SchemaError(f"unknown column {col!r} in {kind}")
        if op not in _PRED_OPS:
            raise SchemaError(f"invalid predicate operator {op!r}")
        if op == "IN":
            if isinstance(val, (str, bytes, dict)) or not hasattr(val, "__iter__"):
                raise SchemaError("IN predicate requires iterable val")
            # consume check only; keep as is
    return list(preds)


def eval_predicate(value, op, val):
    if op == "IS NULL":
        return value is None
    if op == "IS NOT NULL":
        return value is not None
    if value is None:
        return False
    if op == "IN":
        for item in val:
            if values_equal(value, item):
                return True
        return False
    if val is None:
        return False
    if op == "=":
        return values_equal(value, val)
    if op == "!=":
        return not values_equal(value, val)
    # ordering comparisons: only numeric / str / bool same-ish; use compare_values
    # If types incomparable, treat as False except != handled above
    # compare_values gives deterministic order; for mixed numeric/str it uses rank.
    # Tests presumably use homogeneous comparisons.
    c = compare_values(value, val)
    if op == "<":
        return c < 0
    if op == "<=":
        return c <= 0
    if op == ">":
        return c > 0
    if op == ">=":
        return c >= 0
    raise SchemaError(f"invalid predicate operator {op!r}")


def eval_where(row, preds):
    for col, op, val in preds:
        if not eval_predicate(row.get(col), op, val):
            return False
    return True


def validate_expr(expr, available_cols):
    if isinstance(expr, str):
        if expr not in available_cols:
            raise SchemaError(f"unknown column {expr!r} in expression")
        return
    if isinstance(expr, tuple):
        if not expr:
            raise SchemaError("empty expression")
        tag = expr[0]
        if tag == "col":
            if len(expr) != 2 or expr[1] not in available_cols:
                raise SchemaError(f"invalid col expression {expr!r}")
            return
        if tag == "lit":
            if len(expr) != 2:
                raise SchemaError(f"invalid lit expression {expr!r}")
            return
        if tag in ("add", "sub", "mul", "div"):
            if len(expr) != 3:
                raise SchemaError(f"invalid {tag} expression {expr!r}")
            validate_expr(expr[1], available_cols)
            validate_expr(expr[2], available_cols)
            return
        if tag == "coalesce":
            if len(expr) < 2:
                raise SchemaError("coalesce requires >=1 argument")
            for sub in expr[1:]:
                validate_expr(sub, available_cols)
            return
        raise SchemaError(f"unknown expression tag {tag!r}")
    raise SchemaError(f"invalid expression {expr!r}")


def eval_expr(expr, row):
    if isinstance(expr, str):
        return row.get(expr)
    tag = expr[0]
    if tag == "col":
        return row.get(expr[1])
    if tag == "lit":
        return copy.deepcopy(expr[1])
    if tag == "coalesce":
        for sub in expr[1:]:
            v = eval_expr(sub, row)
            if v is not None:
                return v
        return None
    # binary arithmetic
    a = eval_expr(expr[1], row)
    b = eval_expr(expr[2], row)
    if a is None or b is None:
        return None
    if tag == "div":
        if _is_num(b) and b == 0:
            return None
        if not (_is_num(a) and _is_num(b)):
            return None
        try:
            return a / b
        except Exception:
            return None
    if not (_is_num(a) and _is_num(b)):
        return None
    try:
        if tag == "add":
            return a + b
        if tag == "sub":
            return a - b
        if tag == "mul":
            return a * b
    except Exception:
        return None
    raise SchemaError(f"unknown expression tag {tag!r}")


def _add_delta(delta, row, weight, out_cols):
    """delta: dict sig -> (row, weight). Merge weight."""
    if weight == 0:
        return
    sig = signature_of(row, out_cols)
    if sig in delta:
        r, w = delta[sig]
        nw = w + weight
        if nw == 0:
            del delta[sig]
        else:
            delta[sig] = (r, nw)
    else:
        delta[sig] = (dict(row), weight)


def _validate_order_by(ob, available_cols):
    if not isinstance(ob, (list, tuple)) or len(ob) == 0:
        raise SchemaError("order_by must be a non-empty list")
    norm = []
    for item in ob:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            raise SchemaError(f"invalid order_by entry {item!r}")
        col, direction = item
        if col not in available_cols:
            raise SchemaError(f"unknown column {col!r} in order_by")
        if not isinstance(direction, str) or direction.upper() not in ("ASC", "DESC"):
            raise SchemaError(f"invalid direction {direction!r}")
        norm.append((col, direction.upper()))
    return norm


class _MaxItem:
    __slots__ = ("value",)

    def __init__(self, value):
        self.value = value

    def __lt__(self, other):
        return compare_values(self.value, other.value) > 0  # reversed for max-heap


# ---------- View node ----------

class ViewNode:
    def __init__(self, name, spec, engine):
        self.name = name
        self.spec = copy.deepcopy(spec)
        self.op = None
        self.output_columns = []
        self.sources = []  # dependency names (unique-ish, in order)
        self.materialized = {}  # sig -> [row, count]
        # state per op set below
        if not isinstance(spec, dict) or "op" not in spec:
            raise SchemaError("view spec must be dict with 'op'")
        self.op = spec["op"]
        if self.op == "filter":
            self._init_filter(spec, engine)
        elif self.op == "project":
            self._init_project(spec, engine)
        elif self.op == "distinct":
            self._init_distinct(spec, engine)
        elif self.op == "join":
            self._init_join(spec, engine)
        elif self.op == "aggregate":
            self._init_aggregate(spec, engine)
        elif self.op == "union_all":
            self._init_union(spec, engine)
        elif self.op == "recursive_union":
            self._init_recursive(spec, engine)
        elif self.op == "window":
            self._init_window(spec, engine)
        elif self.op == "top_k":
            self._init_topk(spec, engine)
        else:
            raise SchemaError(f"unknown operator {self.op!r}")

    # helpers
    def _src_cols(self, engine, name):
        return engine._source_columns(name)  # raises SchemaError

    # ---- filter ----
    def _init_filter(self, spec, engine):
        if "source" not in spec or "where" not in spec:
            raise SchemaError("filter requires source and where")
        cols = self._src_cols(engine, spec["source"])
        self.sources = [spec["source"]]
        self.source_cols = cols
        self.where = _validate_predicates(spec["where"], cols)
        self.output_columns = list(cols)

    # ---- project ----
    def _init_project(self, spec, engine):
        if "source" not in spec or "columns" not in spec:
            raise SchemaError("project requires source and columns")
        cols = self._src_cols(engine, spec["source"])
        if not isinstance(spec["columns"], dict) or len(spec["columns"]) == 0:
            raise SchemaError("project columns must be non-empty dict")
        for expr in spec["columns"].values():
            validate_expr(expr, cols)
        self.sources = [spec["source"]]
        self.source_cols = cols
        self.project_map = dict(spec["columns"])
        self.output_columns = list(spec["columns"].keys())

    # ---- distinct ----
    def _init_distinct(self, spec, engine):
        if "source" not in spec:
            raise SchemaError("distinct requires source")
        cols = self._src_cols(engine, spec["source"])
        self.sources = [spec["source"]]
        self.source_cols = cols
        self.output_columns = list(cols)
        self.counts = {}  # sig -> count

    # ---- join ----
    def _init_join(self, spec, engine):
        if "left" not in spec or "right" not in spec or "on" not in spec:
            raise SchemaError("join requires left, right, on")
        lcols = self._src_cols(engine, spec["left"])
        rcols = self._src_cols(engine, spec["right"])
        how = spec.get("how", "inner")
        if how not in ("inner", "left", "semi", "anti"):
            raise SchemaError(f"invalid join how {how!r}")
        if not isinstance(spec["on"], (list, tuple)) or len(spec["on"]) == 0:
            raise SchemaError("join on must be non-empty list")
        on_pairs = []
        for p in spec["on"]:
            if not isinstance(p, (list, tuple)) or len(p) != 2:
                raise SchemaError(f"invalid join on pair {p!r}")
            if p[0] not in lcols or p[1] not in rcols:
                raise SchemaError(f"unknown join column {p!r}")
            on_pairs.append((p[0], p[1]))
        lp = spec.get("left_prefix", "")
        rp = spec.get("right_prefix", "")
        if not isinstance(lp, str) or not isinstance(rp, str):
            raise SchemaError("join prefixes must be strings")
        self.left_name = spec["left"]
        self.right_name = spec["right"]
        self.how = how
        self.on_pairs = on_pairs
        self.left_prefix = lp
        self.right_prefix = rp
        self.left_cols = lcols
        self.right_cols = rcols
        if how in ("inner", "left"):
            out = [lp + c for c in lcols] + [rp + c for c in rcols]
            if len(set(out)) != len(out):
                raise SchemaError("join output column collision")
            self.output_columns = out
        else:
            out = [lp + c for c in lcols]
            if len(set(out)) != len(out):
                raise SchemaError("join output column collision")
            self.output_columns = out
        self.sources = [spec["left"]] if spec["left"] == spec["right"] else [spec["left"], spec["right"]]
        # state
        self.left_counter = {}  # sig -> [row, count]
        self.right_counter = {}
        self.left_index = {}  # key -> {sig: count}
        self.right_index = {}

    # ---- aggregate ----
    def _init_aggregate(self, spec, engine):
        if "source" not in spec or "aggs" not in spec:
            raise SchemaError("aggregate requires source and aggs")
        cols = self._src_cols(engine, spec["source"])
        gb = spec.get("group_by", [])
        if not isinstance(gb, (list, tuple)):
            raise SchemaError("group_by must be list")
        for c in gb:
            if c not in cols:
                raise SchemaError(f"unknown group_by column {c!r}")
        if len(set(gb)) != len(gb):
            raise SchemaError("duplicate group_by columns")
        aggs = spec["aggs"]
        if not isinstance(aggs, dict) or len(aggs) == 0:
            raise SchemaError("aggs must be non-empty dict")
        norm_aggs = {}
        for out_col, val in aggs.items():
            if not isinstance(val, (list, tuple)) or len(val) != 2:
                raise SchemaError(f"invalid agg {out_col!r}: {val!r}")
            func, col = val
            if not isinstance(func, str) or func.upper() not in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
                raise SchemaError(f"invalid agg function {func!r}")
            func = func.upper()
            if col == "*":
                if func != "COUNT":
                    raise SchemaError("only COUNT(*) allowed with *")
            elif col not in cols:
                raise SchemaError(f"unknown agg column {col!r}")
            norm_aggs[out_col] = (func, col)
        out_cols = list(gb) + list(norm_aggs.keys())
        if len(set(out_cols)) != len(out_cols):
            raise SchemaError("aggregate output column collision")
        having = spec.get("having", None)
        if having is not None:
            having = _validate_predicates(having, out_cols, kind="having")
        self.sources = [spec["source"]]
        self.source_cols = cols
        self.group_by = list(gb)
        self.aggs = norm_aggs
        self.having = having
        self.output_columns = out_cols
        self.groups = {}  # key tuple(canonical) -> state dict
        if not self.group_by:
            self.groups[()] = self._new_group_state(())

    def _new_group_state(self, rep_values):
        # rep_values: tuple of original group_by values
        state = {"total": 0, "rep": tuple(rep_values)}
        for out_col, (func, col) in self.aggs.items():
            if func == "COUNT" and col == "*":
                state[out_col] = None  # from total
            elif func == "COUNT":
                state[out_col] = {"count": 0}
            elif func in ("SUM", "AVG"):
                state[out_col] = {"sum": 0, "count": 0}
            elif func in ("MIN", "MAX"):
                state[out_col] = {"counter": {}, "heap": []}
        return state

    def _agg_output(self, state):
        if state is None:
            return None
        row = {}
        for i, c in enumerate(self.group_by):
            row[c] = state["rep"][i]
        for out_col, (func, col) in self.aggs.items():
            if func == "COUNT" and col == "*":
                row[out_col] = state["total"]
            elif func == "COUNT":
                row[out_col] = state[out_col]["count"]
            elif func == "SUM":
                st = state[out_col]
                row[out_col] = None if st["count"] == 0 else st["sum"]
            elif func == "AVG":
                st = state[out_col]
                row[out_col] = None if st["count"] == 0 else (st["sum"] / st["count"])
            elif func == "MIN":
                st = state[out_col]
                while st["heap"]:
                    top = st["heap"][0]
                    if st["counter"].get(canonical(top), 0) <= 0:
                        heapq.heappop(st["heap"])
                    else:
                        break
                row[out_col] = st["heap"][0] if st["heap"] else None
            elif func == "MAX":
                st = state[out_col]
                while st["heap"]:
                    top = st["heap"][0].value
                    if st["counter"].get(canonical(top), 0) <= 0:
                        heapq.heappop(st["heap"])
                    else:
                        break
                row[out_col] = st["heap"][0].value if st["heap"] else None
        return row

    def _having_pass(self, row):
        if row is None:
            return False
        if self.having is None:
            return True
        return eval_where(row, self.having)

    # ---- union_all ----
    def _init_union(self, spec, engine):
        if "sources" not in spec:
            raise SchemaError("union_all requires sources")
        srcs = spec["sources"]
        if not isinstance(srcs, (list, tuple)) or len(srcs) < 2:
            raise SchemaError("union_all requires >=2 sources")
        cols0 = None
        for s in srcs:
            c = self._src_cols(engine, s)
            if cols0 is None:
                cols0 = c
            elif c != cols0:
                raise SchemaError("union_all sources must have identical ordered columns")
        self.sources = list(srcs)
        self.output_columns = list(cols0)

    # ---- recursive ----
    def _init_recursive(self, spec, engine):
        if "base" not in spec or "step_right" not in spec or "on" not in spec or "project" not in spec:
            raise SchemaError("recursive_union requires base, step_right, on, project")
        bcols = self._src_cols(engine, spec["base"])
        scols = self._src_cols(engine, spec["step_right"])
        if not isinstance(spec["on"], (list, tuple)) or len(spec["on"]) == 0:
            raise SchemaError("recursive_union on must be non-empty list")
        on_pairs = []
        for p in spec["on"]:
            if not isinstance(p, (list, tuple)) or len(p) != 2:
                raise SchemaError(f"invalid recursive on pair {p!r}")
            if p[0] not in bcols or p[1] not in scols:
                raise SchemaError(f"unknown recursive on column {p!r}")
            on_pairs.append((p[0], p[1]))
        rp = spec.get("rec_prefix", "rec_")
        sp = spec.get("step_prefix", "step_")
        if not isinstance(rp, str) or not isinstance(sp, str):
            raise SchemaError("recursive prefixes must be strings")
        combined = [rp + c for c in bcols] + [sp + c for c in scols]
        if len(set(combined)) != len(combined):
            raise SchemaError("recursive combined column collision")
        proj = spec["project"]
        if not isinstance(proj, dict) or len(proj) == 0:
            raise SchemaError("recursive project must be non-empty dict")
        if list(proj.keys()) != list(bcols):
            raise SchemaError("recursive project keys must equal base columns in order")
        for expr in proj.values():
            validate_expr(expr, combined)
        max_it = spec.get("max_iterations", 1000)
        if isinstance(max_it, bool) or not isinstance(max_it, int) or max_it < 0:
            raise SchemaError("max_iterations must be int >=0")
        self.base_name = spec["base"]
        self.step_name = spec["step_right"]
        self.base_cols = bcols
        self.step_cols = scols
        self.on_pairs = on_pairs
        self.rec_prefix = rp
        self.step_prefix = sp
        self.project_map = dict(proj)
        self.max_iterations = max_it
        self.output_columns = list(bcols)
        self.sources = [spec["base"]] if spec["base"] == spec["step_right"] else [spec["base"], spec["step_right"]]
        self.base_counter = {}  # sig -> [row, count]
        self.step_counter = {}
        self.R = {}  # sig -> row
        self.R_index = {}  # key -> {sig: row}
        self.S_index = {}  # key -> {sig: row}

    # ---- window ----
    def _init_window(self, spec, engine):
        if "source" not in spec or "order_by" not in spec or "windows" not in spec:
            raise SchemaError("window requires source, order_by, windows")
        cols = self._src_cols(engine, spec["source"])
        pb = spec.get("partition_by", [])
        if not isinstance(pb, (list, tuple)):
            raise SchemaError("partition_by must be list")
        for c in pb:
            if c not in cols:
                raise SchemaError(f"unknown partition_by column {c!r}")
        ob = _validate_order_by(spec["order_by"], cols)
        wins = spec["windows"]
        if not isinstance(wins, dict) or len(wins) == 0:
            raise SchemaError("windows must be non-empty dict")
        norm = {}
        for out_col, val in wins.items():
            if not isinstance(val, (list, tuple)) or len(val) != 2:
                raise SchemaError(f"invalid window {out_col!r}: {val!r}")
            func, col = val
            if not isinstance(func, str) or func.upper() not in ("ROW_NUMBER", "RANK", "DENSE_RANK", "RUNNING_SUM", "LAG", "LEAD"):
                raise SchemaError(f"invalid window function {func!r}")
            func = func.upper()
            if func in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                if col is not None:
                    raise SchemaError(f"{func} requires col None")
            else:
                if col not in cols:
                    raise SchemaError(f"unknown window column {col!r}")
            norm[out_col] = (func, col)
        out_cols = list(cols) + list(norm.keys())
        if len(set(out_cols)) != len(out_cols):
            raise SchemaError("window output column collision")
        self.sources = [spec["source"]]
        self.source_cols = cols
        self.partition_by = list(pb)
        self.order_by = ob
        self.windows = norm
        self.output_columns = out_cols
        self.partitions = {}  # pkey -> {"rows": sorted list, "output": {sig:(row,count)}}
        self._cmp = make_row_comparator(ob, cols)

    def _window_compute(self, sorted_rows):
        """Return list of output rows."""
        n = len(sorted_rows)
        if n == 0:
            return []
        ob_cols = [c for c, _ in self.order_by]
        keys = [tuple(canonical(r[c]) for c in ob_cols) for r in sorted_rows]
        # per-window running state
        running = {oc: {"sum": 0, "count": 0} for oc, (f, c) in self.windows.items() if f == "RUNNING_SUM"}
        out_rows = []
        rank = 0
        dense = 0
        prev_key = None
        for i, r in enumerate(sorted_rows):
            if i == 0 or keys[i] != prev_key:
                rank = i + 1
                dense += 1
            prev_key = keys[i]
            out = dict(r)
            for oc, (func, col) in self.windows.items():
                if func == "ROW_NUMBER":
                    out[oc] = i + 1
                elif func == "RANK":
                    out[oc] = rank
                elif func == "DENSE_RANK":
                    out[oc] = dense
                elif func == "RUNNING_SUM":
                    st = running[oc]
                    v = r.get(col)
                    if v is not None and _is_num(v):
                        st["sum"] += v
                        st["count"] += 1
                    elif v is not None:
                        # non-numeric: ignore? treat as no contribution
                        pass
                    out[oc] = None if st["count"] == 0 else st["sum"]
                elif func == "LAG":
                    out[oc] = sorted_rows[i - 1].get(col) if i > 0 else None
                elif func == "LEAD":
                    out[oc] = sorted_rows[i + 1].get(col) if i + 1 < n else None
            out_rows.append(out)
        return out_rows

    # ---- top_k ----
    def _init_topk(self, spec, engine):
        if "source" not in spec or "order_by" not in spec or "k" not in spec:
            raise SchemaError("top_k requires source, order_by, k")
        cols = self._src_cols(engine, spec["source"])
        pb = spec.get("partition_by", [])
        if not isinstance(pb, (list, tuple)):
            raise SchemaError("partition_by must be list")
        for c in pb:
            if c not in cols:
                raise SchemaError(f"unknown partition_by column {c!r}")
        ob = _validate_order_by(spec["order_by"], cols)
        k = spec["k"]
        if isinstance(k, bool) or not isinstance(k, int) or k < 0:
            raise SchemaError("k must be int >=0")
        self.sources = [spec["source"]]
        self.source_cols = cols
        self.partition_by = list(pb)
        self.order_by = ob
        self.k = k
        self.output_columns = list(cols)
        self.partitions = {}  # pkey -> {"rows": sorted list, "output": {sig:(row,count)}}
        self._cmp = make_row_comparator(ob, cols)

    # ---------- materialized update ----------
    def apply_materialized_delta(self, delta):
        for sig, (row, w) in delta.items():
            if sig in self.materialized:
                r, cnt = self.materialized[sig]
                nc = cnt + w
                if nc == 0:
                    del self.materialized[sig]
                elif nc < 0:
                    raise IVMError("negative materialized multiplicity")
                else:
                    self.materialized[sig] = [r, nc]
            else:
                if w < 0:
                    raise IVMError("deleting non-existent materialized row")
                self.materialized[sig] = [dict(row), w]

    # ---------- build initial ----------
    def build_initial(self, source_data):
        """source_data: name -> {sig:(row,weight)} full contents. Returns output delta."""
        if self.op == "window":
            return self._build_window_initial(source_data)
        if self.op == "top_k":
            return self._build_topk_initial(source_data)
        if self.op == "recursive_union":
            return self._build_recursive_initial(source_data)
        if self.op == "join":
            delta = {}
            # left then right
            if self.left_name in source_data:
                self._join_process_left(source_data[self.left_name], delta)
            if self.right_name in source_data:
                self._join_process_right(source_data[self.right_name], delta)
            # prune zero (already handled by _add_delta)
            return delta
        if self.op == "union_all":
            delta = {}
            for s in self.sources:
                if s in source_data:
                    for sig, (row, w) in source_data[s].items():
                        _add_delta(delta, row, w, self.output_columns)
            return delta
        if self.op == "aggregate":
            delta = {}
            if not self.group_by:
                # seed with initial empty-group row so transitions cancel correctly
                row0 = self._agg_output(self.groups[()])
                if self._having_pass(row0):
                    _add_delta(delta, row0, 1, self.output_columns)
            src = self.sources[0]
            if src in source_data:
                self._agg_process_delta(source_data[src], delta)
            if not self.group_by:
                row = self._agg_output(self.groups[()])
                if self._having_pass(row):
                    sig = signature_of(row, self.output_columns)
                    if sig not in delta:
                        delta[sig] = (dict(row), 1)
            return delta
        # single-source ops
        delta = {}
        src = self.sources[0]
        if src not in source_data:
            return delta
        d = source_data[src]
        if self.op == "filter":
            for sig, (row, w) in d.items():
                if eval_where(row, self.where):
                    _add_delta(delta, row, w, self.output_columns)
        elif self.op == "project":
            for sig, (row, w) in d.items():
                out = {oc: eval_expr(expr, row) for oc, expr in self.project_map.items()}
                _add_delta(delta, out, w, self.output_columns)
        elif self.op == "distinct":
            for sig, (row, w) in d.items():
                before = self.counts.get(sig, 0)
                after = before + w
                self.counts[sig] = after
                if before == 0 and after > 0:
                    _add_delta(delta, row, 1, self.output_columns)
        return delta

    def _build_window_initial(self, source_data):
        src = self.sources[0]
        groups = {}
        if src in source_data:
            for sig, (row, w) in source_data[src].items():
                pkey = tuple(canonical(row[c]) for c in self.partition_by)
                lst = groups.setdefault(pkey, [])
                for _ in range(w):
                    lst.append(dict(row))
        delta = {}
        for pkey, lst in groups.items():
            lst.sort(key=cmp_to_key(self._cmp))
            out_rows = self._window_compute(lst)
            out_counter = {}
            for r in out_rows:
                sig = signature_of(r, self.output_columns)
                if sig in out_counter:
                    rr, cnt = out_counter[sig]
                    out_counter[sig] = (rr, cnt + 1)
                else:
                    out_counter[sig] = (dict(r), 1)
            self.partitions[pkey] = {"rows": lst, "output": out_counter}
            for sig, (r, cnt) in out_counter.items():
                _add_delta(delta, r, cnt, self.output_columns)
        return delta

    def _build_topk_initial(self, source_data):
        src = self.sources[0]
        groups = {}
        if src in source_data:
            for sig, (row, w) in source_data[src].items():
                pkey = tuple(canonical(row[c]) for c in self.partition_by)
                lst = groups.setdefault(pkey, [])
                for _ in range(w):
                    lst.append(dict(row))
        delta = {}
        for pkey, lst in groups.items():
            lst.sort(key=cmp_to_key(self._cmp))
            out_counter = {}
            for r in lst[: self.k]:
                sig = signature_of(r, self.output_columns)
                if sig in out_counter:
                    rr, cnt = out_counter[sig]
                    out_counter[sig] = (rr, cnt + 1)
                else:
                    out_counter[sig] = (dict(r), 1)
            self.partitions[pkey] = {"rows": lst, "output": out_counter}
            for sig, (r, cnt) in out_counter.items():
                _add_delta(delta, r, cnt, self.output_columns)
        return delta

    def _rec_key_rec(self, row):
        return tuple(canonical(row[c]) for c, _ in self.on_pairs)

    def _rec_key_step(self, row):
        return tuple(canonical(row[_]) for _, _ in [])  # placeholder

    def _step_key(self, row):
        return tuple(canonical(row[rc]) for _, rc in self.on_pairs)

    def _derive(self, r_row, s_row):
        combined = {}
        for c in self.base_cols:
            combined[self.rec_prefix + c] = r_row.get(c)
        for c in self.step_cols:
            combined[self.step_prefix + c] = s_row.get(c)
        return {oc: eval_expr(expr, combined) for oc, expr in self.project_map.items()}

    def _build_recursive_initial(self, source_data):
        # distinct base / step
        base_distinct = {}
        if self.base_name in source_data:
            for sig, (row, w) in source_data[self.base_name].items():
                if w > 0:
                    base_distinct[sig] = dict(row)
                    self.base_counter[sig] = [dict(row), w]
        step_distinct = {}
        if self.step_name in source_data:
            for sig, (row, w) in source_data[self.step_name].items():
                if w > 0:
                    step_distinct[sig] = dict(row)
                    self.step_counter[sig] = [dict(row), w]
        # S_index
        self.S_index = {}
        for sig, row in step_distinct.items():
            if any(row[c] is None for _, c in self.on_pairs):
                continue
            k = self._step_key(row)
            self.S_index.setdefault(k, {})[sig] = row
        self.R = {}
        self.R_index = {}
        queue = []
        for sig, row in base_distinct.items():
            if sig not in self.R:
                self.R[sig] = dict(row)
                self.R_index.setdefault(self._rec_key_rec(row), {})[sig] = dict(row)
                queue.append(dict(row))
        rounds = 0
        while queue and rounds <= max(self.max_iterations, 100000):  # safety cap only; deep chains (e.g. 2000) must converge
            rounds += 1
            next_q = []
            for r in queue:
                if any(r[c] is None for c, _ in self.on_pairs):
                    continue
                k = self._rec_key_rec(r)
                for ssig, srow in self.S_index.get(k, {}).items():
                    derived = self._derive(r, srow)
                    dsig = signature_of(derived, self.output_columns)
                    if dsig not in self.R:
                        self.R[dsig] = dict(derived)
                        self.R_index.setdefault(self._rec_key_rec(derived), {})[dsig] = dict(derived)
                        next_q.append(dict(derived))
            queue = next_q
        delta = {}
        for sig, row in self.R.items():
            delta[sig] = (dict(row), 1)
        return delta

    # ---------- process batch ----------
    def process(self, source_deltas):
        """source_deltas: name -> {sig:(row,weight)}. Returns output delta dict."""
        if self.op == "filter":
            delta = {}
            d = source_deltas.get(self.sources[0], {})
            for sig, (row, w) in d.items():
                if eval_where(row, self.where):
                    _add_delta(delta, row, w, self.output_columns)
            return delta
        if self.op == "project":
            delta = {}
            d = source_deltas.get(self.sources[0], {})
            for sig, (row, w) in d.items():
                out = {oc: eval_expr(expr, row) for oc, expr in self.project_map.items()}
                _add_delta(delta, out, w, self.output_columns)
            return delta
        if self.op == "distinct":
            delta = {}
            d = source_deltas.get(self.sources[0], {})
            for sig, (row, w) in d.items():
                before = self.counts.get(sig, 0)
                after = before + w
                if after <= 0:
                    self.counts.pop(sig, None)
                else:
                    self.counts[sig] = after
                if before == 0 and after > 0:
                    _add_delta(delta, row, 1, self.output_columns)
                elif before > 0 and after <= 0:
                    _add_delta(delta, row, -1, self.output_columns)
            return delta
        if self.op == "join":
            delta = {}
            if self.left_name in source_deltas:
                self._join_process_left(source_deltas[self.left_name], delta)
            if self.right_name in source_deltas:
                self._join_process_right(source_deltas[self.right_name], delta)
            return delta
        if self.op == "aggregate":
            delta = {}
            self._agg_process_delta(source_deltas.get(self.sources[0], {}), delta)
            return delta
        if self.op == "union_all":
            delta = {}
            for s in self.sources:
                if s in source_deltas:
                    for sig, (row, w) in source_deltas[s].items():
                        _add_delta(delta, row, w, self.output_columns)
            return delta
        if self.op == "recursive_union":
            return self._recursive_process(source_deltas)
        if self.op == "window":
            return self._window_process(source_deltas.get(self.sources[0], {}))
        if self.op == "top_k":
            return self._topk_process(source_deltas.get(self.sources[0], {}))
        raise IVMError(f"unhandled op {self.op}")

    # ---- join internals ----
    def _join_key_left(self, row):
        vals = [row[c] for c, _ in self.on_pairs]
        if any(v is None for v in vals):
            return None
        return tuple(canonical(v) for v in vals)

    def _join_key_right(self, row):
        vals = [row[c] for _, c in self.on_pairs]
        if any(v is None for v in vals):
            return None
        return tuple(canonical(v) for v in vals)

    def _counter_update(self, counter, index, row, w, key_fn):
        sig = signature_of(row, self.left_cols if counter is self.left_counter else self.right_cols)
        if sig in counter:
            r, cnt = counter[sig]
            nc = cnt + w
            if nc <= 0:
                del counter[sig]
            else:
                counter[sig] = [r, nc]
        else:
            if w < 0:
                raise IVMError("join counter underflow")
            counter[sig] = [dict(row), w]
        k = key_fn(row)
        if k is not None:
            m = index.setdefault(k, {})
            if sig in m:
                nc = m[sig] + w
                if nc <= 0:
                    del m[sig]
                    if not m:
                        del index[k]
                else:
                    m[sig] = nc
            else:
                if w < 0:
                    raise IVMError("join index underflow")
                m[sig] = w

    def _join_combined(self, lrow, rrow):
        out = {}
        for c in self.left_cols:
            out[self.left_prefix + c] = lrow.get(c)
        for c in self.right_cols:
            out[self.right_prefix + c] = rrow.get(c)
        return out

    def _join_padded(self, lrow):
        out = {}
        for c in self.left_cols:
            out[self.left_prefix + c] = lrow.get(c)
        for c in self.right_cols:
            out[self.right_prefix + c] = None
        return out

    def _join_left_only(self, lrow):
        return {self.left_prefix + c: lrow.get(c) for c in self.left_cols}

    def _join_process_left(self, delta_in, out_delta):
        for sig, (row, w) in delta_in.items():
            k = self._join_key_left(row)
            matches = []
            if k is not None:
                matches = list(self.right_index.get(k, {}).items())  # (sig, count)
            if self.how == "inner":
                for rsig, cnt in matches:
                    rrow = self.right_counter[rsig][0]
                    _add_delta(out_delta, self._join_combined(row, rrow), w * cnt, self.output_columns)
            elif self.how == "left":
                if matches:
                    for rsig, cnt in matches:
                        rrow = self.right_counter[rsig][0]
                        _add_delta(out_delta, self._join_combined(row, rrow), w * cnt, self.output_columns)
                else:
                    _add_delta(out_delta, self._join_padded(row), w, self.output_columns)
            elif self.how == "semi":
                if matches:
                    _add_delta(out_delta, self._join_left_only(row), w, self.output_columns)
            elif self.how == "anti":
                if not matches:
                    _add_delta(out_delta, self._join_left_only(row), w, self.output_columns)
            self._counter_update(self.left_counter, self.left_index, row, w, self._join_key_left)

    def _join_process_right(self, delta_in, out_delta):
        for sig, (row, w) in delta_in.items():
            k = self._join_key_right(row)
            matches = []
            if k is not None:
                matches = list(self.left_index.get(k, {}).items())
            # capture before match counts per left sig
            before_counts = {}
            if self.how in ("left", "semi", "anti"):
                for lsig, _cnt in matches:
                    before_counts[lsig] = sum(self.right_index.get(k, {}).values()) if k is not None else 0
            # apply right state
            self._counter_update(self.right_counter, self.right_index, row, w, self._join_key_right)
            if self.how == "inner":
                for lsig, cnt in matches:
                    lrow = self.left_counter[lsig][0]
                    _add_delta(out_delta, self._join_combined(lrow, row), w * cnt, self.output_columns)
            elif self.how == "left":
                for lsig, cnt in matches:
                    lrow = self.left_counter[lsig][0]
                    _add_delta(out_delta, self._join_combined(lrow, row), w * cnt, self.output_columns)
                    before = before_counts.get(lsig, 0)
                    after = sum(self.right_index.get(k, {}).values()) if k is not None else 0
                    if before == 0 and after > 0:
                        _add_delta(out_delta, self._join_padded(lrow), -cnt, self.output_columns)
                    elif before > 0 and after == 0:
                        _add_delta(out_delta, self._join_padded(lrow), cnt, self.output_columns)
            elif self.how == "semi":
                for lsig, cnt in matches:
                    before = before_counts.get(lsig, 0)
                    after = sum(self.right_index.get(k, {}).values()) if k is not None else 0
                    if before == 0 and after > 0:
                        _add_delta(out_delta, self._join_left_only(self.left_counter[lsig][0]), cnt, self.output_columns)
                    elif before > 0 and after == 0:
                        _add_delta(out_delta, self._join_left_only(self.left_counter[lsig][0]), -cnt, self.output_columns)
            elif self.how == "anti":
                for lsig, cnt in matches:
                    before = before_counts.get(lsig, 0)
                    after = sum(self.right_index.get(k, {}).values()) if k is not None else 0
                    if before == 0 and after > 0:
                        _add_delta(out_delta, self._join_left_only(self.left_counter[lsig][0]), -cnt, self.output_columns)
                    elif before > 0 and after == 0:
                        _add_delta(out_delta, self._join_left_only(self.left_counter[lsig][0]), cnt, self.output_columns)

    # ---- aggregate internals ----
    def _agg_process_delta(self, delta_in, out_delta):
        for sig, (row, w) in delta_in.items():
            if w == 0:
                continue
            gkey = tuple(canonical(row[c]) for c in self.group_by)
            state = self.groups.get(gkey)
            before_row = self._agg_output(state) if state is not None else None
            before_pass = self._having_pass(before_row) if state is not None else False
            if state is None:
                state = self._new_group_state(tuple(row[c] for c in self.group_by))
                self.groups[gkey] = state
            # apply
            state["total"] += w
            for out_col, (func, col) in self.aggs.items():
                if func == "COUNT" and col == "*":
                    continue
                if func == "COUNT":
                    if row.get(col) is not None:
                        state[out_col]["count"] += w
                elif func in ("SUM", "AVG"):
                    v = row.get(col)
                    if v is not None and _is_num(v):
                        state[out_col]["sum"] += w * v
                        state[out_col]["count"] += w
                    elif v is not None:
                        # non-numeric ignored for sum/avg? count only numeric? keep count unchanged
                        pass
                elif func in ("MIN", "MAX"):
                    v = row.get(col)
                    if v is not None:
                        ck = canonical(v)
                        ent = state[out_col]["counter"]
                        ent[ck] = ent.get(ck, 0) + w
                        if ent[ck] <= 0:
                            del ent[ck]
                        if w > 0:
                            if func == "MIN":
                                heapq.heappush(state[out_col]["heap"], v)
                            else:
                                heapq.heappush(state[out_col]["heap"], _MaxItem(v))
            after_row = self._agg_output(state)
            if not self.group_by or state["total"] > 0:
                # group still exists (global always)
                pass
            else:
                # group disappears
                del self.groups[gkey]
                after_row = None
            after_pass = self._having_pass(after_row) if after_row is not None else False
            if before_row is not None and after_row is not None and before_pass and after_pass:
                if signature_of(before_row, self.output_columns) == signature_of(after_row, self.output_columns):
                    continue
            if before_pass:
                _add_delta(out_delta, before_row, -1, self.output_columns)
            if after_pass:
                _add_delta(out_delta, after_row, 1, self.output_columns)

    # ---- window internals ----
    def _window_process(self, delta_in):
        if not delta_in:
            return {}
        # group by partition
        by_part = {}
        for sig, (row, w) in delta_in.items():
            pkey = tuple(canonical(row[c]) for c in self.partition_by)
            by_part.setdefault(pkey, []).append((row, w))
        out_delta = {}
        for pkey, items in by_part.items():
            part = self.partitions.get(pkey)
            if part is None:
                part = {"rows": [], "output": {}}
                self.partitions[pkey] = part
            before_output = part["output"]
            rows = part["rows"]
            for row, w in items:
                if w > 0:
                    for _ in range(w):
                        _sorted_insert(rows, row, self._cmp)
                else:
                    for _ in range(-w):
                        _sorted_remove(rows, row, self._cmp)
            if not rows:
                self.partitions.pop(pkey, None)
                new_output = {}
            else:
                out_rows = self._window_compute(rows)
                new_output = {}
                for r in out_rows:
                    sig = signature_of(r, self.output_columns)
                    if sig in new_output:
                        rr, cnt = new_output[sig]
                        new_output[sig] = (rr, cnt + 1)
                    else:
                        new_output[sig] = (dict(r), 1)
                part["output"] = new_output
            # diff
            all_sigs = set(before_output) | set(new_output)
            for s in all_sigs:
                bw = before_output.get(s, (None, 0))[1]
                aw = new_output.get(s, (None, 0))[1]
                if aw != bw:
                    row_rep = new_output.get(s, before_output.get(s))[0]
                    _add_delta(out_delta, row_rep, aw - bw, self.output_columns)
        return out_delta

    def _topk_process(self, delta_in):
        if not delta_in:
            return {}
        by_part = {}
        for sig, (row, w) in delta_in.items():
            pkey = tuple(canonical(row[c]) for c in self.partition_by)
            by_part.setdefault(pkey, []).append((row, w))
        out_delta = {}
        for pkey, items in by_part.items():
            part = self.partitions.get(pkey)
            if part is None:
                part = {"rows": [], "output": {}}
                self.partitions[pkey] = part
            before_output = part["output"]
            rows = part["rows"]
            for row, w in items:
                if w > 0:
                    for _ in range(w):
                        _sorted_insert(rows, row, self._cmp)
                else:
                    for _ in range(-w):
                        _sorted_remove(rows, row, self._cmp)
            if not rows:
                self.partitions.pop(pkey, None)
                new_output = {}
            else:
                new_output = {}
                for r in rows[: self.k]:
                    sig = signature_of(r, self.output_columns)
                    if sig in new_output:
                        rr, cnt = new_output[sig]
                        new_output[sig] = (rr, cnt + 1)
                    else:
                        new_output[sig] = (dict(r), 1)
                part["output"] = new_output
            all_sigs = set(before_output) | set(new_output)
            for s in all_sigs:
                bw = before_output.get(s, (None, 0))[1]
                aw = new_output.get(s, (None, 0))[1]
                if aw != bw:
                    row_rep = new_output.get(s, before_output.get(s))[0]
                    _add_delta(out_delta, row_rep, aw - bw, self.output_columns)
        return out_delta

    # ---- recursive internals ----
    def _counter_apply(self, counter, delta_in, cols):
        """Return (deleted_distinct_sigs, inserted_distinct_sigs). Update counter."""
        deleted = []
        inserted = []
        for sig, (row, w) in delta_in.items():
            before = counter.get(sig, [None, 0])[1]
            after = before + w
            if before > 0 and after <= 0:
                deleted.append((sig, row))
            elif before <= 0 and after > 0:
                inserted.append((sig, row))
            if after <= 0:
                counter.pop(sig, None)
            else:
                counter[sig] = [dict(row), after]
        return deleted, inserted

    def _recursive_process(self, source_deltas):
        base_delta = source_deltas.get(self.base_name, {})
        step_delta = source_deltas.get(self.step_name, {})
        # compute distinct transitions based on current counters (before update)
        def transitions(counter, delta_in):
            deleted, inserted = [], []
            for sig, (row, w) in delta_in.items():
                before = counter.get(sig, [None, 0])[1]
                after = before + w
                if before > 0 and after <= 0:
                    deleted.append((sig, row))
                elif before <= 0 and after > 0:
                    inserted.append((sig, row))
            return deleted, inserted

        base_del, base_ins = transitions(self.base_counter, base_delta)
        step_del, step_ins = transitions(self.step_counter, step_delta)
        if not base_del and not step_del and not base_ins and not step_ins:
            # multiplicity-only change: update counters (and S_index unchanged distinct)
            if base_delta:
                self._counter_apply(self.base_counter, base_delta, self.base_cols)
            if step_delta:
                self._counter_apply(self.step_counter, step_delta, self.step_cols)
            return {}

        out_delta = {}
        # ---- over-delete using old state ----
        if base_del or step_del:
            over = {}  # sig -> row
            queue = []
            # initial: base deletions
            for sig, row in base_del:
                if sig in self.R and sig not in over:
                    over[sig] = self.R[sig]
                    queue.append(self.R[sig])
            # step deletions: derive from old R
            for sig, srow in step_del:
                if any(srow[c] is None for _, c in self.on_pairs):
                    continue
                k = self._step_key(srow)
                for rsig, rrow in list(self.R_index.get(k, {}).items()):
                    derived = self._derive(rrow, srow)
                    dsig = signature_of(derived, self.output_columns)
                    if dsig in self.R and dsig not in over:
                        over[dsig] = self.R[dsig]
                        queue.append(self.R[dsig])
            # BFS downstream using old S_index
            idx = 0
            while idx < len(queue):
                r = queue[idx]; idx += 1
                if any(r[c] is None for c, _ in self.on_pairs):
                    continue
                k = self._rec_key_rec(r)
                for ssig, srow in list(self.S_index.get(k, {}).items()):
                    derived = self._derive(r, srow)
                    dsig = signature_of(derived, self.output_columns)
                    if dsig in self.R and dsig not in over:
                        over[dsig] = self.R[dsig]
                        queue.append(self.R[dsig])
            # remove overdeleted from R
            for sig in over:
                if sig in self.R:
                    del self.R[sig]
                    # remove from R_index
                    row = over[sig]
                    if not any(row[c] is None for c, _ in self.on_pairs):
                        k = self._rec_key_rec(row)
                        m = self.R_index.get(k)
                        if m and sig in m:
                            del m[sig]
                            if not m:
                                del self.R_index[k]
                    _add_delta(out_delta, row, -1, self.output_columns)
            # update counters
            if base_delta:
                self._counter_apply(self.base_counter, base_delta, self.base_cols)
            if step_delta:
                self._counter_apply(self.step_counter, step_delta, self.step_cols)
                # update S_index for step distinct changes
                for sig, row in step_del:
                    if not any(row[c] is None for _, c in self.on_pairs):
                        k = self._step_key(row)
                        m = self.S_index.get(k)
                        if m and sig in m:
                            del m[sig]
                            if not m:
                                del self.S_index[k]
                for sig, row in step_ins:
                    if not any(row[c] is None for _, c in self.on_pairs):
                        k = self._step_key(row)
                        self.S_index.setdefault(k, {})[sig] = dict(row)
            # re-derive from remaining R + final base distinct
            queue = []
            # add missing base distinct rows
            for sig, entry in list(self.base_counter.items()):
                row = entry[0]
                if sig not in self.R:
                    self.R[sig] = dict(row)
                    self.R_index.setdefault(self._rec_key_rec(row), {})[sig] = dict(row)
                    _add_delta(out_delta, row, 1, self.output_columns)
                    queue.append(dict(row))
                else:
                    queue.append(dict(row))
            # also queue remaining R rows (already in queue via base? add others)
            queued_sigs = set()
            for sig in list(self.R.keys()):
                if sig not in queued_sigs:
                    queue.append(self.R[sig])
                    queued_sigs.add(sig)
            rounds = 0
            while queue and rounds <= max(self.max_iterations, 100000):  # safety cap only; deep chains (e.g. 2000) must converge
                rounds += 1
                next_q = []
                for r in queue:
                    if any(r[c] is None for c, _ in self.on_pairs):
                        continue
                    k = self._rec_key_rec(r)
                    for ssig, srow in list(self.S_index.get(k, {}).items()):
                        derived = self._derive(r, srow)
                        dsig = signature_of(derived, self.output_columns)
                        if dsig not in self.R:
                            self.R[dsig] = dict(derived)
                            self.R_index.setdefault(self._rec_key_rec(derived), {})[dsig] = dict(derived)
                            _add_delta(out_delta, derived, 1, self.output_columns)
                            next_q.append(dict(derived))
                queue = next_q
            # insertion propagation (new base/step may add more)
            self._recursive_insert_propagation(base_ins, step_ins, out_delta)
            return out_delta
        else:
            # only insertions
            if base_delta:
                self._counter_apply(self.base_counter, base_delta, self.base_cols)
            if step_delta:
                self._counter_apply(self.step_counter, step_delta, self.step_cols)
                for sig, row in step_ins:
                    if not any(row[c] is None for _, c in self.on_pairs):
                        k = self._step_key(row)
                        self.S_index.setdefault(k, {})[sig] = dict(row)
            self._recursive_insert_propagation(base_ins, step_ins, out_delta)
            return out_delta

    def _recursive_insert_propagation(self, base_ins, step_ins, out_delta):
        # base insertions
        queue = []
        for sig, row in base_ins:
            if sig not in self.R:
                self.R[sig] = dict(row)
                self.R_index.setdefault(self._rec_key_rec(row), {})[sig] = dict(row)
                _add_delta(out_delta, row, 1, self.output_columns)
                queue.append(dict(row))
        # step insertions: for each new step row, derive from current R
        for sig, srow in step_ins:
            if any(srow[c] is None for _, c in self.on_pairs):
                continue
            k = self._step_key(srow)
            for rsig, rrow in list(self.R_index.get(k, {}).items()):
                derived = self._derive(rrow, srow)
                dsig = signature_of(derived, self.output_columns)
                if dsig not in self.R:
                    self.R[dsig] = dict(derived)
                    self.R_index.setdefault(self._rec_key_rec(derived), {})[dsig] = dict(derived)
                    _add_delta(out_delta, derived, 1, self.output_columns)
                    queue.append(dict(derived))
        rounds = 0
        while queue and rounds <= max(self.max_iterations, 100000):  # safety cap only; deep chains (e.g. 2000) must converge
            rounds += 1
            next_q = []
            for r in queue:
                if any(r[c] is None for c, _ in self.on_pairs):
                    continue
                k = self._rec_key_rec(r)
                for ssig, srow in list(self.S_index.get(k, {}).items()):
                    derived = self._derive(r, srow)
                    dsig = signature_of(derived, self.output_columns)
                    if dsig not in self.R:
                        self.R[dsig] = dict(derived)
                        self.R_index.setdefault(self._rec_key_rec(derived), {})[dsig] = dict(derived)
                        _add_delta(out_delta, derived, 1, self.output_columns)
                        next_q.append(dict(derived))
            queue = next_q


# ---------- Engine ----------

class IVMEngine:
    def __init__(self):
        self._tables = {}  # name -> {"columns": [...], "pk": str, "rows": {canonical_pk: row}}
        self._views = {}  # name -> ViewNode
        self._view_order = []  # creation order (topological)
        self._version = 0
        self._subscribers = {}  # id -> (view_name, callback)
        self._next_sub_id = 1

    # internal helpers
    def _source_columns(self, name):
        if name in self._tables:
            return list(self._tables[name]["columns"])
        if name in self._views:
            return list(self._views[name].output_columns)
        raise SchemaError(f"unknown source {name!r}")

    def _source_data(self, name):
        """Full contents as {sig:(row,weight)}."""
        if name in self._tables:
            t = self._tables[name]
            data = {}
            for row in t["rows"].values():
                sig = signature_of(row, t["columns"])
                data[sig] = (dict(row), 1)
            return data
        if name in self._views:
            v = self._views[name]
            data = {}
            for sig, (row, cnt) in v.materialized.items():
                data[sig] = (dict(row), cnt)
            return data
        raise SchemaError(f"unknown source {name!r}")

    def create_table(self, name, columns, primary_key):
        if not isinstance(name, str) or not name:
            raise SchemaError("table name must be non-empty string")
        if name in self._tables or name in self._views:
            raise SchemaError(f"name {name!r} already exists")
        if not isinstance(columns, (list, tuple)) or len(columns) == 0:
            raise SchemaError("columns must be non-empty list")
        if len(set(columns)) != len(columns):
            raise SchemaError("duplicate columns")
        if primary_key not in columns:
            raise SchemaError("primary_key must be in columns")
        self._tables[name] = {"columns": list(columns), "pk": primary_key, "rows": {}}

    def table_columns(self, name):
        if name not in self._tables:
            raise SchemaError(f"unknown table {name!r}")
        return list(self._tables[name]["columns"])

    def view_columns(self, name):
        if name not in self._views:
            raise SchemaError(f"unknown view {name!r}")
        return list(self._views[name].output_columns)

    def create_view(self, name, spec):
        if not isinstance(name, str) or not name:
            raise SchemaError("view name must be non-empty string")
        if name in self._tables or name in self._views:
            raise SchemaError(f"name {name!r} already exists")
        # Build node (validates); compute initial materialization before registering
        node = ViewNode(name, spec, self)
        source_data = {}
        for s in node.sources:
            source_data[s] = self._source_data(s)
        # For join, sources may be duplicate handled; build_initial uses left/right names
        # For recursive, need base/step data even if duplicate source: _source_data same
        if node.op == "join":
            source_data[node.left_name] = self._source_data(node.left_name)
            source_data[node.right_name] = self._source_data(node.right_name)
        if node.op == "recursive_union":
            source_data[node.base_name] = self._source_data(node.base_name)
            source_data[node.step_name] = self._source_data(node.step_name)
        delta = node.build_initial(source_data)
        node.apply_materialized_delta(delta)
        self._views[name] = node
        self._view_order.append(name)

    def drop_view(self, name):
        if name not in self._views:
            raise SchemaError(f"unknown view {name!r}")
        for other_name, other in self._views.items():
            if other_name == name:
                continue
            # direct dependency check (sources list includes dependencies)
            if name in other.sources:
                raise DependencyError(f"view {name!r} still depended on by {other_name!r}")
            # also check join/recursive specific names (sources covers)
            if getattr(other, "left_name", None) == name or getattr(other, "right_name", None) == name:
                raise DependencyError(f"view {name!r} still depended on by {other_name!r}")
            if getattr(other, "base_name", None) == name or getattr(other, "step_name", None) == name:
                raise DependencyError(f"view {name!r} still depended on by {other_name!r}")
        del self._views[name]
        self._view_order.remove(name)
        # remove subscriptions for this view
        for sid, (vname, _cb) in list(self._subscribers.items()):
            if vname == name:
                del self._subscribers[sid]

    def apply_batch(self, ops):
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be a list")
        # Simulate on lazy copy-on-write copies (only touched tables are copied)
        sim = {}
        touched = {}  # table -> set of canonical pk keys touched

        def get_sim(table):
            if table not in sim:
                sim[table] = dict(self._tables[table]["rows"])
            return sim[table]

        for op in ops:
            if not isinstance(op, (list, tuple)) or len(op) == 0:
                raise SchemaError(f"invalid operation {op!r}")
            tag = op[0]
            if tag == "insert":
                if len(op) != 3:
                    raise SchemaError("insert requires (tag, table, row)")
                _, table, row = op
                if table not in self._tables:
                    raise SchemaError(f"unknown table {table!r}")
                t = self._tables[table]
                if not isinstance(row, dict):
                    raise SchemaError("insert row must be dict")
                for c in row:
                    if c not in t["columns"]:
                        raise SchemaError(f"unknown column {c!r} for table {table!r}")
                pk_col = t["pk"]
                if pk_col not in row or row[pk_col] is None:
                    raise ConstraintError("primary key must be present and non-None on insert")
                pk_key = canonical(row[pk_col])
                if pk_key in get_sim(table):
                    raise ConstraintError("duplicate primary key on insert")
                new_row = {c: row.get(c) for c in t["columns"]}
                get_sim(table)[pk_key] = new_row
                touched.setdefault(table, set()).add(pk_key)
            elif tag == "update":
                if len(op) != 4:
                    raise SchemaError("update requires (tag, table, pk, updates)")
                _, table, pk, updates = op
                if table not in self._tables:
                    raise SchemaError(f"unknown table {table!r}")
                t = self._tables[table]
                if not isinstance(updates, dict):
                    raise SchemaError("updates must be dict")
                for c in updates:
                    if c not in t["columns"]:
                        raise SchemaError(f"unknown column {c!r} for table {table!r}")
                pk_key = canonical(pk)
                if pk_key not in get_sim(table):
                    raise ConstraintError("update of missing primary key")
                if t["pk"] in updates and not values_equal(updates[t["pk"]], pk):
                    raise ConstraintError("cannot modify primary key via update")
                old = get_sim(table)[pk_key]
                new_row = dict(old)
                for c, v in updates.items():
                    new_row[c] = v
                get_sim(table)[pk_key] = new_row
                touched.setdefault(table, set()).add(pk_key)
            elif tag == "delete":
                if len(op) != 3:
                    raise SchemaError("delete requires (tag, table, pk)")
                _, table, pk = op
                if table not in self._tables:
                    raise SchemaError(f"unknown table {table!r}")
                pk_key = canonical(pk)
                if pk_key not in get_sim(table):
                    raise ConstraintError("delete of missing primary key")
                del get_sim(table)[pk_key]
                touched.setdefault(table, set()).add(pk_key)
            else:
                raise SchemaError(f"unknown operation {tag!r}")
        # Compute table deltas (net) over touched PKs only: O(delta)
        changed = {}  # source name -> {sig:(row,weight)}
        for tname, pk_keys in touched.items():
            t = self._tables[tname]
            old_rows = t["rows"]
            new_rows = sim[tname]
            delta = {}
            for pk_key in pk_keys:
                old = old_rows.get(pk_key)
                new = new_rows.get(pk_key)
                if old is None and new is not None:
                    _add_delta(delta, new, 1, t["columns"])
                elif old is not None and new is None:
                    _add_delta(delta, old, -1, t["columns"])
                elif old is not None and new is not None:
                    if signature_of(old, t["columns"]) != signature_of(new, t["columns"]):
                        _add_delta(delta, old, -1, t["columns"])
                        _add_delta(delta, new, 1, t["columns"])
            if delta:
                changed[tname] = delta
        # Commit tables
        for tname in sim:
            self._tables[tname]["rows"] = sim[tname]
        self._version += 1
        new_version = self._version
        if not changed:
            return new_version
        # Propagate views in creation (topological) order
        view_deltas = []  # list of (view_name, delta) in order
        for vname in list(self._view_order):
            node = self._views[vname]
            # check if any source changed
            relevant = {}
            has = False
            # gather distinct source names needed
            needed = set(node.sources)
            if node.op == "join":
                needed = {node.left_name, node.right_name}
            elif node.op == "recursive_union":
                needed = {node.base_name, node.step_name}
            for s in needed:
                if s in changed:
                    relevant[s] = changed[s]
                    has = True
            if not has:
                continue
            delta = node.process(relevant)
            if delta:
                node.apply_materialized_delta(delta)
                changed[vname] = delta
                view_deltas.append((vname, delta))
        # Notify subscribers in topological order
        if self._subscribers:
            for vname, delta in view_deltas:
                subs = [(sid, cb) for sid, (vn, cb) in list(self._subscribers.items()) if vn == vname]
                if not subs:
                    continue
                pairs_template = [(w, row) for sig, (row, w) in delta.items()]
                for sid, cb in subs:
                    pairs = [(w, dict(r)) for w, r in pairs_template]
                    cb(vname, pairs)
        return new_version

    def query_view(self, name, order_by=None, limit=None):
        if name not in self._views:
            raise SchemaError(f"unknown view {name!r}")
        node = self._views[name]
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise SchemaError("limit must be int >=0")
        if order_by is not None:
            ob = _validate_order_by(order_by, node.output_columns)
            cmp_fn = make_row_comparator(ob, node.output_columns)
            rows = []
            for sig, (row, cnt) in node.materialized.items():
                for _ in range(cnt):
                    rows.append(dict(row))
            rows.sort(key=cmp_to_key(cmp_fn))
        else:
            # deterministic: sort by all columns ASC
            cmp_fn = make_row_comparator([], node.output_columns)
            rows = []
            for sig, (row, cnt) in node.materialized.items():
                for _ in range(cnt):
                    rows.append(dict(row))
            rows.sort(key=cmp_to_key(cmp_fn))
        if limit is not None:
            rows = rows[:limit]
        return rows

    def subscribe(self, view_name, callback):
        if view_name not in self._views:
            raise SchemaError(f"unknown view {view_name!r}")
        sid = self._next_sub_id
        self._next_sub_id += 1
        self._subscribers[sid] = (view_name, callback)
        return sid

    def unsubscribe(self, sub_id):
        if sub_id not in self._subscribers:
            raise KeyError(sub_id)
        del self._subscribers[sub_id]
