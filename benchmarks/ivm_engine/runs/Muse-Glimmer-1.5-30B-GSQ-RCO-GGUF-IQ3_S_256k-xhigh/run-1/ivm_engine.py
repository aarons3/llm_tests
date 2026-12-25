import bisect
import copy

__all__ = [
    "IVMEngine",
    "IVMError",
    "SchemaError",
    "ConstraintError",
    "DependencyError",
]


class IVMError(Exception):
    pass


class SchemaError(IVMError):
    pass


class ConstraintError(IVMError):
    pass


class DependencyError(IVMError):
    pass


# ---------- helpers ----------

def _is_int(x):
    return isinstance(x, int) and not isinstance(x, bool)


def _canon(v):
    if v is None:
        return (0,)
    if isinstance(v, bool):
        return (1, v)
    if isinstance(v, int):
        return (2, v)
    if isinstance(v, float):
        if v == 0.0:
            return (2, 0.0)
        return (2, v)
    if isinstance(v, str):
        return (3, v)
    # other hashable scalars
    try:
        hash(v)
    except Exception:
        return (5, repr(v))
    return (4, v)


def _canon_row(row):
    out = []
    for v in row:
        if v is None:
            out.append((0,))
        elif type(v) is bool:
            out.append((1, v))
        elif type(v) is int:
            out.append((2, v))
        elif type(v) is float:
            out.append((2, 0.0 if v == 0.0 else v))
        elif type(v) is str:
            out.append((3, v))
        else:
            out.append(_canon(v))
    return tuple(out)


def _value_equal(a, b):
    if a is None or b is None:
        return False
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    if type(a) != type(b):
        return False
    return a == b


_PRED_OPS = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}


def _eval_pred(value, op, val):
    if op == "IS NULL":
        return value is None
    if op == "IS NOT NULL":
        return value is not None
    if value is None:
        return False
    if op == "IN":
        for cand in val:
            if _value_equal(value, cand):
                return True
        return False
    if val is None:
        return False
    if op == "=":
        return _value_equal(value, val)
    if op == "!=":
        return not _value_equal(value, val)
    # ordering ops
    try:
        if isinstance(value, bool) or isinstance(val, bool):
            if not (isinstance(value, bool) and isinstance(val, bool)):
                return False
        elif isinstance(value, (int, float)) and isinstance(val, (int, float)):
            pass
        elif type(value) != type(val):
            return False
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


def _validate_predicates(preds, allowed_cols, what="predicate"):
    if not isinstance(preds, (list, tuple)):
        raise SchemaError(f"{what} must be a list")
    out = []
    for p in preds:
        if not isinstance(p, (list, tuple)) or len(p) != 3:
            raise SchemaError(f"invalid {what}: {p!r}")
        col, op, val = p
        if not isinstance(col, str) or col not in allowed_cols:
            raise SchemaError(f"unknown column in {what}: {col!r}")
        if not isinstance(op, str) or op not in _PRED_OPS:
            raise SchemaError(f"invalid predicate operator: {op!r}")
        if op == "IN":
            try:
                iter(val)
            except Exception:
                raise SchemaError("IN predicate requires iterable value")
            # materialise copy (string is iterable, accept as-is converted to tuple)
            try:
                val = tuple(copy.deepcopy(list(val)))
            except Exception:
                raise SchemaError("IN predicate requires iterable value")
        else:
            val = copy.deepcopy(val)
        out.append((col, op, val))
    return out


def _validate_expr(expr, allowed_cols):
    # returns normalized tuple expr
    if isinstance(expr, str):
        if expr not in allowed_cols:
            raise SchemaError(f"unknown column in expression: {expr!r}")
        return ("col", expr)
    if isinstance(expr, (list, tuple)):
        if len(expr) == 0 or not isinstance(expr[0], str):
            raise SchemaError(f"invalid expression: {expr!r}")
        op = expr[0]
        if op == "col":
            if len(expr) != 2 or not isinstance(expr[1], str) or expr[1] not in allowed_cols:
                raise SchemaError(f"invalid col expression: {expr!r}")
            return ("col", expr[1])
        if op == "lit":
            if len(expr) != 2:
                raise SchemaError(f"invalid lit expression: {expr!r}")
            return ("lit", copy.deepcopy(expr[1]))
        if op in ("add", "sub", "mul", "div"):
            if len(expr) != 3:
                raise SchemaError(f"invalid {op} expression: {expr!r}")
            return (op, _validate_expr(expr[1], allowed_cols), _validate_expr(expr[2], allowed_cols))
        if op == "coalesce":
            if len(expr) < 2:
                raise SchemaError("coalesce requires at least 1 argument")
            return ("coalesce",) + tuple(_validate_expr(e, allowed_cols) for e in expr[1:])
        raise SchemaError(f"invalid expression operator: {op!r}")
    raise SchemaError(f"invalid expression: {expr!r}")


def _eval_expr(expr, row_dict):
    op = expr[0]
    if op == "col":
        return row_dict[expr[1]]
    if op == "lit":
        return copy.deepcopy(expr[1])
    if op in ("add", "sub", "mul", "div"):
        a = _eval_expr(expr[1], row_dict)
        b = _eval_expr(expr[2], row_dict)
        if a is None or b is None:
            return None
        try:
            if op == "add":
                return a + b
            if op == "sub":
                return a - b
            if op == "mul":
                return a * b
            # div
            if b == 0:
                return None
            return float(a / b)
        except Exception:
            return None
    if op == "coalesce":
        for sub in expr[1:]:
            v = _eval_expr(sub, row_dict)
            if v is not None:
                return v
        return None
    raise SchemaError(f"invalid expression operator: {op!r}")


class _Desc:
    __slots__ = ("v",)

    def __init__(self, v):
        self.v = v

    def __eq__(self, other):
        if not isinstance(other, _Desc):
            return NotImplemented
        return self.v == other.v

    def __lt__(self, other):
        if not isinstance(other, _Desc):
            return NotImplemented
        return other.v < self.v

    def __le__(self, other):
        if not isinstance(other, _Desc):
            return NotImplemented
        return other.v <= self.v

    def __gt__(self, other):
        if not isinstance(other, _Desc):
            return NotImplemented
        return other.v > self.v

    def __ge__(self, other):
        if not isinstance(other, _Desc):
            return NotImplemented
        return other.v >= self.v

    def __hash__(self):
        return hash(self.v)


def _make_sort_key(schema, order_by):
    """order_by: list of (col, 'ASC'/'DESC') normalized uppercase.
    Returns function row_tuple -> key tuple."""
    idxs = []
    for col, direction in order_by:
        idxs.append((schema.index(col), direction))
    used = {c for c, _ in order_by}
    tie_idxs = [i for i, c in enumerate(schema) if c not in used]

    def key_fn(row):
        parts = []
        for idx, direction in idxs:
            v = row[idx]
            if direction == "ASC":
                parts.append((1 if v is None else 0, v if v is not None else 0))
            else:  # DESC: None first
                parts.append((0 if v is None else 1, _Desc(v) if v is not None else _Desc(0)))
        for idx in tie_idxs:
            v = row[idx]
            parts.append((1 if v is None else 0, v if v is not None else 0))
        parts.append(_canon_row(row))
        return tuple(parts)

    return key_fn


class _Table:
    __slots__ = ("name", "columns", "primary_key", "pk_idx", "rows")

    def __init__(self, name, columns, primary_key):
        self.name = name
        self.columns = list(columns)
        self.primary_key = primary_key
        self.pk_idx = self.columns.index(primary_key)
        self.rows = {}  # canon(pk) -> row tuple


class _AggState:
    __slots__ = ("func", "col_idx", "count_non_none", "sum_value", "distinct_counts", "distinct_sorted", "distinct_rep")

    def __init__(self, func, col_idx):
        self.func = func
        self.col_idx = col_idx
        self.count_non_none = 0
        self.sum_value = 0
        self.distinct_counts = {}
        self.distinct_sorted = []
        self.distinct_rep = {}


class _GroupState:
    __slots__ = ("count_star", "group_values", "agg_states")

    def __init__(self, group_values, agg_specs):
        self.count_star = 0
        self.group_values = tuple(group_values)
        self.agg_states = [_AggState(f, ci) for (f, ci) in agg_specs]


class _View:
    __slots__ = (
        "name", "op", "schema", "bag", "sources", "aux",
    )

    def __init__(self, name, op, schema, sources):
        self.name = name
        self.op = op
        self.schema = list(schema)
        self.bag = {}  # canon_row -> [mult, row_tuple]
        self.sources = list(sources)
        self.aux = {}


class IVMEngine:
    def __init__(self):
        self._tables = {}
        self._views = {}
        self._view_order = []  # creation order, topological
        self._dependents = {}  # source name -> set(view names)
        self._version = 0
        self._next_sub_id = 1
        self._subs = {}  # sub_id -> (view_name, callback)
        self._view_subs = {}  # view_name -> list of sub_ids

    # ----- basic schema -----
    def create_table(self, name, columns, primary_key):
        if not isinstance(name, str) or not name:
            raise SchemaError("invalid table name")
        if name in self._tables or name in self._views:
            raise SchemaError(f"name already exists: {name!r}")
        if not isinstance(columns, (list, tuple)) or len(columns) == 0:
            raise SchemaError("columns must be non-empty list")
        cols = list(columns)
        for c in cols:
            if not isinstance(c, str) or not c:
                raise SchemaError(f"invalid column name: {c!r}")
        if len(set(cols)) != len(cols):
            raise SchemaError("duplicate columns")
        if primary_key not in cols:
            raise SchemaError("primary_key not in columns")
        self._tables[name] = _Table(name, cols, primary_key)

    def table_columns(self, name):
        if not isinstance(name, str) or name not in self._tables:
            raise SchemaError(f"unknown table: {name!r}")
        return list(self._tables[name].columns)

    def view_columns(self, name):
        if not isinstance(name, str) or name not in self._views:
            raise SchemaError(f"unknown view: {name!r}")
        return list(self._views[name].schema)

    def _source_schema(self, name):
        if isinstance(name, str) and name in self._tables:
            return list(self._tables[name].columns)
        if isinstance(name, str) and name in self._views:
            return list(self._views[name].schema)
        raise SchemaError(f"unknown source: {name!r}")

    def _source_rows(self, name):
        """Yield (row_tuple, multiplicity) for current state."""
        if name in self._tables:
            for row in self._tables[name].rows.values():
                yield row, 1
        elif name in self._views:
            for mult, row in self._views[name].bag.values():
                yield row, mult
        else:
            raise SchemaError(f"unknown source: {name!r}")

    def _bag_from_counts(self, counts):
        """counts: dict canon -> [mult, row] already filtered."""
        return counts

    # ----- apply_batch -----
    def apply_batch(self, ops):
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be a list")
        snapshots = {}  # (table_name, canon_pk) -> (existed, row_or_None)

        def snapshot(table_name, pk_canon):
            key = (table_name, pk_canon)
            if key not in snapshots:
                rows = self._tables[table_name].rows
                if pk_canon in rows:
                    snapshots[key] = (True, rows[pk_canon])
                else:
                    snapshots[key] = (False, None)

        def rollback():
            for (table_name, pk_canon), (existed, row) in snapshots.items():
                rows = self._tables[table_name].rows
                if existed:
                    rows[pk_canon] = row
                else:
                    rows.pop(pk_canon, None)

        try:
            for op in ops:
                if not isinstance(op, (tuple, list)) or len(op) == 0:
                    raise SchemaError(f"invalid operation: {op!r}")
                tag = op[0]
                if tag == "insert":
                    if len(op) != 3:
                        raise SchemaError("invalid insert operation")
                    _, table_name, row_in = op
                    if not isinstance(table_name, str) or table_name not in self._tables:
                        raise SchemaError(f"unknown table: {table_name!r}")
                    tbl = self._tables[table_name]
                    if not isinstance(row_in, dict):
                        raise SchemaError("insert row must be dict")
                    for k in row_in:
                        if k not in tbl.columns:
                            raise SchemaError(f"unknown column: {k!r}")
                    if tbl.primary_key not in row_in or row_in[tbl.primary_key] is None:
                        raise ConstraintError("missing or None primary key on insert")
                    pk_val = row_in[tbl.primary_key]
                    pk_canon = _canon(pk_val)
                    if pk_canon in tbl.rows:
                        raise ConstraintError("duplicate primary key on insert")
                    snapshot(table_name, pk_canon)
                    row_tuple = tuple(row_in.get(c, None) for c in tbl.columns)
                    tbl.rows[pk_canon] = row_tuple
                elif tag == "update":
                    if len(op) != 4:
                        raise SchemaError("invalid update operation")
                    _, table_name, pk_val, updates = op
                    if not isinstance(table_name, str) or table_name not in self._tables:
                        raise SchemaError(f"unknown table: {table_name!r}")
                    tbl = self._tables[table_name]
                    if not isinstance(updates, dict):
                        raise SchemaError("updates must be dict")
                    for k in updates:
                        if k not in tbl.columns:
                            raise SchemaError(f"unknown column: {k!r}")
                    pk_canon = _canon(pk_val)
                    if pk_canon not in tbl.rows:
                        raise ConstraintError("missing primary key on update")
                    if tbl.primary_key in updates and _canon(updates[tbl.primary_key]) != pk_canon:
                        raise ConstraintError("cannot modify primary key via update")
                    snapshot(table_name, pk_canon)
                    old_row = tbl.rows[pk_canon]
                    new_row_list = list(old_row)
                    for k, v in updates.items():
                        new_row_list[tbl.columns.index(k)] = v
                    tbl.rows[pk_canon] = tuple(new_row_list)
                elif tag == "delete":
                    if len(op) != 3:
                        raise SchemaError("invalid delete operation")
                    _, table_name, pk_val = op
                    if not isinstance(table_name, str) or table_name not in self._tables:
                        raise SchemaError(f"unknown table: {table_name!r}")
                    tbl = self._tables[table_name]
                    pk_canon = _canon(pk_val)
                    if pk_canon not in tbl.rows:
                        raise ConstraintError("missing primary key on delete")
                    snapshot(table_name, pk_canon)
                    del tbl.rows[pk_canon]
                else:
                    raise SchemaError(f"unknown operation: {tag!r}")
        except IVMError:
            rollback()
            raise
        except Exception:
            rollback()
            raise

        # net deltas per base table
        table_deltas = {}  # name -> dict canon_row -> [weight, row]
        for (table_name, pk_canon), (existed, old_row) in snapshots.items():
            tbl = self._tables[table_name]
            new_exists = pk_canon in tbl.rows
            new_row = tbl.rows[pk_canon] if new_exists else None
            if existed and new_exists:
                if _canon_row(old_row) == _canon_row(new_row):
                    continue
                # -1 old, +1 new
                self._accumulate(table_deltas.setdefault(table_name, {}), -1, old_row)
                self._accumulate(table_deltas.setdefault(table_name, {}), 1, new_row)
            elif existed and not new_exists:
                self._accumulate(table_deltas.setdefault(table_name, {}), -1, old_row)
            elif not existed and new_exists:
                self._accumulate(table_deltas.setdefault(table_name, {}), 1, new_row)
            else:
                continue
        # convert to lists
        table_delta_lists = {k: [(w, row) for w, row in v.values()] for k, v in table_deltas.items() if v}

        if not table_delta_lists:
            self._version += 1
            return self._version

        # Phase 1: compute view deltas in creation (topological) order
        pending = {}  # view_name -> list[(weight,row)]
        source_deltas = dict(table_delta_lists)  # name -> list
        for view_name in list(self._view_order):
            view = self._views.get(view_name)
            if view is None:
                continue
            # gather source deltas
            sd = {}
            all_empty = True
            for src in view.sources:
                lst = source_deltas.get(src, [])
                sd[src] = lst
                if lst:
                    all_empty = False
            if all_empty:
                pending[view_name] = []
                source_deltas[view_name] = []
                continue
            delta = self._compute_view_delta(view, sd)
            # delta already coalesced list
            pending[view_name] = delta
            source_deltas[view_name] = delta

        # Phase 2: apply pending deltas to view bags
        for view_name in list(self._view_order):
            delta = pending.get(view_name)
            if not delta:
                continue
            view = self._views.get(view_name)
            if view is None:
                continue
            for weight, row in delta:
                sig = _canon_row(row)
                entry = view.bag.get(sig)
                if entry is None:
                    if weight > 0:
                        view.bag[sig] = [weight, row]
                    # weight<0 should not happen for new sig
                else:
                    new_mult = entry[0] + weight
                    if new_mult == 0:
                        del view.bag[sig]
                    elif new_mult > 0:
                        entry[0] = new_mult
                        # keep existing rep
                    else:
                        # should not happen
                        del view.bag[sig]

        self._version += 1

        # notifications in topological order
        for view_name in list(self._view_order):
            delta = pending.get(view_name)
            if not delta:
                continue
            sub_ids = list(self._view_subs.get(view_name, []))
            if not sub_ids:
                continue
            for sub_id in sub_ids:
                entry = self._subs.get(sub_id)
                if entry is None or entry[0] != view_name:
                    continue
                callback = entry[1]
                # fresh copies per callback
                payload = [(w, {c: v for c, v in zip(view.schema, row)}) for w, row in delta]
                callback(view_name, payload)
        return self._version

    @staticmethod
    def _accumulate(acc, weight, row):
        sig = _canon_row(row)
        e = acc.get(sig)
        if e is None:
            if weight != 0:
                acc[sig] = [weight, row]
        else:
            e[0] += weight
            if e[0] == 0:
                del acc[sig]

    # ----- view delta dispatch -----
    def _compute_view_delta(self, view, source_deltas):
        op = view.op
        if op == "filter":
            return self._delta_filter(view, source_deltas[view.sources[0]])
        if op == "project":
            return self._delta_project(view, source_deltas[view.sources[0]])
        if op == "distinct":
            return self._delta_distinct(view, source_deltas[view.sources[0]])
        if op == "join":
            return self._delta_join(view, source_deltas[view.sources[0]], source_deltas[view.sources[1]])
        if op == "aggregate":
            return self._delta_aggregate(view, source_deltas[view.sources[0]])
        if op == "union_all":
            acc = {}
            for src in view.sources:
                for w, row in source_deltas.get(src, []):
                    self._accumulate(acc, w, row)
            return [(w, row) for w, row in acc.values()]
        if op == "window":
            return self._delta_window(view, source_deltas[view.sources[0]])
        if op == "top_k":
            return self._delta_top_k(view, source_deltas[view.sources[0]])
        if op == "recursive_union":
            return self._delta_recursive(view, source_deltas[view.sources[0]], source_deltas[view.sources[1]])
        raise SchemaError(f"unknown op {op!r}")

    # ----- filter / project -----
    def _delta_filter(self, view, delta):
        aux = view.aux
        idx_map = aux["idx_map"]  # col -> idx
        preds = aux["preds"]  # list (col, op, val)
        acc = {}
        for w, row in delta:
            ok = True
            for col, op, val in preds:
                if not _eval_pred(row[idx_map[col]], op, val):
                    ok = False
                    break
            if ok:
                self._accumulate(acc, w, row)
        return [(w, row) for w, row in acc.values()]

    def _delta_project(self, view, delta):
        aux = view.aux
        src_schema = aux["src_schema"]
        exprs = aux["exprs"]  # list (out_col, expr) in output order
        acc = {}
        for w, row in delta:
            row_dict = dict(zip(src_schema, row))
            out_row = tuple(_eval_expr(e, row_dict) for _, e in exprs)
            self._accumulate(acc, w, out_row)
        return [(w, row) for w, row in acc.values()]

    def _delta_distinct(self, view, delta):
        # shadow source multiplicities
        shadow = view.aux["shadow"]  # sig -> [mult, row]
        acc = {}
        for w, row in delta:
            sig = _canon_row(row)
            old_entry = shadow.get(sig)
            old_mult = old_entry[0] if old_entry else 0
            new_mult = old_mult + w
            if old_mult == 0 and new_mult > 0:
                self._accumulate(acc, 1, row)
            elif old_mult > 0 and new_mult == 0:
                # use old rep
                self._accumulate(acc, -1, old_entry[1])
            # update shadow
            if new_mult == 0:
                shadow.pop(sig, None)
            elif old_entry is None:
                shadow[sig] = [new_mult, row]
            else:
                old_entry[0] = new_mult
        return [(w, row) for w, row in acc.values()]

    # ----- join -----
    @staticmethod
    def _join_key(row, idxs):
        for i in idxs:
            if row[i] is None:
                return None
        return tuple(_canon(row[i]) for i in idxs)

    def _delta_join(self, view, left_delta, right_delta):
        aux = view.aux
        how = aux["how"]
        l_idx = aux["l_idx"]
        r_idx = aux["r_idx"]
        left_full = aux["left_full"]
        right_full = aux["right_full"]
        left_match = aux["left_match"]  # key -> {sig: [mult,row]}
        right_match = aux["right_match"]

        left_delta_map = {}
        for w, row in left_delta:
            left_delta_map[_canon_row(row)] = (w, row)
        right_delta_map = {}
        for w, row in right_delta:
            right_delta_map[_canon_row(row)] = (w, row)

        # delta key indexes
        def build_delta_key_index(delta_list, idxs):
            d = {}
            for w, row in delta_list:
                k = self._join_key(row, idxs)
                if k is not None:
                    d.setdefault(k, []).append((_canon_row(row), row))
            return d

        l_delta_key = build_delta_key_index(left_delta, l_idx)
        r_delta_key = build_delta_key_index(right_delta, r_idx)

        acc = {}

        def add_out(out_row, diff):
            if diff != 0:
                self._accumulate(acc, diff, out_row)

        if how == "inner":
            visited = set()
            # left deltas
            for w, l_row in left_delta:
                l_sig = _canon_row(l_row)
                l_key = self._join_key(l_row, l_idx)
                old_L = left_full.get(l_sig, [0, None])[0] if l_sig in left_full else 0
                new_L = old_L + w
                if l_key is None:
                    continue
                cand = {}
                for r_sig, (r_mult, r_row) in right_match.get(l_key, {}).items():
                    cand[r_sig] = (r_row, r_mult)
                for r_sig, r_row in r_delta_key.get(l_key, []):
                    if r_sig in cand:
                        cand[r_sig] = (r_row, cand[r_sig][1])
                    else:
                        cand[r_sig] = (r_row, 0)
                for r_sig, (r_row, old_R) in cand.items():
                    if (l_sig, r_sig) in visited:
                        continue
                    visited.add((l_sig, r_sig))
                    new_R = old_R + right_delta_map.get(r_sig, (0, None))[0]
                    diff = new_L * new_R - old_L * old_R
                    if diff != 0:
                        add_out(l_row + r_row, diff)
            for w, r_row in right_delta:
                r_sig = _canon_row(r_row)
                r_key = self._join_key(r_row, r_idx)
                old_R = right_full.get(r_sig, [0, None])[0] if r_sig in right_full else 0
                new_R = old_R + w
                if r_key is None:
                    continue
                cand = {}
                for l_sig, (l_mult, l_row) in left_match.get(r_key, {}).items():
                    cand[l_sig] = (l_row, l_mult)
                for l_sig, l_row in l_delta_key.get(r_key, []):
                    if l_sig in cand:
                        cand[l_sig] = (l_row, cand[l_sig][1])
                    else:
                        cand[l_sig] = (l_row, 0)
                for l_sig, (l_row, old_L) in cand.items():
                    if (l_sig, r_sig) in visited:
                        continue
                    visited.add((l_sig, r_sig))
                    new_L = old_L + left_delta_map.get(l_sig, (0, None))[0]
                    diff = new_L * new_R - old_L * old_R
                    if diff != 0:
                        add_out(l_row + r_row, diff)
        elif how == "left":
            # affected left rows
            affected = {}  # sig -> rep row (prefer delta rep)
            for w, l_row in left_delta:
                affected[_canon_row(l_row)] = l_row
            # old left rows matching right deltas
            for w, r_row in right_delta:
                k = self._join_key(r_row, r_idx)
                if k is None:
                    continue
                for l_sig, (l_mult, l_row) in left_match.get(k, {}).items():
                    if l_sig not in affected:
                        affected[l_sig] = l_row
            pad_len = len(aux["right_schema"])
            for l_sig, l_row in affected.items():
                old_L = left_full.get(l_sig, [0, None])[0] if l_sig in left_full else 0
                new_L = old_L + left_delta_map.get(l_sig, (0, None))[0]
                l_key = self._join_key(l_row, l_idx)
                # old match existence
                old_match = False
                cand_old = {}
                if l_key is not None:
                    for r_sig, (r_mult, r_row) in right_match.get(l_key, {}).items():
                        cand_old[r_sig] = (r_row, r_mult)
                        if r_mult > 0:
                            old_match = True
                # candidates union old + delta
                cand = dict(cand_old)
                if l_key is not None:
                    for r_sig, r_row in r_delta_key.get(l_key, []):
                        if r_sig in cand:
                            cand[r_sig] = (r_row, cand[r_sig][1])
                        else:
                            cand[r_sig] = (r_row, 0)
                new_match = False
                for r_sig, (r_row, old_R) in cand.items():
                    new_R = old_R + right_delta_map.get(r_sig, (0, None))[0]
                    if new_R > 0:
                        new_match = True
                    diff = new_L * new_R - old_L * old_R
                    if diff != 0:
                        add_out(l_row + r_row, diff)
                old_pad = old_L if not old_match else 0
                new_pad = new_L if not new_match else 0
                if new_pad != old_pad:
                    add_out(l_row + (None,) * pad_len, new_pad - old_pad)
        elif how in ("semi", "anti"):
            affected = {}
            for w, l_row in left_delta:
                affected[_canon_row(l_row)] = l_row
            for w, r_row in right_delta:
                k = self._join_key(r_row, r_idx)
                if k is None:
                    continue
                for l_sig, (l_mult, l_row) in left_match.get(k, {}).items():
                    if l_sig not in affected:
                        affected[l_sig] = l_row
            for l_sig, l_row in affected.items():
                old_L = left_full.get(l_sig, [0, None])[0] if l_sig in left_full else 0
                new_L = old_L + left_delta_map.get(l_sig, (0, None))[0]
                l_key = self._join_key(l_row, l_idx)
                old_match = False
                cand_old = {}
                if l_key is not None:
                    for r_sig, (r_mult, r_row) in right_match.get(l_key, {}).items():
                        cand_old[r_sig] = (r_row, r_mult)
                        if r_mult > 0:
                            old_match = True
                cand = dict(cand_old)
                if l_key is not None:
                    for r_sig, r_row in r_delta_key.get(l_key, []):
                        if r_sig in cand:
                            cand[r_sig] = (r_row, cand[r_sig][1])
                        else:
                            cand[r_sig] = (r_row, 0)
                new_match = False
                for r_sig, (r_row, old_R) in cand.items():
                    if old_R + right_delta_map.get(r_sig, (0, None))[0] > 0:
                        new_match = True
                        break
                if how == "semi":
                    old_out = old_L if old_match else 0
                    new_out = new_L if new_match else 0
                else:  # anti
                    old_out = old_L if not old_match else 0
                    new_out = new_L if not new_match else 0
                if new_out != old_out:
                    add_out(l_row, new_out - old_out)
        # update indexes (aux) with deltas
        self._join_update_index(left_full, left_match, left_delta, l_idx)
        self._join_update_index(right_full, right_match, right_delta, r_idx)
        return [(w, row) for w, row in acc.values()]

    @staticmethod
    def _join_update_index(full, match, delta, idxs):
        for w, row in delta:
            sig = _canon_row(row)
            entry = full.get(sig)
            if entry is None:
                if w > 0:
                    full[sig] = [w, row]
            else:
                entry[0] += w
                if entry[0] == 0:
                    del full[sig]
            # match index
            k = None
            for i in idxs:
                if row[i] is None:
                    k = None
                    break
            else:
                k = tuple(_canon(row[i]) for i in idxs)
            if k is None:
                continue
            bucket = match.get(k)
            if bucket is None:
                if w > 0:
                    match[k] = {sig: [w, row]}
                continue
            e = bucket.get(sig)
            if e is None:
                if w > 0:
                    bucket[sig] = [w, row]
            else:
                e[0] += w
                if e[0] == 0:
                    del bucket[sig]
                    if not bucket:
                        del match[k]

    # ----- aggregate -----
    def _agg_output_row(self, view, state):
        aux = view.aux
        group_by = aux["group_by"]
        agg_specs = aux["agg_specs"]  # list (out_col, func, col_idx_or_None)
        if state is None:
            # global empty
            if group_by:
                return None
            # build empty state-like
            vals = []
            for out_col, func, ci in agg_specs:
                if func == "COUNT" and ci is None:
                    vals.append(0)
                elif func == "COUNT":
                    vals.append(0)
                else:
                    vals.append(None)
            return tuple(vals)
        out = list(state.group_values)
        for (out_col, func, ci), st in zip(agg_specs, state.agg_states):
            if func == "COUNT" and ci is None:
                out.append(state.count_star)
            elif func == "COUNT":
                out.append(st.count_non_none)
            elif func == "SUM":
                out.append(st.sum_value if st.count_non_none > 0 else None)
            elif func == "AVG":
                out.append((st.sum_value / st.count_non_none) if st.count_non_none > 0 else None)
            elif func == "MIN":
                out.append(st.distinct_sorted[0] if st.distinct_sorted else None)
            elif func == "MAX":
                out.append(st.distinct_sorted[-1] if st.distinct_sorted else None)
            else:
                out.append(None)
        return tuple(out)

    def _agg_apply_row(self, view, state, row, weight):
        aux = view.aux
        agg_specs = aux["agg_specs"]
        state.count_star += weight
        for (out_col, func, ci), st in zip(agg_specs, state.agg_states):
            if ci is None:  # COUNT *
                continue
            v = row[ci]
            if v is None:
                continue
            st.count_non_none += weight
            if func in ("SUM", "AVG"):
                try:
                    st.sum_value += weight * v
                except Exception:
                    pass
            elif func in ("MIN", "MAX"):
                c = _canon(v)
                cnt = st.distinct_counts.get(c, 0)
                new_cnt = cnt + weight
                if cnt == 0 and new_cnt > 0:
                    st.distinct_counts[c] = new_cnt
                    st.distinct_rep[c] = v
                    bisect.insort(st.distinct_sorted, v)
                elif cnt > 0 and new_cnt == 0:
                    del st.distinct_counts[c]
                    del st.distinct_rep[c]
                    # remove one occurrence from sorted list
                    idx = bisect.bisect_left(st.distinct_sorted, v)
                    if idx < len(st.distinct_sorted) and st.distinct_sorted[idx] == v:
                        del st.distinct_sorted[idx]
                    else:
                        # fallback linear search
                        for i, x in enumerate(st.distinct_sorted):
                            if x == v and _canon(x) == c:
                                del st.distinct_sorted[i]
                                break
                elif new_cnt > 0:
                    st.distinct_counts[c] = new_cnt
                else:
                    # new_cnt <0 shouldn't happen
                    st.distinct_counts[c] = new_cnt

    def _having_passes(self, view, out_row):
        aux = view.aux
        having = aux.get("having")
        if not having:
            return True
        idx_map = aux["out_idx_map"]
        for col, op, val in having:
            if not _eval_pred(out_row[idx_map[col]], op, val):
                return False
        return True

    def _delta_aggregate(self, view, delta):
        aux = view.aux
        groups = aux["groups"]  # key canon tuple -> _GroupState
        group_idx = aux["group_idx"]
        is_global = len(group_idx) == 0
        # group delta rows by key
        by_group = {}
        for w, row in delta:
            key = tuple(_canon(row[i]) for i in group_idx)
            by_group.setdefault(key, []).append((w, row))
        acc = {}
        for key, items in by_group.items():
            old_state = groups.get(key)
            old_row = None
            if is_global or (old_state is not None and old_state.count_star > 0):
                candidate = self._agg_output_row(view, old_state)
                if candidate is not None and self._having_passes(view, candidate):
                    old_row = candidate
            # apply items
            state = old_state
            if state is None:
                # create from first row group values
                gv = tuple(items[0][1][i] for i in group_idx)
                state = _GroupState(gv, [(f, ci) for _, f, ci in aux["agg_specs"]])
                groups[key] = state
            for w, row in items:
                self._agg_apply_row(view, state, row, w)
            if not is_global and state.count_star <= 0:
                groups.pop(key, None)
                new_row = None
            else:
                candidate = self._agg_output_row(view, state)
                if candidate is not None and self._having_passes(view, candidate):
                    new_row = candidate
                else:
                    new_row = None
            if old_row is not None and new_row is not None:
                if _canon_row(old_row) != _canon_row(new_row):
                    self._accumulate(acc, -1, old_row)
                    self._accumulate(acc, 1, new_row)
            elif old_row is not None and new_row is None:
                self._accumulate(acc, -1, old_row)
            elif old_row is None and new_row is not None:
                self._accumulate(acc, 1, new_row)
        return [(w, row) for w, row in acc.values()]

    # ----- window -----
    def _window_outputs(self, view, rows_sorted):
        aux = view.aux
        windows = aux["windows"]  # list (out_col, func, col_idx_or_None)
        order_by = aux["order_by"]  # list (col, dir)
        src_schema = aux["src_schema"]
        order_idxs = [src_schema.index(c) for c, _ in order_by]
        n = len(rows_sorted)
        # peer keys
        peer_keys = [tuple(_canon(r[i]) for i in order_idxs) for r in rows_sorted]
        # running sums per window col needed: compute lazily per distinct col
        out_rows = []
        # precompute running sums for RUNNING_SUM windows
        running = {}
        for out_col, func, ci in windows:
            if func == "RUNNING_SUM":
                arr = []
                s = 0
                seen = False
                for r in rows_sorted:
                    v = r[ci]
                    if v is not None:
                        try:
                            s += v
                            seen = True
                        except Exception:
                            pass
                    arr.append(s if seen else None)
                running[out_col] = arr
        rank_val = 0
        dense_val = 0
        for i, r in enumerate(rows_sorted):
            vals = []
            for out_col, func, ci in windows:
                if func == "ROW_NUMBER":
                    vals.append(i + 1)
                elif func == "RANK":
                    if i == 0 or peer_keys[i] != peer_keys[i - 1]:
                        rank_val = i + 1
                    vals.append(rank_val)
                elif func == "DENSE_RANK":
                    if i == 0 or peer_keys[i] != peer_keys[i - 1]:
                        dense_val += 1
                    vals.append(dense_val)
                elif func == "RUNNING_SUM":
                    vals.append(running[out_col][i])
                elif func == "LAG":
                    vals.append(rows_sorted[i - 1][ci] if i > 0 else None)
                elif func == "LEAD":
                    vals.append(rows_sorted[i + 1][ci] if i + 1 < n else None)
                else:
                    vals.append(None)
            out_rows.append(tuple(r) + tuple(vals))
        return out_rows

    def _partition_key(self, view, row):
        idxs = view.aux["partition_idx"]
        return tuple(_canon(row[i]) for i in idxs)

    def _delta_window(self, view, delta):
        aux = view.aux
        partitions = aux["partitions"]  # key -> [keys_list, rows_list]
        key_fn = aux["key_fn"]
        by_part = {}
        for w, row in delta:
            k = self._partition_key(view, row)
            by_part.setdefault(k, []).append((w, row))
        acc = {}
        for k, items in by_part.items():
            entry = partitions.get(k)
            old_rows = entry[1] if entry else []
            old_outputs = self._window_outputs(view, list(old_rows))
            old_counts = {}
            for out in old_outputs:
                sig = _canon_row(out)
                old_counts[sig] = old_counts.get(sig, 0) + 1
            # apply delta to partition structure
            if entry is None:
                entry = [[], []]
                partitions[k] = entry
            keys_list, rows_list = entry
            for w, row in items:
                if w > 0:
                    for _ in range(w):
                        kkey = key_fn(row)
                        idx = bisect.bisect_left(keys_list, kkey)
                        keys_list.insert(idx, kkey)
                        rows_list.insert(idx, row)
                elif w < 0:
                    for _ in range(-w):
                        kkey = key_fn(row)
                        idx = bisect.bisect_left(keys_list, kkey)
                        # find matching row by canon (bisect_left gives first >=)
                        found = None
                        # search forward from idx while keys equal (Python equality)
                        j = idx
                        while j < len(keys_list) and keys_list[j] == kkey:
                            if _canon_row(rows_list[j]) == _canon_row(row):
                                found = j
                                break
                            j += 1
                        if found is None:
                            # fallback: search whole list
                            for j2, r2 in enumerate(rows_list):
                                if _canon_row(r2) == _canon_row(row):
                                    found = j2
                                    break
                        if found is None:
                            continue
                        del keys_list[found]
                        del rows_list[found]
            if not rows_list:
                partitions.pop(k, None)
                new_outputs = []
            else:
                new_outputs = self._window_outputs(view, list(rows_list))
            new_counts = {}
            new_rep = {}
            for out in new_outputs:
                sig = _canon_row(out)
                new_counts[sig] = new_counts.get(sig, 0) + 1
                if sig not in new_rep:
                    new_rep[sig] = out
            old_rep = {}
            for out in old_outputs:
                sig = _canon_row(out)
                if sig not in old_rep:
                    old_rep[sig] = out
            for sig in set(old_counts) | set(new_counts):
                diff = new_counts.get(sig, 0) - old_counts.get(sig, 0)
                if diff != 0:
                    rep = new_rep.get(sig, old_rep.get(sig))
                    if rep is not None:
                        self._accumulate(acc, diff, rep)
        return [(w, row) for w, row in acc.values()]

    # ----- top_k -----
    def _delta_top_k(self, view, delta):
        aux = view.aux
        partitions = aux["partitions"]
        key_fn = aux["key_fn"]
        k_val = aux["k"]
        by_part = {}
        for w, row in delta:
            pk = self._partition_key(view, row)
            by_part.setdefault(pk, []).append((w, row))
        acc = {}
        for pk, items in by_part.items():
            entry = partitions.get(pk)
            old_rows = entry[1] if entry else []
            old_top = old_rows[:k_val]
            old_counts = {}
            for r in old_top:
                sig = _canon_row(r)
                old_counts[sig] = old_counts.get(sig, 0) + 1
            if entry is None:
                entry = [[], []]
                partitions[pk] = entry
            keys_list, rows_list = entry
            for w, row in items:
                if w > 0:
                    for _ in range(w):
                        kk = key_fn(row)
                        idx = bisect.bisect_left(keys_list, kk)
                        keys_list.insert(idx, kk)
                        rows_list.insert(idx, row)
                elif w < 0:
                    for _ in range(-w):
                        kk = key_fn(row)
                        idx = bisect.bisect_left(keys_list, kk)
                        found = None
                        j = idx
                        while j < len(keys_list) and keys_list[j] == kk:
                            if _canon_row(rows_list[j]) == _canon_row(row):
                                found = j
                                break
                            j += 1
                        if found is None:
                            for j2, r2 in enumerate(rows_list):
                                if _canon_row(r2) == _canon_row(row):
                                    found = j2
                                    break
                        if found is None:
                            continue
                        del keys_list[found]
                        del rows_list[found]
            if not rows_list:
                partitions.pop(pk, None)
                new_top = []
            else:
                new_top = rows_list[:k_val]
            new_counts = {}
            new_rep = {}
            for r in new_top:
                sig = _canon_row(r)
                new_counts[sig] = new_counts.get(sig, 0) + 1
                if sig not in new_rep:
                    new_rep[sig] = r
            old_rep = {}
            for r in old_top:
                sig = _canon_row(r)
                if sig not in old_rep:
                    old_rep[sig] = r
            for sig in set(old_counts) | set(new_counts):
                diff = new_counts.get(sig, 0) - old_counts.get(sig, 0)
                if diff != 0:
                    rep = new_rep.get(sig, old_rep.get(sig))
                    if rep is not None:
                        self._accumulate(acc, diff, rep)
        return [(w, row) for w, row in acc.values()]

    # ----- recursive_union -----
    def _rec_derive(self, view, r_row, s_row):
        aux = view.aux
        combined = {}
        for c, v in zip(aux["base_schema"], r_row):
            combined[aux["rec_prefix"] + c] = v
        for c, v in zip(aux["step_schema"], s_row):
            combined[aux["step_prefix"] + c] = v
        return tuple(_eval_expr(e, combined) for _, e in aux["project_exprs"])

    def _rec_index_add(self, index, row, idxs):
        k = None
        for i in idxs:
            if row[i] is None:
                return
        k = tuple(_canon(row[i]) for i in idxs)
        sig = _canon_row(row)
        bucket = index.get(k)
        if bucket is None:
            index[k] = {sig: row}
        else:
            bucket[sig] = row

    def _rec_index_remove(self, index, row, idxs):
        # determine key from row (if None key, nothing indexed)
        for i in idxs:
            if row[i] is None:
                return
        k = tuple(_canon(row[i]) for i in idxs)
        bucket = index.get(k)
        if not bucket:
            return
        sig = _canon_row(row)
        bucket.pop(sig, None)
        if not bucket:
            index.pop(k, None)

    def _delta_recursive(self, view, base_delta, step_delta):
        aux = view.aux
        B = aux["B"]  # sig -> row (distinct base)
        S = aux["S"]  # sig -> row (distinct step)
        R = aux["R"]  # sig -> row (distinct result)
        S_index = aux["S_index"]  # step key -> {sig: row}
        R_index = aux["R_index"]  # rec key -> {sig: row}
        old_R = dict(R)  # copy

        # distinct transitions
        inserted_base = []  # list (sig,row)
        deleted_base = []
        # Need old source multiplicity: we maintain ??? Instead derive from delta + distinct set?
        # For base/step, distinct old presence is exactly B/S membership.
        # A delta row: if sig in B and weight negative making... but weight may be >1 magnitude?
        # Base source is a table or view; its bag multiplicity for a sig is not tracked in B alone.
        # However B membership tells distinct old. New distinct: old distinct + delta.
        # If weight>0 and sig not in B -> inserted distinct. If weight>0 and sig in B -> no distinct change.
        # If weight<0 and sig in B -> could still be present if old mult>1 and new mult>0.
        # To know, we need old source mult. Maintain shadow counts for base/step sources in aux.
        base_shadow = aux["base_shadow"]  # sig -> [mult,row]
        step_shadow = aux["step_shadow"]
        for w, row in base_delta:
            sig = _canon_row(row)
            old_mult = base_shadow.get(sig, [0, None])[0]
            new_mult = old_mult + w
            if old_mult == 0 and new_mult > 0:
                inserted_base.append((sig, row))
            elif old_mult > 0 and new_mult == 0:
                deleted_base.append((sig, row))
            # update shadow
            if new_mult == 0:
                base_shadow.pop(sig, None)
            elif sig not in base_shadow:
                base_shadow[sig] = [new_mult, row]
            else:
                base_shadow[sig][0] = new_mult
        inserted_step = []
        deleted_step = []
        for w, row in step_delta:
            sig = _canon_row(row)
            old_mult = step_shadow.get(sig, [0, None])[0]
            new_mult = old_mult + w
            if old_mult == 0 and new_mult > 0:
                inserted_step.append((sig, row))
            elif old_mult > 0 and new_mult == 0:
                deleted_step.append((sig, row))
            if new_mult == 0:
                step_shadow.pop(sig, None)
            elif sig not in step_shadow:
                step_shadow[sig] = [new_mult, row]
            else:
                step_shadow[sig][0] = new_mult

        if not inserted_base and not deleted_base and not inserted_step and not deleted_step:
            return []

        # Over-deletion phase (using old S/R indexes)
        over_deleted = []  # sigs
        over_set = set()
        queue = []
        def over_delete(sig):
            if sig in over_set or sig not in R:
                return
            over_set.add(sig)
            over_deleted.append(sig)
            queue.append(sig)
        for sig, row in deleted_base:
            over_delete(sig)
        for sig, row in deleted_step:
            # find R rows matching this step row
            # step key from row
            idxs_step = aux["step_on_idx"]
            # need rec rows matching: use R_index keyed by rec key; step key should equal rec key values
            # Build key from step row values
            if any(row[i] is None for i in idxs_step):
                continue
            k = tuple(_canon(row[i]) for i in idxs_step)
            for r_sig, r_row in list(R_index.get(k, {}).items()):
                derived = self._rec_derive(view, r_row, row)
                d_sig = _canon_row(derived)
                over_delete(d_sig)
        while queue:
            sig = queue.pop(0)
            row = R.get(sig)
            if row is None:
                continue
            # remove from R tentatively (will remove after loop? remove now to avoid requeue)
            # Find matching step rows in old S_index
            idxs_rec = aux["rec_on_idx"]
            if any(row[i] is None for i in idxs_rec):
                continue
            k = tuple(_canon(row[i]) for i in idxs_rec)
            for s_sig, s_row in list(S_index.get(k, {}).items()):
                derived = self._rec_derive(view, row, s_row)
                over_delete(_canon_row(derived))
        # remove over-deleted from R and R_index
        for sig in over_deleted:
            row = R.pop(sig, None)
            if row is not None:
                self._rec_index_remove(R_index, row, aux["rec_on_idx"])

        # Update B and S to new distinct sets
        for sig, row in deleted_base:
            B.pop(sig, None)
        for sig, row in inserted_base:
            B[sig] = row
        for sig, row in deleted_step:
            S.pop(sig, None)
            self._rec_index_remove(S_index, row, aux["step_on_idx"])
        for sig, row in inserted_step:
            S[sig] = row
            self._rec_index_add(S_index, row, aux["step_on_idx"])

        # Re-derivation / forward propagation
        # initial queue of R nodes to expand
        expand_queue = []
        expand_seen = set()
        def enqueue_expand(sig, row):
            if sig not in expand_seen:
                expand_seen.add(sig)
                expand_queue.append((sig, row))

        has_deletion = bool(deleted_base or deleted_step or over_deleted)
        if has_deletion:
            for sig, row in list(R.items()):
                enqueue_expand(sig, row)
            # also base seeds will be added below
        elif inserted_step:
            # R rows matching inserted step rows
            for sig, row in inserted_step:
                if any(row[i] is None for i in aux["step_on_idx"]):
                    continue
                k = tuple(_canon(row[i]) for i in aux["step_on_idx"])
                for r_sig, r_row in list(R_index.get(k, {}).items()):
                    enqueue_expand(r_sig, r_row)
        # add inserted base seeds (and any base rows over-deleted but still in B)
        for sig, row in list(B.items()):
            if sig not in R:
                R[sig] = row
                self._rec_index_add(R_index, row, aux["rec_on_idx"])
                enqueue_expand(sig, row)
        # BFS
        while expand_queue:
            sig, row = expand_queue.pop(0)
            if sig not in R:
                continue
            # row may be stale if removed? R check above
            if any(row[i] is None for i in aux["rec_on_idx"]):
                continue
            k = tuple(_canon(row[i]) for i in aux["rec_on_idx"])
            for s_sig, s_row in list(S_index.get(k, {}).items()):
                derived = self._rec_derive(view, row, s_row)
                d_sig = _canon_row(derived)
                if d_sig not in R:
                    R[d_sig] = derived
                    self._rec_index_add(R_index, derived, aux["rec_on_idx"])
                    enqueue_expand(d_sig, derived)
        # compute delta old_R vs new R
        acc = {}
        for sig, row in old_R.items():
            if sig not in R:
                self._accumulate(acc, -1, row)
        for sig, row in R.items():
            if sig not in old_R:
                self._accumulate(acc, 1, row)
        return [(w, row) for w, row in acc.values()]

    # ----- create_view -----
    def create_view(self, name, spec):
        if not isinstance(name, str) or not name:
            raise SchemaError("invalid view name")
        if name in self._tables or name in self._views:
            raise SchemaError(f"name already exists: {name!r}")
        if not isinstance(spec, dict):
            raise SchemaError("spec must be dict")
        op = spec.get("op")
        if not isinstance(op, str) or op not in (
            "filter", "project", "distinct", "join", "aggregate",
            "union_all", "recursive_union", "window", "top_k",
        ):
            raise SchemaError(f"invalid op: {op!r}")
        # dispatch; each builder validates and builds view (not yet registered)
        if op == "filter":
            view = self._build_filter(name, spec)
        elif op == "project":
            view = self._build_project(name, spec)
        elif op == "distinct":
            view = self._build_distinct(name, spec)
        elif op == "join":
            view = self._build_join(name, spec)
        elif op == "aggregate":
            view = self._build_aggregate(name, spec)
        elif op == "union_all":
            view = self._build_union_all(name, spec)
        elif op == "recursive_union":
            view = self._build_recursive(name, spec)
        elif op == "window":
            view = self._build_window(name, spec)
        elif op == "top_k":
            view = self._build_top_k(name, spec)
        else:
            raise SchemaError(f"invalid op: {op!r}")
        # register
        self._views[name] = view
        self._view_order.append(name)
        for src in view.sources:
            self._dependents.setdefault(src, set()).add(name)
        self._view_subs.setdefault(name, [])
        return None

    def drop_view(self, name):
        if not isinstance(name, str) or name not in self._views:
            raise SchemaError(f"unknown view: {name!r}")
        dependents = self._dependents.get(name, set())
        if dependents:
            raise DependencyError(f"view {name!r} has dependents")
        view = self._views.pop(name)
        if name in self._view_order:
            self._view_order.remove(name)
        for src in view.sources:
            s = self._dependents.get(src)
            if s:
                s.discard(name)
        # remove subscriptions
        for sub_id in list(self._view_subs.get(name, [])):
            self._subs.pop(sub_id, None)
        self._view_subs.pop(name, None)

    # builders
    def _build_filter(self, name, spec):
        source = spec.get("source")
        if not isinstance(source, str):
            raise SchemaError("filter source required")
        src_schema = self._source_schema(source)
        where = spec.get("where")
        if where is None:
            raise SchemaError("filter where required")
        preds = _validate_predicates(where, src_schema, "where")
        view = _View(name, "filter", src_schema, [source])
        view.aux["idx_map"] = {c: i for i, c in enumerate(src_schema)}
        view.aux["preds"] = preds
        # materialize
        for row, mult in self._source_rows(source):
            if all(_eval_pred(row[view.aux["idx_map"][c]], op, val) for c, op, val in preds):
                self._accumulate(view.bag, mult, row)
        return view

    def _build_project(self, name, spec):
        source = spec.get("source")
        if not isinstance(source, str):
            raise SchemaError("project source required")
        src_schema = self._source_schema(source)
        columns = spec.get("columns")
        if not isinstance(columns, dict) or not columns:
            raise SchemaError("project columns must be non-empty dict")
        exprs = []
        out_schema = []
        for out_col, expr in columns.items():
            if not isinstance(out_col, str) or not out_col:
                raise SchemaError("invalid output column")
            norm = _validate_expr(expr, src_schema)
            exprs.append((out_col, norm))
            out_schema.append(out_col)
        view = _View(name, "project", out_schema, [source])
        view.aux["src_schema"] = src_schema
        view.aux["exprs"] = exprs
        for row, mult in self._source_rows(source):
            rd = dict(zip(src_schema, row))
            out_row = tuple(_eval_expr(e, rd) for _, e in exprs)
            self._accumulate(view.bag, mult, out_row)
        return view

    def _build_distinct(self, name, spec):
        source = spec.get("source")
        if not isinstance(source, str):
            raise SchemaError("distinct source required")
        src_schema = self._source_schema(source)
        view = _View(name, "distinct", src_schema, [source])
        shadow = {}
        for row, mult in self._source_rows(source):
            sig = _canon_row(row)
            if sig not in shadow:
                shadow[sig] = [mult, row]
            else:
                shadow[sig][0] += mult
            if sig not in view.bag:
                view.bag[sig] = [1, row]
        view.aux["shadow"] = shadow
        return view

    def _build_join(self, name, spec):
        left = spec.get("left")
        right = spec.get("right")
        if not isinstance(left, str) or not isinstance(right, str):
            raise SchemaError("join left/right required")
        left_schema = self._source_schema(left)
        right_schema = self._source_schema(right)
        on = spec.get("on")
        if not isinstance(on, (list, tuple)) or len(on) == 0:
            raise SchemaError("join on must be non-empty list")
        l_idx = []
        r_idx = []
        for pair in on:
            if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                raise SchemaError("join on pair invalid")
            lc, rc = pair
            if lc not in left_schema or rc not in right_schema:
                raise SchemaError("join on unknown column")
            l_idx.append(left_schema.index(lc))
            r_idx.append(right_schema.index(rc))
        how = spec.get("how", "inner")
        if not isinstance(how, str) or how.lower() not in ("inner", "left", "semi", "anti"):
            raise SchemaError(f"invalid how: {how!r}")
        how = how.lower()
        left_prefix = spec.get("left_prefix", "")
        right_prefix = spec.get("right_prefix", "")
        if not isinstance(left_prefix, str) or not isinstance(right_prefix, str):
            raise SchemaError("join prefixes must be strings")
        if how in ("inner", "left"):
            out_schema = [left_prefix + c for c in left_schema] + [right_prefix + c for c in right_schema]
            if len(set(out_schema)) != len(out_schema):
                raise SchemaError("column collision in join")
        else:
            out_schema = [left_prefix + c for c in left_schema]
            if len(set(out_schema)) != len(out_schema):
                raise SchemaError("column collision in join")
        view = _View(name, "join", out_schema, [left, right])
        view.aux.update({
            "how": how, "l_idx": l_idx, "r_idx": r_idx,
            "left_schema": left_schema, "right_schema": right_schema,
            "left_full": {}, "right_full": {}, "left_match": {}, "right_match": {},
        })
        # build indexes and bag
        # full + match for right first (needed for matching)
        for row, mult in self._source_rows(right):
            sig = _canon_row(row)
            view.aux["right_full"][sig] = [mult, row]
            k = self._join_key(row, r_idx)
            if k is not None:
                view.aux["right_match"].setdefault(k, {})[sig] = [mult, row]
        for row, mult in self._source_rows(left):
            sig = _canon_row(row)
            view.aux["left_full"][sig] = [mult, row]
            k = self._join_key(row, l_idx)
            if k is not None:
                view.aux["left_match"].setdefault(k, {})[sig] = [mult, row]
        # bag
        for l_row, l_mult in self._source_rows(left):
            l_key = self._join_key(l_row, l_idx)
            matches = []
            if l_key is not None:
                matches = list(view.aux["right_match"].get(l_key, {}).values())
            if how == "inner":
                for r_mult, r_row in matches:
                    self._accumulate(view.bag, l_mult * r_mult, l_row + r_row)
            elif how == "left":
                if matches:
                    for r_mult, r_row in matches:
                        self._accumulate(view.bag, l_mult * r_mult, l_row + r_row)
                else:
                    self._accumulate(view.bag, l_mult, l_row + (None,) * len(right_schema))
            elif how == "semi":
                if matches:
                    self._accumulate(view.bag, l_mult, l_row)
            elif how == "anti":
                if not matches:
                    self._accumulate(view.bag, l_mult, l_row)
        return view

    def _build_aggregate(self, name, spec):
        source = spec.get("source")
        if not isinstance(source, str):
            raise SchemaError("aggregate source required")
        src_schema = self._source_schema(source)
        group_by = spec.get("group_by")
        if group_by is None:
            raise SchemaError("aggregate group_by required")
        if not isinstance(group_by, (list, tuple)):
            raise SchemaError("group_by must be list")
        group_by = list(group_by)
        for c in group_by:
            if not isinstance(c, str) or c not in src_schema:
                raise SchemaError(f"unknown group_by column: {c!r}")
        if len(set(group_by)) != len(group_by):
            raise SchemaError("duplicate group_by")
        aggs = spec.get("aggs")
        if not isinstance(aggs, dict) or not aggs:
            raise SchemaError("aggs must be non-empty dict")
        agg_specs = []  # (out_col, func_upper, col_idx_or_None)
        for out_col, agg in aggs.items():
            if not isinstance(out_col, str) or not out_col:
                raise SchemaError("invalid agg output column")
            if not isinstance(agg, (list, tuple)) or len(agg) != 2:
                raise SchemaError(f"invalid agg spec: {agg!r}")
            func, col = agg
            if not isinstance(func, str) or func.upper() not in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
                raise SchemaError(f"invalid agg function: {func!r}")
            func = func.upper()
            if col == "*":
                if func != "COUNT":
                    raise SchemaError("* only allowed for COUNT")
                ci = None
            else:
                if not isinstance(col, str) or col not in src_schema:
                    raise SchemaError(f"unknown agg column: {col!r}")
                ci = src_schema.index(col)
            agg_specs.append((out_col, func, ci))
        out_schema = group_by + [o for o, _, _ in agg_specs]
        if len(set(out_schema)) != len(out_schema):
            raise SchemaError("duplicate output columns in aggregate")
        having = spec.get("having", None)
        having_norm = None
        if having is not None:
            having_norm = _validate_predicates(having, out_schema, "having")
        view = _View(name, "aggregate", out_schema, [source])
        view.aux.update({
            "group_by": group_by, "group_idx": [src_schema.index(c) for c in group_by],
            "agg_specs": agg_specs, "having": having_norm,
            "out_idx_map": {c: i for i, c in enumerate(out_schema)},
            "groups": {},
        })
        groups = view.aux["groups"]
        is_global = len(group_by) == 0
        for row, mult in self._source_rows(source):
            key = tuple(_canon(row[i]) for i in view.aux["group_idx"])
            state = groups.get(key)
            if state is None:
                gv = tuple(row[i] for i in view.aux["group_idx"])
                state = _GroupState(gv, [(f, ci) for _, f, ci in agg_specs])
                groups[key] = state
            self._agg_apply_row(view, state, row, mult)
        if is_global and () not in groups:
            groups[()] = _GroupState((), [(f, ci) for _, f, ci in agg_specs])
        for key, state in list(groups.items()):
            if not is_global and state.count_star <= 0:
                continue
            out_row = self._agg_output_row(view, state)
            if out_row is not None and self._having_passes(view, out_row):
                self._accumulate(view.bag, 1, out_row)
        return view

    def _build_union_all(self, name, spec):
        sources = spec.get("sources")
        if not isinstance(sources, (list, tuple)) or len(sources) < 2:
            raise SchemaError("union_all requires >=2 sources")
        schemas = []
        for s in sources:
            if not isinstance(s, str):
                raise SchemaError("union_all source must be string")
            schemas.append(self._source_schema(s))
        first = schemas[0]
        for sch in schemas[1:]:
            if sch != first:
                raise SchemaError("union_all schema mismatch")
        view = _View(name, "union_all", first, list(sources))
        for s in sources:
            for row, mult in self._source_rows(s):
                self._accumulate(view.bag, mult, row)
        return view

    def _build_recursive(self, name, spec):
        base = spec.get("base")
        step_right = spec.get("step_right")
        if not isinstance(base, str) or not isinstance(step_right, str):
            raise SchemaError("recursive base/step_right required")
        base_schema = self._source_schema(base)
        step_schema = self._source_schema(step_right)
        on = spec.get("on")
        if not isinstance(on, (list, tuple)) or len(on) == 0:
            raise SchemaError("recursive on must be non-empty list")
        rec_idx = []
        step_idx = []
        for pair in on:
            if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                raise SchemaError("recursive on pair invalid")
            rc, sc = pair
            if rc not in base_schema or sc not in step_schema:
                raise SchemaError("recursive on unknown column")
            rec_idx.append(base_schema.index(rc))
            step_idx.append(step_schema.index(sc))
        project = spec.get("project")
        if not isinstance(project, dict) or not project:
            raise SchemaError("recursive project must be non-empty dict")
        if list(project.keys()) != base_schema:
            raise SchemaError("recursive project must produce exact base columns in order")
        rec_prefix = spec.get("rec_prefix", "rec_")
        step_prefix = spec.get("step_prefix", "step_")
        if not isinstance(rec_prefix, str) or not isinstance(step_prefix, str):
            raise SchemaError("recursive prefixes must be strings")
        combined_schema = [rec_prefix + c for c in base_schema] + [step_prefix + c for c in step_schema]
        if len(set(combined_schema)) != len(combined_schema):
            raise SchemaError("recursive prefix collision")
        project_exprs = []
        for out_col, expr in project.items():
            project_exprs.append((out_col, _validate_expr(expr, combined_schema)))
        max_iterations = spec.get("max_iterations", 1000)
        if not _is_int(max_iterations) or max_iterations < 0:
            raise SchemaError("invalid max_iterations")
        view = _View(name, "recursive_union", base_schema, [base, step_right])
        view.aux.update({
            "base_schema": base_schema, "step_schema": step_schema,
            "rec_on_idx": rec_idx, "step_on_idx": step_idx,
            "rec_prefix": rec_prefix, "step_prefix": step_prefix,
            "project_exprs": project_exprs, "max_iterations": max_iterations,
            "B": {}, "S": {}, "R": {}, "S_index": {}, "R_index": {},
            "base_shadow": {}, "step_shadow": {},
        })
        # build shadows / B / S
        for row, mult in self._source_rows(base):
            sig = _canon_row(row)
            if sig in view.aux["base_shadow"]:
                view.aux["base_shadow"][sig][0] += mult
            else:
                view.aux["base_shadow"][sig] = [mult, row]
            if sig not in view.aux["B"]:
                view.aux["B"][sig] = row
        for row, mult in self._source_rows(step_right):
            sig = _canon_row(row)
            if sig in view.aux["step_shadow"]:
                view.aux["step_shadow"][sig][0] += mult
            else:
                view.aux["step_shadow"][sig] = [mult, row]
            if sig not in view.aux["S"]:
                view.aux["S"][sig] = row
                self._rec_index_add(view.aux["S_index"], row, step_idx)
        # BFS from base
        R = view.aux["R"]
        queue = []
        for sig, row in list(view.aux["B"].items()):
            if sig not in R:
                R[sig] = row
                self._rec_index_add(view.aux["R_index"], row, rec_idx)
                queue.append((sig, row))
        while queue:
            sig, row = queue.pop(0)
            if any(row[i] is None for i in rec_idx):
                continue
            k = tuple(_canon(row[i]) for i in rec_idx)
            for s_sig, s_row in list(view.aux["S_index"].get(k, {}).items()):
                derived = self._rec_derive(view, row, s_row)
                d_sig = _canon_row(derived)
                if d_sig not in R:
                    R[d_sig] = derived
                    self._rec_index_add(view.aux["R_index"], derived, rec_idx)
                    queue.append((d_sig, derived))
        for sig, row in R.items():
            self._accumulate(view.bag, 1, row)
        return view

    def _validate_order_by(self, order_by, schema, require_nonempty=True):
        if not isinstance(order_by, (list, tuple)) or (require_nonempty and len(order_by) == 0):
            raise SchemaError("order_by must be non-empty list")
        out = []
        for item in order_by:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                raise SchemaError("order_by item invalid")
            col, direction = item
            if not isinstance(col, str) or col not in schema:
                raise SchemaError(f"unknown order_by column: {col!r}")
            if not isinstance(direction, str) or direction.upper() not in ("ASC", "DESC"):
                raise SchemaError(f"invalid direction: {direction!r}")
            out.append((col, direction.upper()))
        return out

    def _build_window(self, name, spec):
        source = spec.get("source")
        if not isinstance(source, str):
            raise SchemaError("window source required")
        src_schema = self._source_schema(source)
        partition_by = spec.get("partition_by")
        if partition_by is None:
            raise SchemaError("window partition_by required")
        if not isinstance(partition_by, (list, tuple)):
            raise SchemaError("partition_by must be list")
        partition_by = list(partition_by)
        for c in partition_by:
            if not isinstance(c, str) or c not in src_schema:
                raise SchemaError(f"unknown partition_by column: {c!r}")
        order_by = self._validate_order_by(spec.get("order_by"), src_schema, True)
        windows = spec.get("windows")
        if not isinstance(windows, dict) or not windows:
            raise SchemaError("windows must be non-empty dict")
        win_specs = []
        for out_col, ws in windows.items():
            if not isinstance(out_col, str) or not out_col:
                raise SchemaError("invalid window output column")
            if not isinstance(ws, (list, tuple)) or len(ws) != 2:
                raise SchemaError(f"invalid window spec: {ws!r}")
            func, col = ws
            if not isinstance(func, str) or func.upper() not in ("ROW_NUMBER", "RANK", "DENSE_RANK", "RUNNING_SUM", "LAG", "LEAD"):
                raise SchemaError(f"invalid window function: {func!r}")
            func = func.upper()
            if func in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                if col is not None:
                    raise SchemaError(f"{func} requires None column")
                ci = None
            else:
                if not isinstance(col, str) or col not in src_schema:
                    raise SchemaError(f"invalid window column: {col!r}")
                ci = src_schema.index(col)
            win_specs.append((out_col, func, ci))
        out_schema = src_schema + [o for o, _, _ in win_specs]
        if len(set(out_schema)) != len(out_schema):
            raise SchemaError("duplicate output columns in window")
        view = _View(name, "window", out_schema, [source])
        key_fn = _make_sort_key(src_schema, order_by)
        view.aux.update({
            "src_schema": src_schema, "order_by": order_by,
            "partition_by": partition_by,
            "partition_idx": [src_schema.index(c) for c in partition_by],
            "windows": win_specs, "key_fn": key_fn, "partitions": {},
        })
        # build partitions: collect then sort
        collected = {}
        for row, mult in self._source_rows(source):
            k = self._partition_key(view, row)
            lst = collected.setdefault(k, [])
            for _ in range(mult):
                lst.append(row)
        for k, lst in collected.items():
            lst_sorted = sorted(lst, key=key_fn)
            view.aux["partitions"][k] = [[key_fn(r) for r in lst_sorted], lst_sorted]
            for out_row in self._window_outputs(view, lst_sorted):
                self._accumulate(view.bag, 1, out_row)
        return view

    def _build_top_k(self, name, spec):
        source = spec.get("source")
        if not isinstance(source, str):
            raise SchemaError("top_k source required")
        src_schema = self._source_schema(source)
        partition_by = spec.get("partition_by")
        if partition_by is None:
            raise SchemaError("top_k partition_by required")
        if not isinstance(partition_by, (list, tuple)):
            raise SchemaError("partition_by must be list")
        partition_by = list(partition_by)
        for c in partition_by:
            if not isinstance(c, str) or c not in src_schema:
                raise SchemaError(f"unknown partition_by column: {c!r}")
        order_by = self._validate_order_by(spec.get("order_by"), src_schema, True)
        k_val = spec.get("k")
        if not _is_int(k_val) or k_val < 0:
            raise SchemaError("invalid k")
        view = _View(name, "top_k", src_schema, [source])
        key_fn = _make_sort_key(src_schema, order_by)
        view.aux.update({
            "src_schema": src_schema, "order_by": order_by,
            "partition_by": partition_by,
            "partition_idx": [src_schema.index(c) for c in partition_by],
            "k": k_val, "key_fn": key_fn, "partitions": {},
        })
        collected = {}
        for row, mult in self._source_rows(source):
            pk = self._partition_key(view, row)
            lst = collected.setdefault(pk, [])
            for _ in range(mult):
                lst.append(row)
        for pk, lst in collected.items():
            lst_sorted = sorted(lst, key=key_fn)
            view.aux["partitions"][pk] = [[key_fn(r) for r in lst_sorted], lst_sorted]
            for r in lst_sorted[:k_val]:
                self._accumulate(view.bag, 1, r)
        return view

    # ----- querying / subscriptions -----
    def query_view(self, name, order_by=None, limit=None):
        if not isinstance(name, str) or name not in self._views:
            raise SchemaError(f"unknown view: {name!r}")
        view = self._views[name]
        schema = view.schema
        if limit is not None:
            if not _is_int(limit) or limit < 0:
                raise SchemaError("invalid limit")
        if order_by is None:
            ob = []
        else:
            # allow empty list
            if not isinstance(order_by, (list, tuple)):
                raise SchemaError("invalid order_by")
            ob = self._validate_order_by(list(order_by), schema, False)
        # expand bag
        rows = []
        for mult, row in view.bag.values():
            for _ in range(mult):
                rows.append(row)
        if ob:
            key_fn = _make_sort_key(schema, ob)
            rows.sort(key=key_fn)
        else:
            # tie-break by all columns ASC (standard rule with no order_by)
            key_fn = _make_sort_key(schema, [])
            rows.sort(key=key_fn)
        if limit is not None:
            rows = rows[:limit]
        return [{c: v for c, v in zip(schema, row)} for row in rows]

    def subscribe(self, view_name, callback):
        if not isinstance(view_name, str) or view_name not in self._views:
            raise SchemaError(f"unknown view: {view_name!r}")
        if not callable(callback):
            raise SchemaError("callback must be callable")
        sub_id = self._next_sub_id
        self._next_sub_id += 1
        self._subs[sub_id] = (view_name, callback)
        self._view_subs.setdefault(view_name, []).append(sub_id)
        return sub_id

    def unsubscribe(self, sub_id):
        if sub_id not in self._subs:
            raise KeyError(sub_id)
        view_name, _ = self._subs.pop(sub_id)
        lst = self._view_subs.get(view_name, [])
        if sub_id in lst:
            lst.remove(sub_id)

