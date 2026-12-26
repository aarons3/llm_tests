"""Incremental maintenance for relational materialized views.

The implementation deliberately uses only the Python standard library.  A view
bag is represented by canonical row keys and signed integer multiplicities;
batches propagate coalesced deltas through the view DAG.
"""

from __future__ import annotations

import copy
import heapq
from collections import deque
from functools import cmp_to_key
from typing import Any, Callable

__all__ = [
    "IVMEngine", "IVMError", "SchemaError", "ConstraintError", "DependencyError"
]


class IVMError(Exception):
    """Base class for engine errors."""


class SchemaError(IVMError):
    """Invalid schema, view specification, or query."""


class ConstraintError(IVMError):
    """Primary-key constraint violation."""


class DependencyError(IVMError):
    """A view is still needed by another view."""


# ---------------------------------------------------------------------------
# Values, rows, and bags


def _value_key(value: Any) -> tuple:
    """Return a hashable key with SQL-like, type-safe equality.

    bool is kept separate from numbers, while int and float intentionally share
    a key when Python says they are numerically equal.
    """
    if value is None:
        return (0,)
    if isinstance(value, bool):
        return (1, value)
    if isinstance(value, (int, float)):
        return (2, value)
    if isinstance(value, str):
        return (3, value)
    if isinstance(value, bytes):
        return (4, value)
    if isinstance(value, (list, tuple, set, dict)):
        return (6, _freeze(value))
    try:
        hash(value)
    except Exception:
        return (6, _freeze(value))
    return (5, type(value).__module__, type(value).__name__, value)


def _freeze(value: Any) -> Any:
    """Freeze uncommon container values for use in row signatures."""
    if value is None or isinstance(value, (bool, int, float, str, bytes)):
        return _value_key(value)
    if isinstance(value, list):
        return ("list", tuple(_freeze(x) for x in value))
    if isinstance(value, tuple):
        return ("tuple", tuple(_freeze(x) for x in value))
    if isinstance(value, set):
        return ("set", tuple(sorted((_freeze(x) for x in value), key=repr)))
    if isinstance(value, dict):
        return ("dict", tuple(sorted(
            ((_freeze(k), _freeze(v)) for k, v in value.items()), key=repr
        )))
    return (type(value).__module__, type(value).__name__, repr(value))


def _values_equal(a: Any, b: Any) -> bool:
    return _value_key(a) == _value_key(b)


def _row_key(row: dict[str, Any], columns: list[str]) -> tuple:
    return tuple(_value_key(row.get(c)) for c in columns)


def _copy_row(row: dict[str, Any]) -> dict[str, Any]:
    return copy.deepcopy(dict(row))


class _Entry:
    __slots__ = ("weight", "row")

    def __init__(self, weight: int, row: dict[str, Any]):
        self.weight = weight
        self.row = row


class _Bag:
    __slots__ = ("rows",)

    def __init__(self):
        self.rows: dict[tuple, _Entry] = {}


def _delta_add(delta: dict[tuple, list], key: tuple, weight: int,
               row: dict[str, Any]) -> None:
    """Add a signed contribution, coalescing by canonical row signature."""
    if weight == 0:
        return
    old = delta.get(key)
    if old is None:
        delta[key] = [weight, row]
        return
    new_weight = old[0] + weight
    if new_weight == 0:
        del delta[key]
    else:
        # The representative row is immaterial when signatures are equal, but
        # prefer the newest positive row for a useful external representation.
        old[0] = new_weight
        if weight > 0:
            old[1] = row


def _bag_apply(bag: _Bag, delta: dict[tuple, list]) -> None:
    for key, (weight, row) in delta.items():
        old = bag.rows.get(key)
        old_weight = old.weight if old is not None else 0
        new_weight = old_weight + weight
        if new_weight < 0:
            raise IVMError("negative view multiplicity")
        if new_weight == 0:
            bag.rows.pop(key, None)
        else:
            bag.rows[key] = _Entry(
                new_weight, row if old is None or weight > 0 else old.row
            )


def _bag_delta(bag: _Bag) -> dict[tuple, list]:
    return {key: [entry.weight, entry.row] for key, entry in bag.rows.items()}


def _add_bag_entry(bag: _Bag, key: tuple, weight: int,
                   row: dict[str, Any]) -> None:
    old = bag.rows.get(key)
    if old is None:
        bag.rows[key] = _Entry(weight, row)
    else:
        old.weight += weight
        if weight > 0:
            old.row = row
        if old.weight == 0:
            del bag.rows[key]


# ---------------------------------------------------------------------------
# Type-safe comparisons and the common deterministic ordering rule


def _value_rank(value: Any) -> int:
    if isinstance(value, bool):
        return 1
    if isinstance(value, (int, float)):
        return 2
    if isinstance(value, str):
        return 3
    if isinstance(value, bytes):
        return 4
    return 5


def _compare_values(a: Any, b: Any) -> int:
    """A deterministic total comparison for the supported scalar values."""
    if _values_equal(a, b):
        return 0
    ra, rb = _value_rank(a), _value_rank(b)
    if ra != rb:
        return -1 if ra < rb else 1
    try:
        if a < b:
            return -1
        if a > b:
            return 1
    except Exception:
        pass
    # This also gives NaN and unusual user objects a stable fallback.
    sa, sb = repr(a), repr(b)
    return -1 if sa < sb else (1 if sa > sb else 0)


def _compare_order_values(a: Any, b: Any, direction: str) -> int:
    if a is None or b is None:
        if a is None and b is None:
            return 0
        if a is None:
            # None is last ASC and first DESC.
            return 1 if direction == "ASC" else -1
        return -1 if direction == "ASC" else 1
    result = _compare_values(a, b)
    return result if direction == "ASC" else -result


def _compare_rows(a: dict[str, Any], b: dict[str, Any], columns: list[str],
                  order_by: list[tuple[str, str]]) -> int:
    explicit = {c for c, _ in order_by}
    for col, direction in order_by:
        result = _compare_order_values(a.get(col), b.get(col), direction)
        if result:
            return result
    # Remaining columns are ascending, with None last, in schema order.
    for col in columns:
        if col in explicit:
            continue
        result = _compare_order_values(a.get(col), b.get(col), "ASC")
        if result:
            return result
    return 0


class _HeapOrder:
    __slots__ = ("row", "columns", "order_by")

    def __init__(self, row: dict[str, Any], columns: list[str],
                 order_by: list[tuple[str, str]]):
        self.row = row
        self.columns = columns
        self.order_by = order_by

    def __lt__(self, other: "_HeapOrder") -> bool:
        return _compare_rows(self.row, other.row, self.columns,
                             self.order_by) < 0


class _ValueOrder:
    __slots__ = ("value", "ascending")

    def __init__(self, value: Any, ascending: bool = True):
        self.value = value
        self.ascending = ascending

    def __lt__(self, other: "_ValueOrder") -> bool:
        result = _compare_values(self.value, other.value)
        return result < 0 if self.ascending else result > 0


# ---------------------------------------------------------------------------
# Expressions and predicates


def _eval_expr(expr: Any, row: dict[str, Any]) -> Any:
    if isinstance(expr, str):
        return row.get(expr)
    if not isinstance(expr, (tuple, list)) or not expr:
        return None
    tag = expr[0]
    if tag == "col":
        return row.get(expr[1])
    if tag == "lit":
        return expr[1]
    if tag in ("add", "sub", "mul", "div"):
        a = _eval_expr(expr[1], row)
        b = _eval_expr(expr[2], row)
        if a is None or b is None:
            return None
        try:
            if tag == "add":
                return a + b
            if tag == "sub":
                return a - b
            if tag == "mul":
                return a * b
            # Python's zero division also covers False and numeric zero.
            return float(a / b)
        except (ZeroDivisionError, TypeError, ValueError, OverflowError):
            return None
    if tag == "coalesce":
        for arg in expr[1:]:
            value = _eval_expr(arg, row)
            if value is not None:
                return value
        return None
    return None


def _pred_match(row: dict[str, Any], col: str, pred_op: str,
                value: Any) -> bool:
    actual = row.get(col)
    if pred_op == "IS NULL":
        return actual is None
    if pred_op == "IS NOT NULL":
        return actual is not None
    if actual is None or value is None:
        return False
    if pred_op == "=":
        return _values_equal(actual, value)
    if pred_op == "!=":
        return not _values_equal(actual, value)
    if pred_op == "IN":
        return any(_values_equal(actual, item) for item in value)
    try:
        if pred_op == "<":
            return actual < value
        if pred_op == "<=":
            return actual <= value
        if pred_op == ">":
            return actual > value
        if pred_op == ">=":
            return actual >= value
    except Exception:
        return False
    return False


# ---------------------------------------------------------------------------
# Base tables and view state containers


class _Table:
    __slots__ = ("name", "columns", "primary_key", "rows", "bag")

    def __init__(self, name: str, columns: list[str], primary_key: str):
        self.name = name
        self.columns = columns
        self.primary_key = primary_key
        # rows is keyed by canonical PK; bag is keyed by canonical whole row.
        self.rows: dict[tuple, dict[str, Any]] = {}
        self.bag = _Bag()


class _View:
    __slots__ = ("name", "spec", "columns", "kind", "bag", "state")

    def __init__(self, name: str, spec: dict[str, Any], columns: list[str]):
        self.name = name
        self.spec = spec
        self.columns = columns
        self.kind = spec["op"]
        self.bag = _Bag()
        self.state: Any = None


class _JoinState:
    __slots__ = ("left_rows", "right_rows", "left_by_join", "right_by_join")

    def __init__(self):
        self.left_rows: dict[tuple, _Entry] = {}
        self.right_rows: dict[tuple, _Entry] = {}
        self.left_by_join: dict[Any, dict[tuple, _Entry]] = {}
        self.right_by_join: dict[Any, dict[tuple, _Entry]] = {}


class _ColStats:
    __slots__ = ("count", "total", "values", "min_heap", "max_heap", "serial")

    def __init__(self):
        self.count = 0
        self.total: Any = 0
        # value key -> [multiplicity, representative value]
        self.values: dict[tuple, list] = {}
        self.min_heap: list = []
        self.max_heap: list = []
        self.serial = 0

    def add(self, value: Any, weight: int, need_min: bool, need_max: bool) -> None:
        key = _value_key(value)
        item = self.values.get(key)
        if item is None:
            item = [0, value]
            self.values[key] = item
            if need_min or need_max:
                self.serial += 1
                serial = self.serial
                if need_min:
                    heapq.heappush(self.min_heap,
                                   (_ValueOrder(value, True), serial, key))
                if need_max:
                    heapq.heappush(self.max_heap,
                                   (_ValueOrder(value, False), serial, key))
        item[0] += weight
        if item[0] == 0:
            # Heap entries are lazy; a zero-count value must not be returned.
            del self.values[key]
        elif item[0] < 0:
            raise IVMError("negative aggregate value multiplicity")

    @staticmethod
    def _top(heap: list, values: dict[tuple, list]) -> Any:
        while heap:
            key = heap[0][2]
            if key not in values:
                heapq.heappop(heap)
            else:
                return values[key][1]
        return None

    def minimum(self) -> Any:
        return self._top(self.min_heap, self.values)

    def maximum(self) -> Any:
        return self._top(self.max_heap, self.values)


class _AggGroup:
    __slots__ = ("count_star", "values", "stats", "group_values")

    def __init__(self, group_values: tuple = ()):
        self.count_star = 0
        self.values: dict[str, _ColStats] = {}
        self.group_values = group_values


class _AggregateState:
    __slots__ = ("groups", "group_by", "aggs", "having", "source_columns")

    def __init__(self, group_by: list[str], aggs: dict[str, tuple],
                 having: Any, source_columns: list[str]):
        self.groups: dict[tuple, _AggGroup] = {}
        self.group_by = group_by
        self.aggs = aggs
        self.having = having
        self.source_columns = source_columns
        if not group_by:
            self.groups[()] = _AggGroup()


class _WindowPartition:
    __slots__ = ("rows", "output")

    def __init__(self):
        self.rows: dict[tuple, _Entry] = {}
        self.output: dict[tuple, _Entry] = {}


class _WindowState:
    __slots__ = ("partitions", "partition_by", "order_by", "windows",
                 "source_columns", "output_columns")

    def __init__(self, partition_by: list[str],
                 order_by: list[tuple[str, str]], windows: dict[str, tuple],
                 source_columns: list[str]):
        self.partitions: dict[tuple, _WindowPartition] = {}
        self.partition_by = partition_by
        self.order_by = order_by
        self.windows = windows
        self.source_columns = source_columns
        self.output_columns = source_columns + list(windows.keys())


class _TopKPartition:
    __slots__ = ("rows", "heap", "versions", "selected", "serial")

    def __init__(self):
        self.rows: dict[tuple, _Entry] = {}
        self.heap: list = []
        self.versions: dict[tuple, int] = {}
        self.selected: dict[tuple, int] = {}
        self.serial = 0


class _TopKState:
    __slots__ = ("partitions", "partition_by", "order_by", "k",
                 "source_columns")

    def __init__(self, partition_by: list[str],
                 order_by: list[tuple[str, str]], k: int,
                 source_columns: list[str]):
        self.partitions: dict[tuple, _TopKPartition] = {}
        self.partition_by = partition_by
        self.order_by = order_by
        self.k = k
        self.source_columns = source_columns


class _RecursiveState:
    __slots__ = (
        "base_columns", "step_columns", "on", "project", "rec_prefix",
        "step_prefix", "base_counts", "base_rows", "step_counts", "step_rows",
        "step_by_rec", "r_rows", "r_by_rec", "pair_templates",
        "template_edges", "children", "parents", "old_r", "max_iterations",
    )

    def __init__(self, base_columns: list[str], step_columns: list[str],
                 on: list[tuple[str, str]], project: dict[str, Any],
                 rec_prefix: str, step_prefix: str, max_iterations: int,
                 base_bag: _Bag, step_bag: _Bag):
        self.base_columns = base_columns
        self.step_columns = step_columns
        self.on = on
        self.project = project
        self.rec_prefix = rec_prefix
        self.step_prefix = step_prefix
        self.max_iterations = max_iterations
        self.base_counts: dict[tuple, int] = {}
        self.base_rows: dict[tuple, dict[str, Any]] = {}
        self.step_counts: dict[tuple, int] = {}
        self.step_rows: dict[tuple, dict[str, Any]] = {}
        self.step_by_rec: dict[Any, set[tuple]] = {}
        self.r_rows: dict[tuple, dict[str, Any]] = {}
        self.r_by_rec: dict[Any, set[tuple]] = {}
        self.pair_templates: dict[tuple, set[tuple]] = {}
        self.template_edges: dict[tuple, set[tuple]] = {}
        self.children: dict[tuple, set[tuple]] = {}
        self.parents: dict[tuple, set[tuple]] = {}
        self.old_r: dict[tuple, Any] = {}
        for key, entry in base_bag.rows.items():
            self.base_counts[key] = entry.weight
            self.base_rows[key] = entry.row
        for key, entry in step_bag.rows.items():
            self.step_counts[key] = entry.weight
            self.step_rows[key] = entry.row
            self.template_edges[key] = set()
            rec_key = self._step_join_key(entry.row)
            if rec_key is not None:
                self.step_by_rec.setdefault(rec_key, set()).add(key)

    def _rec_join_key(self, row: dict[str, Any]) -> Any:
        values = []
        for left_col, _ in self.on:
            value = row.get(left_col)
            if value is None:
                return None
            values.append(_value_key(value))
        return tuple(values)

    def _step_join_key(self, row: dict[str, Any]) -> Any:
        values = []
        for _, right_col in self.on:
            value = row.get(right_col)
            if value is None:
                return None
            values.append(_value_key(value))
        return tuple(values)

    def derive(self, parent_row: dict[str, Any], step_row: dict[str, Any]):
        combined: dict[str, Any] = {}
        for col in self.base_columns:
            combined[self.rec_prefix + col] = parent_row.get(col)
        for col in self.step_columns:
            combined[self.step_prefix + col] = step_row.get(col)
        result = {
            out_col: _eval_expr(expr, combined)
            for out_col, expr in self.project.items()
        }
        return _row_key(result, self.base_columns), result


# ---------------------------------------------------------------------------
# Engine


class IVMEngine:
    def __init__(self):
        self.tables: dict[str, _Table] = {}
        self.views: dict[str, _View] = {}
        self.version = 0
        self._topo: list[str] = []
        self._topo_index: dict[str, int] = {}
        self._view_dependents: dict[str, list[str]] = {}
        self._next_sub_id = 1
        self._subscribers: dict[str, dict[int, Callable]] = {}
        self._sub_to_view: dict[int, str] = {}

    # ----- schema validation -------------------------------------------------

    @staticmethod
    def _name_valid(name: Any) -> bool:
        return isinstance(name, str) and len(name) > 0

    @staticmethod
    def _columns_valid(columns: Any) -> bool:
        if not isinstance(columns, (list, tuple)) or not columns:
            return False
        if any(not isinstance(c, str) or not c for c in columns):
            return False
        return len(set(columns)) == len(columns)

    def _source_columns(self, name: Any) -> list[str]:
        if not isinstance(name, str):
            raise SchemaError("unknown source")
        if name in self.tables:
            return list(self.tables[name].columns)
        if name in self.views:
            return list(self.views[name].columns)
        raise SchemaError("unknown source: %s" % (name,))

    def _check_order_by(self, order_by: Any, columns: list[str],
                        allow_empty: bool = False) -> list[tuple[str, str]]:
        if not isinstance(order_by, (list, tuple)):
            raise SchemaError("order_by must be a list")
        if not order_by and not allow_empty:
            raise SchemaError("order_by must not be empty")
        result = []
        for item in order_by:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                raise SchemaError("invalid order_by item")
            col, direction = item
            if col not in columns or not isinstance(direction, str):
                raise SchemaError("invalid order_by item")
            direction = direction.upper()
            if direction not in ("ASC", "DESC"):
                raise SchemaError("invalid order direction")
            result.append((col, direction))
        return result

    def _check_where(self, where: Any, columns: list[str]) -> list:
        if not isinstance(where, (list, tuple)):
            raise SchemaError("where must be a list")
        valid = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}
        result = []
        for item in where:
            if not isinstance(item, (list, tuple)) or len(item) != 3:
                raise SchemaError("invalid predicate")
            col, pred_op, value = item
            if (col not in columns or not isinstance(pred_op, str) or
                    pred_op not in valid):
                raise SchemaError("invalid predicate")
            if pred_op == "IN":
                try:
                    value = tuple(value)
                except Exception:
                    raise SchemaError("IN value must be iterable")
            result.append((col, pred_op, value))
        return result

    def _check_expr(self, expr: Any, columns: list[str]) -> None:
        if isinstance(expr, str):
            if expr not in columns:
                raise SchemaError("unknown expression column")
            return
        if not isinstance(expr, (tuple, list)) or not expr:
            raise SchemaError("invalid expression")
        tag = expr[0]
        if tag == "col":
            if len(expr) != 2 or expr[1] not in columns:
                raise SchemaError("invalid column expression")
        elif tag == "lit":
            if len(expr) != 2:
                raise SchemaError("invalid literal expression")
        elif tag in ("add", "sub", "mul", "div"):
            if len(expr) != 3:
                raise SchemaError("invalid arithmetic expression")
            self._check_expr(expr[1], columns)
            self._check_expr(expr[2], columns)
        elif tag == "coalesce":
            if len(expr) < 2:
                raise SchemaError("coalesce needs an argument")
            for arg in expr[1:]:
                self._check_expr(arg, columns)
        else:
            raise SchemaError("invalid expression operator")

    def _validate_spec(self, spec: Any) -> tuple[dict[str, Any], list[str]]:
        if not isinstance(spec, dict) or "op" not in spec:
            raise SchemaError("view spec must be a dict with op")
        # Materialize IN iterables before deep-copying the specification.  This
        # supports generators as well as lists/sets and avoids consuming a
        # generator again during predicate evaluation.
        predicate_fields = ()
        if spec.get("op") == "filter":
            predicate_fields = ("where",)
        elif spec.get("op") == "aggregate":
            predicate_fields = ("having",)
        for field in predicate_fields:
            if not isinstance(spec.get(field), (list, tuple)):
                continue
            spec = dict(spec)
            normalized_where = []
            for item in spec[field]:
                if (isinstance(item, (list, tuple)) and len(item) == 3 and
                        item[1] == "IN"):
                    try:
                        item = (item[0], item[1], tuple(item[2]))
                    except Exception:
                        # Let the normal validator produce SchemaError.
                        pass
                normalized_where.append(item)
            spec[field] = normalized_where
        try:
            s = copy.deepcopy(spec)
        except Exception:
            raise SchemaError("invalid view spec")
        op = s.get("op")
        if op == "filter":
            source = s.get("source")
            cols = self._source_columns(source)
            s["where"] = self._check_where(s.get("where"), cols)
            return s, cols
        if op == "project":
            source = s.get("source")
            cols = self._source_columns(source)
            projections = s.get("columns")
            if not isinstance(projections, dict) or not projections:
                raise SchemaError("project columns must be a non-empty dict")
            if any(not isinstance(c, str) or not c for c in projections):
                raise SchemaError("invalid projection name")
            for expr in projections.values():
                self._check_expr(expr, cols)
            return s, list(projections.keys())
        if op == "distinct":
            return s, self._source_columns(s.get("source"))
        if op == "join":
            left = s.get("left")
            right = s.get("right")
            left_cols = self._source_columns(left)
            right_cols = self._source_columns(right)
            on = s.get("on")
            if not isinstance(on, (list, tuple)) or not on:
                raise SchemaError("join on must be non-empty")
            checked_on = []
            for pair in on:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise SchemaError("invalid join pair")
                lc, rc = pair
                if lc not in left_cols or rc not in right_cols:
                    raise SchemaError("unknown join column")
                checked_on.append((lc, rc))
            s["on"] = checked_on
            how = s.get("how", "inner")
            if how not in ("inner", "left", "semi", "anti"):
                raise SchemaError("invalid join type")
            s["how"] = how
            lp = s.get("left_prefix", "")
            rp = s.get("right_prefix", "")
            if not isinstance(lp, str) or not isinstance(rp, str):
                raise SchemaError("invalid join prefix")
            s["left_prefix"] = lp
            s["right_prefix"] = rp
            if how in ("inner", "left"):
                out = [lp + c for c in left_cols] + [rp + c for c in right_cols]
            else:
                out = [lp + c for c in left_cols]
            if len(set(out)) != len(out):
                raise SchemaError("join column collision")
            return s, out
        if op == "aggregate":
            source = s.get("source")
            cols = self._source_columns(source)
            group_by = s.get("group_by")
            if not isinstance(group_by, (list, tuple)):
                raise SchemaError("group_by must be a list")
            if any(c not in cols for c in group_by):
                raise SchemaError("unknown group_by column")
            s["group_by"] = list(group_by)
            aggs = s.get("aggs")
            if not isinstance(aggs, dict) or not aggs:
                raise SchemaError("aggs must be a non-empty dict")
            valid_funcs = {"COUNT", "SUM", "AVG", "MIN", "MAX"}
            for out_col, agg in aggs.items():
                if not isinstance(out_col, str) or not out_col:
                    raise SchemaError("invalid aggregate output name")
                if not isinstance(agg, (list, tuple)) or len(agg) != 2:
                    raise SchemaError("invalid aggregate")
                func, arg = agg
                if not isinstance(func, str) or func.upper() not in valid_funcs:
                    raise SchemaError("invalid aggregate function")
                func = func.upper()
                if arg == "*":
                    if func != "COUNT":
                        raise SchemaError("* is only valid for COUNT")
                elif arg not in cols:
                    raise SchemaError("unknown aggregate column")
                elif func not in valid_funcs:
                    raise SchemaError("invalid aggregate")
            out = list(group_by) + list(aggs.keys())
            if len(set(out)) != len(out):
                raise SchemaError("aggregate column collision")
            having = s.get("having")
            if having is not None:
                having = self._check_where(having, out)
            s["having"] = having
            return s, out
        if op == "union_all":
            sources = s.get("sources")
            if not isinstance(sources, (list, tuple)) or len(sources) < 2:
                raise SchemaError("union_all needs at least two sources")
            source_cols = [self._source_columns(x) for x in sources]
            if any(cols != source_cols[0] for cols in source_cols[1:]):
                raise SchemaError("union_all schema mismatch")
            return s, list(source_cols[0])
        if op == "recursive_union":
            base = s.get("base")
            step = s.get("step_right")
            base_cols = self._source_columns(base)
            step_cols = self._source_columns(step)
            on = s.get("on")
            if not isinstance(on, (list, tuple)) or not on:
                raise SchemaError("recursive on must be non-empty")
            checked_on = []
            for pair in on:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise SchemaError("invalid recursive join pair")
                lc, rc = pair
                if lc not in base_cols or rc not in step_cols:
                    raise SchemaError("unknown recursive join column")
                checked_on.append((lc, rc))
            s["on"] = checked_on
            projections = s.get("project")
            if not isinstance(projections, dict):
                raise SchemaError("recursive project must be a dict")
            if list(projections.keys()) != base_cols:
                raise SchemaError("recursive project schema mismatch")
            rec_prefix = s.get("rec_prefix", "rec_")
            step_prefix = s.get("step_prefix", "step_")
            if not isinstance(rec_prefix, str) or not isinstance(step_prefix, str):
                raise SchemaError("invalid recursive prefix")
            combined_cols = ([rec_prefix + c for c in base_cols] +
                             [step_prefix + c for c in step_cols])
            if len(set(combined_cols)) != len(combined_cols):
                raise SchemaError("recursive column collision")
            for expr in projections.values():
                self._check_expr(expr, combined_cols)
            s["rec_prefix"] = rec_prefix
            s["step_prefix"] = step_prefix
            max_iterations = s.get("max_iterations", 1000)
            if (isinstance(max_iterations, bool) or
                    not isinstance(max_iterations, int) or max_iterations < 1):
                raise SchemaError("invalid max_iterations")
            s["max_iterations"] = max_iterations
            return s, list(base_cols)
        if op == "window":
            source = s.get("source")
            cols = self._source_columns(source)
            partition_by = s.get("partition_by")
            if not isinstance(partition_by, (list, tuple)):
                raise SchemaError("partition_by must be a list")
            if any(c not in cols for c in partition_by):
                raise SchemaError("unknown partition column")
            s["partition_by"] = list(partition_by)
            s["order_by"] = self._check_order_by(s.get("order_by"), cols)
            windows = s.get("windows")
            if not isinstance(windows, dict) or not windows:
                raise SchemaError("windows must be a non-empty dict")
            valid_funcs = {"ROW_NUMBER", "RANK", "DENSE_RANK",
                           "RUNNING_SUM", "LAG", "LEAD"}
            for out_col, window in windows.items():
                if not isinstance(out_col, str) or not out_col:
                    raise SchemaError("invalid window output name")
                if not isinstance(window, (list, tuple)) or len(window) != 2:
                    raise SchemaError("invalid window function")
                func, arg = window
                if not isinstance(func, str) or func.upper() not in valid_funcs:
                    raise SchemaError("invalid window function")
                func = func.upper()
                if func in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                    if arg is not None:
                        raise SchemaError("window function argument must be None")
                elif arg not in cols:
                    raise SchemaError("unknown window column")
            out = cols + list(windows.keys())
            if len(set(out)) != len(out):
                raise SchemaError("window column collision")
            return s, out
        if op == "top_k":
            source = s.get("source")
            cols = self._source_columns(source)
            partition_by = s.get("partition_by")
            if not isinstance(partition_by, (list, tuple)):
                raise SchemaError("partition_by must be a list")
            if any(c not in cols for c in partition_by):
                raise SchemaError("unknown partition column")
            s["partition_by"] = list(partition_by)
            s["order_by"] = self._check_order_by(s.get("order_by"), cols)
            k = s.get("k")
            if isinstance(k, bool) or not isinstance(k, int) or k < 0:
                raise SchemaError("invalid k")
            return s, list(cols)
        raise SchemaError("unknown view operator")

    def _view_dependencies(self, spec: dict[str, Any]) -> list[str]:
        op = spec["op"]
        if op in ("filter", "project", "distinct", "aggregate", "window", "top_k"):
            return [spec["source"]]
        if op == "join":
            return [spec["left"], spec["right"]]
        if op == "union_all":
            return list(spec["sources"])
        if op == "recursive_union":
            return [spec["base"], spec["step_right"]]
        return []

    def _rebuild_topo(self) -> None:
        indegree = {name: 0 for name in self.views}
        dependents = {name: [] for name in self.views}
        for name, view in self.views.items():
            deps = [d for d in self._view_dependencies(view.spec) if d in self.views]
            indegree[name] = len(set(deps))
            for dep in set(deps):
                dependents[dep].append(name)
        ready = deque(name for name in self.views if indegree[name] == 0)
        result = []
        while ready:
            name = ready.popleft()
            result.append(name)
            for child in dependents[name]:
                indegree[child] -= 1
                if indegree[child] == 0:
                    ready.append(child)
        if len(result) != len(self.views):
            raise SchemaError("cyclic view dependency graph")
        self._topo = result
        self._topo_index = {name: i for i, name in enumerate(result)}
        self._view_dependents = {}
        for name, view in self.views.items():
            for dep in set(self._view_dependencies(view.spec)):
                self._view_dependents.setdefault(dep, []).append(name)

    # ----- public table/view management --------------------------------------

    def create_table(self, name: str, columns: list[str], primary_key: str) -> None:
        if not self._name_valid(name) or name in self.tables or name in self.views:
            raise SchemaError("invalid or duplicate table name")
        if not self._columns_valid(columns):
            raise SchemaError("invalid columns")
        if primary_key not in columns:
            raise SchemaError("primary key is not a column")
        self.tables[name] = _Table(name, list(columns), primary_key)

    def table_columns(self, name: str) -> list[str]:
        if not isinstance(name, str) or name not in self.tables:
            raise SchemaError("unknown table")
        return list(self.tables[name].columns)

    def view_columns(self, name: str) -> list[str]:
        if not isinstance(name, str) or name not in self.views:
            raise SchemaError("unknown view")
        return list(self.views[name].columns)

    def create_view(self, name: str, spec: dict[str, Any]) -> None:
        if not self._name_valid(name) or name in self.tables or name in self.views:
            raise SchemaError("invalid or duplicate view name")
        spec, columns = self._validate_spec(spec)
        view = _View(name, spec, columns)
        op = spec["op"]
        if op == "join":
            view.state = _JoinState()
        elif op == "aggregate":
            source_cols = self._source_columns(spec["source"])
            view.state = _AggregateState(spec["group_by"], spec["aggs"],
                                         spec.get("having"), source_cols)
        elif op == "window":
            source_cols = self._source_columns(spec["source"])
            view.state = _WindowState(spec["partition_by"], spec["order_by"],
                                      spec["windows"], source_cols)
        elif op == "top_k":
            source_cols = self._source_columns(spec["source"])
            view.state = _TopKState(spec["partition_by"], spec["order_by"],
                                    spec["k"], source_cols)
        elif op == "recursive_union":
            base_cols = self._source_columns(spec["base"])
            step_cols = self._source_columns(spec["step_right"])
            view.state = _RecursiveState(
                base_cols, step_cols, spec["on"], spec["project"],
                spec["rec_prefix"], spec["step_prefix"], spec["max_iterations"],
                self._source_bag(spec["base"]), self._source_bag(spec["step_right"])
            )
            self._initial_recursive(view)
            self.views[name] = view
            self._rebuild_topo()
            return
        # For ordinary operators, feed the current source bag as an insertion
        # delta into an empty view.  This also handles bag multiplicities.
        if op in ("filter", "project", "distinct"):
            inputs = {spec["source"]: _bag_delta(self._source_bag(spec["source"]))}
        elif op == "join":
            inputs = {
                spec["left"]: _bag_delta(self._source_bag(spec["left"])),
                spec["right"]: _bag_delta(self._source_bag(spec["right"])),
            }
        elif op == "aggregate":
            inputs = {spec["source"]: _bag_delta(self._source_bag(spec["source"]))}
        elif op == "union_all":
            inputs = {src: _bag_delta(self._source_bag(src)) for src in spec["sources"]}
        elif op == "window":
            inputs = {spec["source"]: _bag_delta(self._source_bag(spec["source"]))}
        elif op == "top_k":
            inputs = {spec["source"]: _bag_delta(self._source_bag(spec["source"]))}
        else:  # pragma: no cover - validation above is exhaustive
            raise SchemaError("unknown operator")
        self._update_view(view, inputs, initial=True)
        self.views[name] = view
        self._rebuild_topo()

    def drop_view(self, name: str) -> None:
        if not isinstance(name, str) or name not in self.views:
            raise SchemaError("unknown view")
        for other_name, other in self.views.items():
            if other_name != name and name in self._view_dependencies(other.spec):
                raise DependencyError("view is still depended upon")
        del self.views[name]
        for sub_id in list(self._subscribers.pop(name, {})):
            self._sub_to_view.pop(sub_id, None)
        self._rebuild_topo()

    # ----- base-table batch operations ---------------------------------------

    def _source_bag(self, name: str) -> _Bag:
        if name in self.tables:
            return self.tables[name].bag
        if name in self.views:
            return self.views[name].bag
        raise SchemaError("unknown source")

    def _touch(self, table: _Table, pk_key: tuple, journal: dict) -> None:
        if table.name not in journal:
            journal[table.name] = {}
        touched = journal[table.name]
        if pk_key not in touched:
            row = table.rows.get(pk_key)
            touched[pk_key] = _copy_row(row) if row is not None else None

    def _rollback_base(self, journal: dict) -> None:
        for table_name, touched in journal.items():
            table = self.tables[table_name]
            for pk_key, initial in touched.items():
                current = table.rows.get(pk_key)
                if current is not None:
                    table.bag.rows.pop(_row_key(current, table.columns), None)
                if initial is None:
                    table.rows.pop(pk_key, None)
                else:
                    row = _copy_row(initial)
                    table.rows[pk_key] = row
                    table.bag.rows[_row_key(row, table.columns)] = _Entry(1, row)

    def _apply_op(self, op: Any, journal: dict) -> None:
        if not isinstance(op, (tuple, list)) or not op:
            raise SchemaError("invalid operation")
        tag = op[0]
        if tag == "insert":
            if len(op) != 3:
                raise SchemaError("invalid insert")
            _, table_name, row = op
            if not isinstance(table_name, str) or table_name not in self.tables:
                raise SchemaError("unknown table")
            table = self.tables[table_name]
            if not isinstance(row, dict):
                raise SchemaError("row must be a dict")
            if any(c not in table.columns for c in row):
                raise SchemaError("unknown insert column")
            pk = table.primary_key
            if pk not in row or row[pk] is None:
                raise ConstraintError("missing primary key")
            full = {c: _copy_row({c: row.get(c)})[c] for c in table.columns}
            pk_key = _value_key(full[pk])
            self._touch(table, pk_key, journal)
            if pk_key in table.rows:
                raise ConstraintError("duplicate primary key")
            table.rows[pk_key] = full
            table.bag.rows[_row_key(full, table.columns)] = _Entry(1, full)
            return
        if tag == "update":
            if len(op) != 4:
                raise SchemaError("invalid update")
            _, table_name, pk_value, updates = op
            if not isinstance(table_name, str) or table_name not in self.tables:
                raise SchemaError("unknown table")
            table = self.tables[table_name]
            if not isinstance(updates, dict):
                raise SchemaError("updates must be a dict")
            if any(c not in table.columns for c in updates):
                raise SchemaError("unknown update column")
            pk_key = _value_key(pk_value)
            current = table.rows.get(pk_key)
            if current is None:
                raise ConstraintError("unknown primary key")
            pk = table.primary_key
            if pk in updates and not _values_equal(updates[pk], pk_value):
                raise ConstraintError("primary key cannot be modified")
            self._touch(table, pk_key, journal)
            new_row = dict(current)
            for col, value in updates.items():
                if col != pk:
                    new_row[col] = copy.deepcopy(value)
            old_key = _row_key(current, table.columns)
            table.bag.rows.pop(old_key, None)
            table.rows[pk_key] = new_row
            table.bag.rows[_row_key(new_row, table.columns)] = _Entry(1, new_row)
            return
        if tag == "delete":
            if len(op) != 3:
                raise SchemaError("invalid delete")
            _, table_name, pk_value = op
            if not isinstance(table_name, str) or table_name not in self.tables:
                raise SchemaError("unknown table")
            table = self.tables[table_name]
            pk_key = _value_key(pk_value)
            current = table.rows.get(pk_key)
            if current is None:
                raise ConstraintError("unknown primary key")
            self._touch(table, pk_key, journal)
            del table.rows[pk_key]
            table.bag.rows.pop(_row_key(current, table.columns), None)
            return
        raise SchemaError("unknown operation")

    def _base_deltas(self, journal: dict) -> dict[str, dict[tuple, list]]:
        result: dict[str, dict[tuple, list]] = {}
        for table_name, touched in journal.items():
            table = self.tables[table_name]
            delta: dict[tuple, list] = {}
            for pk_key, initial in touched.items():
                final = table.rows.get(pk_key)
                if initial is None and final is not None:
                    _delta_add(delta, _row_key(final, table.columns), 1, final)
                elif initial is not None and final is None:
                    _delta_add(delta, _row_key(initial, table.columns), -1, initial)
                elif initial is not None and final is not None:
                    old_key = _row_key(initial, table.columns)
                    new_key = _row_key(final, table.columns)
                    if old_key != new_key:
                        _delta_add(delta, old_key, -1, initial)
                        _delta_add(delta, new_key, 1, final)
            if delta:
                result[table_name] = delta
        return result

    def apply_batch(self, ops: list[tuple]) -> int:
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be a list")
        journal: dict[str, dict[tuple, Any]] = {}
        try:
            for op in ops:
                self._apply_op(op, journal)
        except Exception:
            self._rollback_base(journal)
            raise
        base_deltas = self._base_deltas(journal)
        if not base_deltas:
            self.version += 1
            return self.version
        view_deltas: dict[str, dict[tuple, list]] = {}
        # Only views reachable from a changed source can have a delta.  The
        # traversal is over the DAG, not over every operator's rows.
        affected: set[str] = set()
        queue = deque(base_deltas.keys())
        while queue:
            source = queue.popleft()
            for child in self._view_dependents.get(source, ()):
                if child not in affected:
                    affected.add(child)
                    queue.append(child)
        ordered_affected = sorted(affected, key=self._topo_index.__getitem__)
        try:
            for name in ordered_affected:
                view = self.views[name]
                inputs: dict[str, dict[tuple, list]] = {}
                for source in self._view_dependencies(view.spec):
                    if source in self.tables:
                        inputs[source] = base_deltas.get(source, {})
                    else:
                        inputs[source] = view_deltas.get(source, {})
                if not any(inputs.values()):
                    view_deltas[name] = {}
                    continue
                view_deltas[name] = self._update_view(view, inputs)
        except Exception:
            # Operation validation is complete before this point.  Restore the
            # base side as well; valid operator updates are not expected to fail.
            self._rollback_base(journal)
            raise
        self.version += 1
        for name in ordered_affected:
            delta = view_deltas.get(name, {})
            if not delta or name not in self._subscribers:
                continue
            items = [
                (weight, _copy_row(row))
                for key, (weight, row) in delta.items() if weight != 0
            ]
            if not items:
                continue
            for callback in list(self._subscribers[name].values()):
                # Each callback gets its own list and row dictionaries.
                callback(name, [(weight, _copy_row(row)) for weight, row in items])
        return self.version

    # ----- simple operators ---------------------------------------------------

    def _update_view(self, view: _View, inputs: dict[str, dict[tuple, list]],
                     initial: bool = False) -> dict[tuple, list]:
        op = view.kind
        if op == "filter":
            source = view.spec["source"]
            delta: dict[tuple, list] = {}
            for key, (weight, row) in inputs.get(source, {}).items():
                if all(_pred_match(row, c, p, v)
                       for c, p, v in view.spec["where"]):
                    _delta_add(delta, key, weight, row)
            _bag_apply(view.bag, delta)
            return delta
        if op == "project":
            source = view.spec["source"]
            delta = {}
            out_cols = view.columns
            for key, (weight, row) in inputs.get(source, {}).items():
                out = {
                    out_col: _eval_expr(expr, row)
                    for out_col, expr in view.spec["columns"].items()
                }
                _delta_add(delta, _row_key(out, out_cols), weight, out)
            _bag_apply(view.bag, delta)
            return delta
        if op == "distinct":
            source = view.spec["source"]
            source_bag = self._source_bag(source)
            delta = {}
            for key, (weight, row) in inputs.get(source, {}).items():
                current = source_bag.rows.get(key)
                new_count = current.weight if current is not None else 0
                old_count = new_count - weight
                change = int(new_count > 0) - int(old_count > 0)
                if change:
                    _delta_add(delta, key, change, row)
            _bag_apply(view.bag, delta)
            return delta
        if op == "union_all":
            delta = {}
            for source in view.spec["sources"]:
                for key, (weight, row) in inputs.get(source, {}).items():
                    _delta_add(delta, key, weight, row)
            _bag_apply(view.bag, delta)
            return delta
        if op == "join":
            return self._join_delta(view, inputs)
        if op == "aggregate":
            return self._aggregate_delta(view, inputs[view.spec["source"]], initial)
        if op == "window":
            return self._window_delta(view, inputs[view.spec["source"]])
        if op == "top_k":
            return self._topk_delta(view, inputs[view.spec["source"]])
        if op == "recursive_union":
            return self._recursive_delta(view, inputs)
        raise SchemaError("unknown operator")

    # ----- joins --------------------------------------------------------------

    @staticmethod
    def _join_key(row: dict[str, Any], columns: list[str]) -> Any:
        values = []
        for col in columns:
            value = row.get(col)
            if value is None:
                return None
            values.append(_value_key(value))
        return tuple(values)

    @staticmethod
    def _index_apply(index_rows: dict[tuple, _Entry],
                     by_join: dict[Any, dict[tuple, _Entry]],
                     delta: dict[tuple, list], join_columns: list[str]) -> None:
        for key, (weight, row) in delta.items():
            old = index_rows.get(key)
            old_weight = old.weight if old is not None else 0
            new_weight = old_weight + weight
            if new_weight < 0:
                raise IVMError("negative join input multiplicity")
            jk = IVMEngine._join_key(row, join_columns)
            bucket = by_join.get(jk)
            if new_weight == 0:
                if old is not None:
                    index_rows.pop(key, None)
                    if bucket is not None:
                        bucket.pop(key, None)
                        if not bucket:
                            by_join.pop(jk, None)
                continue
            entry = _Entry(new_weight, row if old is None or weight > 0 else old.row)
            index_rows[key] = entry
            if bucket is None:
                bucket = {}
                by_join[jk] = bucket
            bucket[key] = entry

    def _join_delta(self, view: _View, inputs: dict[str, dict[tuple, list]]) -> dict[tuple, list]:
        spec = view.spec
        left_name, right_name = spec["left"], spec["right"]
        d_left = inputs.get(left_name, {})
        d_right = inputs.get(right_name, {})
        if not d_left and not d_right:
            return {}
        state: _JoinState = view.state
        left_cols = self._source_columns(left_name)
        right_cols = self._source_columns(right_name)
        left_join_cols = [x[0] for x in spec["on"]]
        right_join_cols = [x[1] for x in spec["on"]]
        lp, rp = spec["left_prefix"], spec["right_prefix"]
        how = spec["how"]
        delta: dict[tuple, list] = {}

        # Group changed rows by their join key.  None is a non-match bucket.
        changed_left: dict[Any, list[tuple]] = {}
        changed_right: dict[Any, list[tuple]] = {}
        for key, (weight, row) in d_left.items():
            jk = self._join_key(row, left_join_cols)
            changed_left.setdefault(jk, []).append((key, weight, row))
        for key, (weight, row) in d_right.items():
            jk = self._join_key(row, right_join_cols)
            changed_right.setdefault(jk, []).append((key, weight, row))

        def pair_row(left_row: dict[str, Any], right_row: dict[str, Any]) -> dict[str, Any]:
            result = {lp + c: left_row.get(c) for c in left_cols}
            result.update({rp + c: right_row.get(c) for c in right_cols})
            return result

        def left_only_row(left_row: dict[str, Any], padded: bool = False) -> dict[str, Any]:
            if how in ("semi", "anti"):
                return {lp + c: left_row.get(c) for c in left_cols}
            result = {lp + c: left_row.get(c) for c in left_cols}
            if padded:
                result.update({rp + c: None for c in right_cols})
            return result

        # Inner/left matched-pair multiplicities.  The three terms are
        # dL*oldR, oldL*dR, and dL*dR, respectively.
        if how in ("inner", "left"):
            for jk in set(changed_left) | set(changed_right):
                if jk is None:
                    continue
                old_l_bucket = state.left_by_join.get(jk, {})
                old_r_bucket = state.right_by_join.get(jk, {})
                dl_rows = changed_left.get(jk, [])
                dr_rows = changed_right.get(jk, [])
                for lk, dl_weight, dl_row in dl_rows:
                    old_l = old_l_bucket.get(lk)
                    left_row = old_l.row if old_l is not None else dl_row
                    for rk, right_entry in old_r_bucket.items():
                        _delta_add(delta, _row_key(pair_row(left_row, right_entry.row),
                                                   view.columns),
                                   dl_weight * right_entry.weight,
                                   pair_row(left_row, right_entry.row))
                    for rk, dr_weight, dr_row in dr_rows:
                        old_r = old_r_bucket.get(rk)
                        old_r_weight = old_r.weight if old_r is not None else 0
                        right_row = old_r.row if old_r is not None else dr_row
                        # oldL*dR is handled by the following all-old-left
                        # loop; adding it here would double-count self-joins and
                        # batches which mutate both inputs.
                        _delta_add(delta, _row_key(pair_row(left_row, right_row), view.columns),
                                   dl_weight * dr_weight, pair_row(left_row, right_row))
                for rk, dr_weight, dr_row in dr_rows:
                    old_r = old_r_bucket.get(rk)
                    right_row = old_r.row if old_r is not None else dr_row
                    for lk, left_entry in old_l_bucket.items():
                        _delta_add(delta, _row_key(pair_row(left_entry.row, right_row),
                                                   view.columns),
                                   left_entry.weight * dr_weight,
                                   pair_row(left_entry.row, right_row))

        # Existence-sensitive joins also need every old left row in a bucket
        # when the right side changes, since unmatched status can flip globally.
        affected_keys = set(changed_left) | set(changed_right)
        for jk in affected_keys:
            old_l_bucket = state.left_by_join.get(jk, {})
            old_r_bucket = state.right_by_join.get(jk, {})
            dl_map = {key: weight for key, weight, _ in changed_left.get(jk, [])}
            dr_total = sum(weight for _, weight, _ in changed_right.get(jk, []))
            old_r_total = sum(entry.weight for entry in old_r_bucket.values())
            new_r_total = old_r_total + dr_total
            if jk is None:
                left_items = list(changed_left.get(jk, []))
            elif dr_total != 0 or jk in changed_right:
                left_items = [(key, 0, entry.row) for key, entry in old_l_bucket.items()]
                left_items.extend(changed_left.get(jk, []))
                # De-duplicate changed rows while retaining their delta weight.
                seen = set()
                unique = []
                for key, weight, row in left_items:
                    if key not in seen:
                        seen.add(key)
                        unique.append((key, dl_map.get(key, 0), row))
                left_items = unique
            else:
                left_items = changed_left.get(jk, [])
            for lk, dl_weight, dl_row in left_items:
                old_l = old_l_bucket.get(lk)
                old_l_weight = old_l.weight if old_l is not None else 0
                new_l_weight = old_l_weight + dl_map.get(lk, 0)
                left_row = old_l.row if old_l is not None else dl_row
                old_match = jk is not None and old_r_total > 0
                new_match = jk is not None and new_r_total > 0
                if how == "left":
                    old_weight = old_l_weight if not old_match else 0
                    new_weight = new_l_weight if not new_match else 0
                    change = new_weight - old_weight
                    if change:
                        out = left_only_row(left_row, padded=True)
                        _delta_add(delta, _row_key(out, view.columns), change, out)
                elif how == "semi":
                    old_weight = old_l_weight if old_match else 0
                    new_weight = new_l_weight if new_match else 0
                    change = new_weight - old_weight
                    if change:
                        out = left_only_row(left_row)
                        _delta_add(delta, _row_key(out, view.columns), change, out)
                elif how == "anti":
                    old_weight = old_l_weight if not old_match else 0
                    new_weight = new_l_weight if not new_match else 0
                    change = new_weight - old_weight
                    if change:
                        out = left_only_row(left_row)
                        _delta_add(delta, _row_key(out, view.columns), change, out)

        _bag_apply(view.bag, delta)
        self._index_apply(state.left_rows, state.left_by_join, d_left, left_join_cols)
        self._index_apply(state.right_rows, state.right_by_join, d_right, right_join_cols)
        return delta

    # ----- aggregates ---------------------------------------------------------

    @staticmethod
    def _partition_key(row: dict[str, Any], columns: list[str]) -> tuple:
        return tuple(_value_key(row.get(c)) for c in columns)

    def _aggregate_output(self, state: _AggregateState, group: _AggGroup) -> dict[str, Any] | None:
        if state.group_by and group.count_star == 0:
            return None
        row: dict[str, Any] = {}
        for col, value in zip(state.group_by, group.group_values):
            row[col] = value
        needed_min = {arg for func, arg in state.aggs.values()
                      if isinstance(func, str) and func.upper() == "MIN" and arg != "*"}
        needed_max = {arg for func, arg in state.aggs.values()
                      if isinstance(func, str) and func.upper() == "MAX" and arg != "*"}
        for out_col, (func, arg) in state.aggs.items():
            func = func.upper()
            if func == "COUNT" and arg == "*":
                value = group.count_star
            else:
                stats = group.values.get(arg)
                if stats is None or stats.count == 0:
                    value = 0 if func == "COUNT" else None
                elif func == "COUNT":
                    value = stats.count
                elif func == "SUM":
                    value = stats.total
                elif func == "AVG":
                    try:
                        value = float(stats.total) / stats.count
                    except (TypeError, ValueError, OverflowError):
                        value = None
                elif func == "MIN":
                    value = stats.minimum()
                elif func == "MAX":
                    value = stats.maximum()
                else:
                    value = None
            row[out_col] = value
        if state.having and not all(_pred_match(row, c, p, v)
                                    for c, p, v in state.having):
            return None
        return row

    def _aggregate_delta(self, view: _View, source_delta: dict[tuple, list],
                         initial: bool = False) -> dict[tuple, list]:
        state: _AggregateState = view.state
        if not source_delta and not (initial and not state.group_by):
            return {}
        by_group: dict[tuple, list[tuple]] = {}
        for key, (weight, row) in source_delta.items():
            gkey = self._partition_key(row, state.group_by)
            by_group.setdefault(gkey, []).append((key, weight, row))
        delta: dict[tuple, list] = {}
        for gkey, changes in by_group.items():
            group = state.groups.get(gkey)
            old_group = group
            # At creation the view bag is empty even though a global aggregate
            # state object was pre-created.  Thus no old output contributes a
            # retraction during initial materialization.
            old_row = (self._aggregate_output(state, old_group)
                       if old_group is not None and not initial else None)
            if group is None:
                first_row = changes[0][2]
                group = _AggGroup(tuple(first_row.get(c) for c in state.group_by))
                state.groups[gkey] = group
            if group.count_star == 0 and changes and changes[0][1] > 0:
                group.group_values = tuple(changes[0][2].get(c) for c in state.group_by)
            needed_min = {arg for func, arg in state.aggs.values()
                          if isinstance(func, str) and func.upper() == "MIN" and arg != "*"}
            needed_max = {arg for func, arg in state.aggs.values()
                          if isinstance(func, str) and func.upper() == "MAX" and arg != "*"}
            agg_columns = {arg for func, arg in state.aggs.values() if arg != "*"}
            for _, weight, row in changes:
                group.count_star += weight
                for col in agg_columns:
                    value = row.get(col)
                    if value is None:
                        continue
                    stats = group.values.get(col)
                    if stats is None:
                        stats = _ColStats()
                        group.values[col] = stats
                    stats.count += weight
                    try:
                        stats.total += value * weight
                    except Exception:
                        stats.total = None
                    stats.add(value, weight, col in needed_min, col in needed_max)
                    if stats.count == 0:
                        # Avoid floating-point residue after a group empties;
                        # the next insertion starts from a clean accumulator.
                        stats.total = 0
            new_row = self._aggregate_output(state, group)
            if state.group_by and group.count_star == 0:
                state.groups.pop(gkey, None)
            old_key = _row_key(old_row, view.columns) if old_row is not None else None
            new_key = _row_key(new_row, view.columns) if new_row is not None else None
            if old_row is not None:
                _delta_add(delta, old_key, -1, old_row)
            if new_row is not None:
                _delta_add(delta, new_key, 1, new_row)
        # The global aggregate is always present after initial materialization,
        # including when the source is empty.  Handle that case explicitly.
        if initial and not state.group_by and not by_group:
            group = state.groups[()]
            row = self._aggregate_output(state, group)
            if row is not None:
                _delta_add(delta, _row_key(row, view.columns), 1, row)
        _bag_apply(view.bag, delta)
        return delta

    # ----- windows ------------------------------------------------------------

    def _window_output(self, state: _WindowState,
                       partition: _WindowPartition) -> dict[tuple, _Entry]:
        if not partition.rows:
            return {}
        items = list(partition.rows.items())
        items.sort(key=cmp_to_key(
            lambda a, b: _compare_rows(a[1].row, b[1].row,
                                       state.source_columns, state.order_by)
        ))
        expanded: list[dict[str, Any]] = []
        for _, entry in items:
            for _ in range(entry.weight):
                expanded.append(entry.row)
        n = len(expanded)
        order_cols = [c for c, _ in state.order_by]
        ranks = [0] * n
        dense_ranks = [0] * n
        previous_key = None
        dense = 0
        for i, row in enumerate(expanded):
            key = tuple(_value_key(row.get(c)) for c in order_cols)
            if i == 0 or key != previous_key:
                dense += 1
                ranks[i] = i + 1
                dense_ranks[i] = dense
                previous_key = key
            else:
                ranks[i] = ranks[i - 1]
                dense_ranks[i] = dense_ranks[i - 1]
        running: dict[str, list] = {}
        lag: dict[str, list] = {}
        lead: dict[str, list] = {}
        for out_col, (func, arg) in state.windows.items():
            func = func.upper()
            if func == "RUNNING_SUM":
                values = [None] * n
                total: Any = 0
                has_value = False
                for i, row in enumerate(expanded):
                    value = row.get(arg)
                    if value is not None:
                        try:
                            total += value
                            has_value = True
                        except Exception:
                            has_value = False
                    values[i] = total if has_value else None
                running[out_col] = values
            elif func == "LAG":
                lag[out_col] = [expanded[i - 1].get(arg) if i > 0 else None
                                for i in range(n)]
            elif func == "LEAD":
                lead[out_col] = [expanded[i + 1].get(arg) if i + 1 < n else None
                                 for i in range(n)]
        result = _Bag()
        for i, source_row in enumerate(expanded):
            row = {c: source_row.get(c) for c in state.source_columns}
            for out_col, (func, arg) in state.windows.items():
                func = func.upper()
                if func == "ROW_NUMBER":
                    value = i + 1
                elif func == "RANK":
                    value = ranks[i]
                elif func == "DENSE_RANK":
                    value = dense_ranks[i]
                elif func == "RUNNING_SUM":
                    value = running[out_col][i]
                elif func == "LAG":
                    value = lag[out_col][i]
                else:
                    value = lead[out_col][i]
                row[out_col] = value
            key = _row_key(row, state.output_columns)
            _add_bag_entry(result, key, 1, row)
        return result.rows

    def _window_delta(self, view: _View, source_delta: dict[tuple, list]) -> dict[tuple, list]:
        if not source_delta:
            return {}
        state: _WindowState = view.state
        by_partition: dict[tuple, list[tuple]] = {}
        for key, (weight, row) in source_delta.items():
            pkey = self._partition_key(row, state.partition_by)
            by_partition.setdefault(pkey, []).append((key, weight, row))
        delta: dict[tuple, list] = {}
        for pkey, changes in by_partition.items():
            partition = state.partitions.get(pkey)
            if partition is None:
                partition = _WindowPartition()
                state.partitions[pkey] = partition
            old_output = partition.output
            for key, (weight, row) in ((x[0], (x[1], x[2])) for x in changes):
                old = partition.rows.get(key)
                old_weight = old.weight if old is not None else 0
                new_weight = old_weight + weight
                if new_weight < 0:
                    raise IVMError("negative window input multiplicity")
                if new_weight == 0:
                    partition.rows.pop(key, None)
                else:
                    partition.rows[key] = _Entry(
                        new_weight, row if old is None or weight > 0 else old.row
                    )
            new_output = self._window_output(state, partition)
            for key in set(old_output) | set(new_output):
                old_entry = old_output.get(key)
                new_entry = new_output.get(key)
                old_weight = old_entry.weight if old_entry is not None else 0
                new_weight = new_entry.weight if new_entry is not None else 0
                change = new_weight - old_weight
                if change:
                    row = new_entry.row if new_entry is not None else old_entry.row
                    _delta_add(delta, key, change, row)
            partition.output = new_output
            if not partition.rows and not new_output:
                state.partitions.pop(pkey, None)
        _bag_apply(view.bag, delta)
        return delta

    # ----- top-k --------------------------------------------------------------

    def _topk_push(self, state: _TopKState, partition: _TopKPartition,
                   key: tuple, entry: _Entry) -> None:
        version = partition.versions.get(key, 0) + 1
        partition.versions[key] = version
        partition.serial += 1
        heapq.heappush(partition.heap, (
            _HeapOrder(entry.row, state.source_columns, state.order_by),
            partition.serial, key, version
        ))

    def _topk_clean(self, partition: _TopKPartition) -> None:
        while partition.heap:
            item = partition.heap[0]
            key, version = item[2], item[3]
            entry = partition.rows.get(key)
            if entry is None or partition.versions.get(key) != version:
                heapq.heappop(partition.heap)
            else:
                break

    def _topk_select(self, partition: _TopKPartition, k: int) -> dict[tuple, int]:
        if k == 0:
            return {}
        temporary = []
        selected: dict[tuple, int] = {}
        remaining = k
        while remaining > 0:
            self._topk_clean(partition)
            if not partition.heap:
                break
            item = heapq.heappop(partition.heap)
            key, version = item[2], item[3]
            entry = partition.rows.get(key)
            if entry is None or partition.versions.get(key) != version:
                continue
            take = min(entry.weight, remaining)
            selected[key] = selected.get(key, 0) + take
            remaining -= take
            temporary.append(item)
            if take < entry.weight:
                break
        for item in temporary:
            heapq.heappush(partition.heap, item)
        return selected

    def _topk_delta(self, view: _View, source_delta: dict[tuple, list]) -> dict[tuple, list]:
        if not source_delta:
            return {}
        state: _TopKState = view.state
        by_partition: dict[tuple, list[tuple]] = {}
        for key, (weight, row) in source_delta.items():
            pkey = self._partition_key(row, state.partition_by)
            by_partition.setdefault(pkey, []).append((key, weight, row))
        delta: dict[tuple, list] = {}
        for pkey, changes in by_partition.items():
            partition = state.partitions.get(pkey)
            if partition is None:
                partition = _TopKPartition()
                state.partitions[pkey] = partition
            for key, weight, row in changes:
                old = partition.rows.get(key)
                old_weight = old.weight if old is not None else 0
                new_weight = old_weight + weight
                if new_weight < 0:
                    raise IVMError("negative top_k input multiplicity")
                if new_weight == 0:
                    partition.rows.pop(key, None)
                    partition.versions[key] = partition.versions.get(key, 0) + 1
                else:
                    entry = _Entry(new_weight, row if old is None or weight > 0 else old.row)
                    partition.rows[key] = entry
                    self._topk_push(state, partition, key, entry)
            old_selected = partition.selected
            new_selected = self._topk_select(partition, state.k)
            for key in set(old_selected) | set(new_selected):
                old_weight = old_selected.get(key, 0)
                new_weight = new_selected.get(key, 0)
                change = new_weight - old_weight
                if not change:
                    continue
                current = partition.rows.get(key)
                old_view_entry = view.bag.rows.get(key)
                if current is not None:
                    row = current.row
                elif old_view_entry is not None:
                    row = old_view_entry.row
                else:  # pragma: no cover - inconsistent internal state
                    continue
                _delta_add(delta, key, change, row)
            partition.selected = new_selected
            if not partition.rows and not new_selected:
                state.partitions.pop(pkey, None)
        _bag_apply(view.bag, delta)
        return delta

    # ----- recursive union / localized DRed ----------------------------------

    def _mark_recursive_old(self, state: _RecursiveState, key: tuple) -> None:
        if key not in state.old_r:
            state.old_r[key] = state.r_rows.get(key)

    def _add_recursive_row(self, state: _RecursiveState, key: tuple,
                           row: dict[str, Any], mark: bool = True) -> None:
        if key in state.r_rows:
            return
        if mark:
            self._mark_recursive_old(state, key)
        state.r_rows[key] = row
        rec_key = state._rec_join_key(row)
        if rec_key is not None:
            state.r_by_rec.setdefault(rec_key, set()).add(key)

    def _remove_recursive_pair(self, state: _RecursiveState, parent: tuple,
                               child: tuple, template: tuple) -> None:
        pair = (parent, child)
        templates = state.pair_templates.get(pair)
        if not templates:
            return
        templates.discard(template)
        edges = state.template_edges.get(template)
        if edges is not None:
            edges.discard(pair)
        if not templates:
            state.pair_templates.pop(pair, None)
            bucket = state.children.get(parent)
            if bucket is not None:
                bucket.discard(child)
            bucket = state.parents.get(child)
            if bucket is not None:
                bucket.discard(parent)

    def _add_recursive_pair(self, state: _RecursiveState, parent: tuple,
                            child: tuple, template: tuple) -> None:
        pair = (parent, child)
        templates = state.pair_templates.get(pair)
        if templates is None:
            templates = set()
            state.pair_templates[pair] = templates
            state.children.setdefault(parent, set()).add(child)
            state.parents.setdefault(child, set()).add(parent)
        templates.add(template)
        state.template_edges.setdefault(template, set()).add(pair)

    def _remove_recursive_row(self, state: _RecursiveState, key: tuple) -> None:
        if key not in state.r_rows:
            return
        self._mark_recursive_old(state, key)
        # Remove outgoing and incoming derivation edges before removing the node.
        for child in list(state.children.get(key, ())):
            for template in list(state.pair_templates.get((key, child), ())):
                self._remove_recursive_pair(state, key, child, template)
        for parent in list(state.parents.get(key, ())):
            for template in list(state.pair_templates.get((parent, key), ())):
                self._remove_recursive_pair(state, parent, key, template)
        rec_key = state._rec_join_key(state.r_rows[key])
        if rec_key is not None:
            bucket = state.r_by_rec.get(rec_key)
            if bucket is not None:
                bucket.discard(key)
                if not bucket:
                    state.r_by_rec.pop(rec_key, None)
        del state.r_rows[key]

    def _recursive_region(self, state: _RecursiveState,
                          seeds: set[tuple] | list[tuple]) -> set[tuple]:
        region: set[tuple] = set()
        queue = deque(seeds)
        while queue:
            parent = queue.popleft()
            if parent in region or parent not in state.r_rows:
                continue
            region.add(parent)
            for child in list(state.children.get(parent, ())):
                if child in state.r_rows and child not in region:
                    queue.append(child)
        return region

    def _recursive_boundary(self, state: _RecursiveState,
                            region: set[tuple]) -> set[tuple]:
        boundary: set[tuple] = set()
        for child in region:
            for parent in state.parents.get(child, ()):
                if parent not in region and parent in state.r_rows:
                    boundary.add(parent)
        return boundary

    def _rederive_region(self, state: _RecursiveState, region: set[tuple],
                         boundary: set[tuple]) -> None:
        new_rows: dict[tuple, dict[str, Any]] = {}
        queue: deque = deque()
        for key in region:
            if state.base_counts.get(key, 0) > 0:
                new_rows[key] = state.base_rows[key]
                queue.append(key)
        for parent in boundary:
            if parent in state.r_rows:
                queue.append(parent)
        queued = set()
        while queue:
            parent = queue.popleft()
            if parent in queued:
                continue
            queued.add(parent)
            if parent not in state.r_rows and parent not in new_rows:
                continue
            parent_row = state.r_rows.get(parent) or new_rows.get(parent)
            rec_key = state._rec_join_key(parent_row)
            if rec_key is None:
                continue
            for template in list(state.step_by_rec.get(rec_key, ())):
                child, child_row = state.derive(parent_row, state.step_rows[template])
                if child not in region:
                    continue
                self._add_recursive_pair(state, parent, child, template)
                if child not in new_rows:
                    new_rows[child] = child_row
                    queue.append(child)
        for key, row in new_rows.items():
            # These nodes were old members of the over-deleted region, so their
            # old membership was already journaled by _remove_recursive_row.
            state.r_rows[key] = row
            rec_key = state._rec_join_key(row)
            if rec_key is not None:
                state.r_by_rec.setdefault(rec_key, set()).add(key)

    def _delete_recursive_base(self, state: _RecursiveState, key: tuple) -> None:
        region = self._recursive_region(state, [key])
        state.base_counts.pop(key, None)
        state.base_rows.pop(key, None)
        boundary = self._recursive_boundary(state, region)
        for node in list(region):
            self._remove_recursive_row(state, node)
        self._rederive_region(state, region, boundary)

    def _delete_recursive_step_with_row(self, state: _RecursiveState, key: tuple,
                                        row: dict[str, Any]) -> None:
        direct = {child for parent, child in state.template_edges.get(key, ())
                  if child in state.r_rows}
        region = self._recursive_region(state, direct)
        rec_key = state._step_join_key(row)
        if rec_key is not None:
            bucket = state.step_by_rec.get(rec_key)
            if bucket is not None:
                bucket.discard(key)
                if not bucket:
                    state.step_by_rec.pop(rec_key, None)
        state.step_counts.pop(key, None)
        state.step_rows.pop(key, None)
        for parent, child in list(state.template_edges.get(key, ())):
            self._remove_recursive_pair(state, parent, child, key)
        state.template_edges.pop(key, None)
        boundary = self._recursive_boundary(state, region)
        for node in list(region):
            self._remove_recursive_row(state, node)
        self._rederive_region(state, region, boundary)

    def _full_recursive_propagate(self, state: _RecursiveState,
                                  queue: deque) -> None:
        processed: set[tuple] = set()
        while queue:
            parent = queue.popleft()
            if parent in processed or parent not in state.r_rows:
                continue
            processed.add(parent)
            parent_row = state.r_rows[parent]
            rec_key = state._rec_join_key(parent_row)
            if rec_key is None:
                continue
            for template in list(state.step_by_rec.get(rec_key, ())):
                child, child_row = state.derive(parent_row, state.step_rows[template])
                self._add_recursive_pair(state, parent, child, template)
                if child not in state.r_rows:
                    self._add_recursive_row(state, child, child_row)
                    queue.append(child)

    def _insert_recursive_base(self, state: _RecursiveState, key: tuple,
                               row: dict[str, Any], count: int) -> None:
        state.base_counts[key] = count
        state.base_rows[key] = row
        if key not in state.r_rows:
            self._add_recursive_row(state, key, row)
            self._full_recursive_propagate(state, deque([key]))

    def _insert_recursive_step(self, state: _RecursiveState, key: tuple,
                               row: dict[str, Any], count: int) -> None:
        state.step_counts[key] = count
        state.step_rows[key] = row
        state.template_edges.setdefault(key, set())
        rec_key = state._step_join_key(row)
        if rec_key is not None:
            state.step_by_rec.setdefault(rec_key, set()).add(key)
            parents = list(state.r_by_rec.get(rec_key, ()))
        else:
            parents = []
        queue: deque = deque()
        for parent in parents:
            parent_row = state.r_rows[parent]
            child, child_row = state.derive(parent_row, row)
            self._add_recursive_pair(state, parent, child, key)
            if child not in state.r_rows:
                self._add_recursive_row(state, child, child_row)
                queue.append(child)
        self._full_recursive_propagate(state, queue)

    def _initial_recursive(self, view: _View) -> None:
        state: _RecursiveState = view.state
        queue = deque(state.base_rows.keys())
        for key in list(queue):
            self._add_recursive_row(state, key, state.base_rows[key], mark=False)
        self._full_recursive_propagate(state, queue)
        view.bag.rows = {key: _Entry(1, row) for key, row in state.r_rows.items()}

    def _recursive_delta(self, view: _View,
                         inputs: dict[str, dict[tuple, list]]) -> dict[tuple, list]:
        state: _RecursiveState = view.state
        base_delta = inputs.get(view.spec["base"], {})
        step_delta = inputs.get(view.spec["step_right"], {})
        if not base_delta and not step_delta:
            return {}
        state.old_r = {}
        base_insert: list[tuple] = []
        base_delete: list[tuple] = []
        step_insert: list[tuple] = []
        step_delete: list[tuple] = []
        # First classify transitions and update counts which do not change set
        # membership.  Deletions are performed before insertions so a batch is
        # equivalent to a sequence of valid intermediate fixed points.
        for key, (weight, row) in base_delta.items():
            old = state.base_counts.get(key, 0)
            new = old + weight
            if new < 0:
                raise IVMError("negative recursive base multiplicity")
            if old == 0 and new > 0:
                base_insert.append((key, row, new))
            elif old > 0 and new == 0:
                base_delete.append(key)
            elif new > 0:
                state.base_counts[key] = new
                state.base_rows[key] = row
        for key, (weight, row) in step_delta.items():
            old = state.step_counts.get(key, 0)
            new = old + weight
            if new < 0:
                raise IVMError("negative recursive step multiplicity")
            if old == 0 and new > 0:
                step_insert.append((key, row, new))
            elif old > 0 and new == 0:
                step_delete.append((key, row))
            elif new > 0:
                state.step_counts[key] = new
                state.step_rows[key] = row
        for key in base_delete:
            self._delete_recursive_base(state, key)
        for key, row in step_delete:
            self._delete_recursive_step_with_row(state, key, row)
        for key, row, count in base_insert:
            self._insert_recursive_base(state, key, row, count)
        for key, row, count in step_insert:
            self._insert_recursive_step(state, key, row, count)
        delta: dict[tuple, list] = {}
        for key, old_row in state.old_r.items():
            new_row = state.r_rows.get(key)
            if old_row is None and new_row is not None:
                _delta_add(delta, key, 1, new_row)
            elif old_row is not None and new_row is None:
                _delta_add(delta, key, -1, old_row)
        _bag_apply(view.bag, delta)
        state.old_r = {}
        return delta

    # ----- queries and subscriptions -----------------------------------------

    def query_view(self, name: str,
                   order_by: list[tuple[str, str]] | None = None,
                   limit: int | None = None) -> list[dict[str, Any]]:
        if not isinstance(name, str) or name not in self.views:
            raise SchemaError("unknown view")
        view = self.views[name]
        if order_by is None:
            ordering: list[tuple[str, str]] = []
        else:
            ordering = self._check_order_by(order_by, view.columns, allow_empty=True)
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise SchemaError("invalid limit")
            if limit == 0:
                return []
        items = list(view.bag.rows.values())
        items.sort(key=cmp_to_key(
            lambda a, b: _compare_rows(a.row, b.row, view.columns, ordering)
        ))
        result: list[dict[str, Any]] = []
        for entry in items:
            for _ in range(entry.weight):
                result.append(_copy_row(entry.row))
                if limit is not None and len(result) >= limit:
                    return result
        return result

    def subscribe(self, view_name: str,
                  callback: Callable[[str, list[tuple[int, dict[str, Any]]]], None]) -> int:
        if not isinstance(view_name, str) or view_name not in self.views:
            raise SchemaError("unknown view")
        if not callable(callback):
            raise SchemaError("callback must be callable")
        sub_id = self._next_sub_id
        self._next_sub_id += 1
        self._subscribers.setdefault(view_name, {})[sub_id] = callback
        self._sub_to_view[sub_id] = view_name
        return sub_id

    def unsubscribe(self, sub_id: int) -> None:
        if isinstance(sub_id, bool) or not isinstance(sub_id, int):
            raise KeyError(sub_id)
        try:
            view_name = self._sub_to_view.get(sub_id)
        except Exception:
            raise KeyError(sub_id)
        if view_name is None:
            raise KeyError(sub_id)
        del self._subscribers[view_name][sub_id]
        if not self._subscribers[view_name]:
            del self._subscribers[view_name]
        del self._sub_to_view[sub_id]
