"""A small, standard-library incremental view maintenance engine.

The implementation uses signed, coalesced row deltas.  A batch is first staged in
an overlay of the base tables; view deltas are then calculated against the old
view state and committed only after every view has been processed.  This is what
makes batches atomic and prevents double counting in diamond DAGs.
"""

from __future__ import annotations

import bisect
import copy
import heapq
import itertools
from collections import defaultdict
from typing import Any

__all__ = ["IVMEngine", "IVMError", "SchemaError", "ConstraintError", "DependencyError"]


class IVMError(Exception):
    """Base class for engine errors."""


class SchemaError(IVMError):
    """An invalid schema, operator, expression, or query."""


class ConstraintError(IVMError):
    """A primary-key constraint violation."""


class DependencyError(IVMError):
    """A view cannot be dropped while another view depends on it."""


# ---------------------------------------------------------------------------
# Values, rows, and deltas


def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _value_key(value):
    """A hashable key with the equality rules required by the specification.

    In particular, Python's True == 1 and 1 == 1.0 are deliberately not
    conflated.  Numeric ints and floats do share a key.
    """
    if value is None:
        return (0,)
    if isinstance(value, bool):
        return (1, value)
    if _is_number(value):
        return (2, value)
    if isinstance(value, str):
        return (3, value)
    try:
        hash(value)
    except Exception:
        # Relational values are normally scalar.  This fallback keeps the engine
        # from leaking a TypeError for less common, unhashable Python values.
        return (5, type(value).__name__, repr(value))
    return (4, type(value).__name__, value)


def _values_equal(left, right):
    if left is None or right is None:
        return left is None and right is None
    return _value_key(left) == _value_key(right)


def _compare_nonnull(left, right):
    """A deterministic total order, with numeric int/float comparison."""
    if _values_equal(left, right):
        return 0
    lk = _value_key(left)
    rk = _value_key(right)
    if lk[0] != rk[0]:
        return -1 if lk[0] < rk[0] else 1
    # The first three key kinds have directly comparable payloads.  For other
    # objects use their type name/repr as a deterministic fallback.
    if lk[0] in (1, 2, 3):
        try:
            return -1 if left < right else 1
        except Exception:
            pass
    try:
        return -1 if left < right else 1
    except Exception:
        ls, rs = repr(left), repr(right)
        return -1 if ls < rs else (1 if ls > rs else 0)


def _order_key(value):
    """Key used by heaps (None is never put in one)."""
    k = _value_key(value)
    if k[0] == 2:
        return (2, value)
    if k[0] == 1:
        return (1, value)
    if k[0] == 3:
        return (3, value)
    return (4, repr(value))


class _ReverseKey:
    __slots__ = ("key",)

    def __init__(self, key):
        self.key = key

    def __lt__(self, other):
        return self.key > other.key

    def __eq__(self, other):
        return isinstance(other, _ReverseKey) and self.key == other.key


class _RowOrderKey:
    """Comparable key implementing the common window/top-k/query ordering."""

    __slots__ = ("values", "ties", "signature")

    def __init__(self, row, columns, order_by):
        self.values = [(row.get(col), direction) for col, direction in order_by]
        ordered = {col for col, _ in order_by}
        self.ties = [row.get(col) for col in columns if col not in ordered]
        self.signature = tuple(_value_key(row.get(col)) for col in columns)

    @staticmethod
    def _compare_value(left, right, direction):
        lnone, rnone = left is None, right is None
        if lnone or rnone:
            if lnone and rnone:
                return 0
            # ASC: None last; DESC: None first.
            if direction == "ASC":
                return 1 if lnone else -1
            return -1 if lnone else 1
        result = _compare_nonnull(left, right)
        return -result if direction == "DESC" else result

    def compare(self, other):
        for (left, direction), (right, _) in zip(self.values, other.values):
            result = self._compare_value(left, right, direction)
            if result:
                return result
        for left, right in zip(self.ties, other.ties):
            if left is None or right is None:
                if left is None and right is None:
                    continue
                return 1 if left is None else -1
            result = _compare_nonnull(left, right)
            if result:
                return result
        # This final component is normally redundant (all source columns have
        # already been considered), but makes the ordering total for unusual
        # Python values as well.
        if self.signature == other.signature:
            return 0
        try:
            return -1 if self.signature < other.signature else 1
        except Exception:
            a, b = repr(self.signature), repr(other.signature)
            return -1 if a < b else (1 if a > b else 0)

    def __lt__(self, other):
        return self.compare(other) < 0

    def __eq__(self, other):
        return isinstance(other, _RowOrderKey) and self.compare(other) == 0


def _row_signature(row, columns):
    return tuple(_value_key(row.get(col)) for col in columns)


def _partition_key(row, columns):
    return tuple(_value_key(row.get(col)) for col in columns)


class _Delta:
    """Coalesced signed changes, keyed by type-safe row signature."""

    __slots__ = ("entries",)

    def __init__(self):
        self.entries = {}

    def add(self, signature, row, weight):
        if not weight:
            return
        entry = self.entries.get(signature)
        if entry is None:
            self.entries[signature] = [weight, row]
        else:
            entry[0] += weight
            # Prefer a newly inserted representative.  Equal numeric values are
            # interchangeable, and this also gives useful callback rows.
            if weight > 0:
                entry[1] = row
            if entry[0] == 0:
                del self.entries[signature]

    def add_row(self, row, weight, columns=None):
        if columns is None:
            columns = tuple(row.keys())
        self.add(_row_signature(row, columns), row, weight)

    def merge(self, other, scale=1):
        if scale == 0:
            return
        for signature, (weight, row) in other.entries.items():
            self.add(signature, row, weight * scale)

    def __bool__(self):
        return bool(self.entries)

    def items(self):
        return self.entries.items()


class _Bag:
    """A bag of rows: counts plus a representative dictionary per signature."""

    __slots__ = ("columns", "counts", "rows")

    def __init__(self, columns):
        self.columns = tuple(columns)
        self.counts = {}
        self.rows = {}

    def add(self, signature, row, weight):
        if not weight:
            return
        new_count = self.counts.get(signature, 0) + weight
        if new_count < 0:
            raise IVMError("internal bag multiplicity became negative")
        if new_count == 0:
            self.counts.pop(signature, None)
            self.rows.pop(signature, None)
            return
        self.counts[signature] = new_count
        if weight > 0 or signature not in self.rows:
            self.rows[signature] = dict(row)

    def add_row(self, row, weight):
        self.add(_row_signature(row, self.columns), row, weight)

    def apply(self, delta):
        for signature, (weight, row) in delta.items():
            self.add(signature, row, weight)

    def copy(self):
        result = _Bag(self.columns)
        result.counts = dict(self.counts)
        result.rows = {key: dict(row) for key, row in self.rows.items()}
        return result


class _JoinIndex:
    """Join-key index with O(1) total matching multiplicity."""

    __slots__ = ("entries", "totals")

    def __init__(self):
        self.entries = {}
        self.totals = {}

    def get(self, key, default=None):
        return self.entries.get(key, default)

    def total(self, key):
        return self.totals.get(key, 0)

    def __contains__(self, key):
        return key in self.entries

    def __getitem__(self, key):
        return self.entries[key]

    def __setitem__(self, key, value):
        self.entries[key] = value
        self.totals[key] = sum(entry[1] for entry in value.values())

    def pop(self, key, default=None):
        self.totals.pop(key, None)
        return self.entries.pop(key, default)

    def setdefault(self, key, default=None):
        if key not in self.entries:
            self.entries[key] = default
            self.totals[key] = 0
        return self.entries[key]

    def add_entry(self, key, signature, row, weight):
        entries = self.entries.get(key)
        if weight > 0:
            if entries is None:
                entries = self.entries[key] = {}
                self.totals[key] = 0
            entry = entries.get(signature)
            if entry is None:
                entries[signature] = [dict(row), weight]
            else:
                entry[0] = dict(row)
                entry[1] += weight
            self.totals[key] += weight
        else:
            if entries is None or signature not in entries:
                raise IVMError("join index delete without row")
            entry = entries[signature]
            entry[1] += weight
            self.totals[key] += weight
            if entry[1] == 0:
                del entries[signature]
        if not entries:
            self.entries.pop(key, None)
            self.totals.pop(key, None)


class _Table:
    __slots__ = ("name", "columns", "primary_key", "rows_by_pk", "bag")

    def __init__(self, name, columns, primary_key):
        self.name = name
        self.columns = tuple(columns)
        self.primary_key = primary_key
        self.rows_by_pk = {}
        self.bag = _Bag(columns)


# ---------------------------------------------------------------------------
# Expression and predicate handling


def _validate_expression(expr, columns):
    if isinstance(expr, str):
        if expr not in columns:
            raise SchemaError("unknown expression column: %r" % expr)
        return
    if not isinstance(expr, (tuple, list)) or not expr:
        raise SchemaError("invalid expression")
    tag = expr[0]
    if tag == "col":
        if len(expr) != 2 or expr[1] not in columns:
            raise SchemaError("invalid column expression")
        return
    if tag == "lit":
        if len(expr) != 2:
            raise SchemaError("invalid literal expression")
        return
    if tag in ("add", "sub", "mul", "div"):
        if len(expr) != 3:
            raise SchemaError("invalid arithmetic expression")
        _validate_expression(expr[1], columns)
        _validate_expression(expr[2], columns)
        return
    if tag == "coalesce":
        if len(expr) < 2:
            raise SchemaError("coalesce needs at least one argument")
        for child in expr[1:]:
            _validate_expression(child, columns)
        return
    raise SchemaError("unknown expression operator: %r" % (tag,))


def _eval_expression(expr, row):
    if isinstance(expr, str):
        return row.get(expr)
    tag = expr[0]
    if tag == "col":
        return row.get(expr[1])
    if tag == "lit":
        return copy.deepcopy(expr[1])
    if tag == "coalesce":
        for child in expr[1:]:
            value = _eval_expression(child, row)
            if value is not None:
                return value
        return None
    left = _eval_expression(expr[1], row)
    right = _eval_expression(expr[2], row)
    if left is None or right is None:
        return None
    try:
        if tag == "add":
            return left + right
        if tag == "sub":
            return left - right
        if tag == "mul":
            return left * right
        if tag == "div":
            if _is_number(right) and right == 0:
                return None
            return float(left / right)
    except (TypeError, ValueError, ZeroDivisionError, OverflowError):
        return None
    return None


_PREDICATES = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}


def _validate_predicates(where, columns):
    if not isinstance(where, (list, tuple)):
        raise SchemaError("predicates must be a list")
    result = []
    for predicate in where:
        if not isinstance(predicate, (list, tuple)) or len(predicate) != 3:
            raise SchemaError("invalid predicate")
        col, op, value = predicate
        if col not in columns:
            raise SchemaError("unknown predicate column")
        if not isinstance(op, str):
            raise SchemaError("invalid predicate operator")
        if op not in _PREDICATES:
            raise SchemaError("invalid predicate operator")
        if op == "IN":
            try:
                value = tuple(value)
            except TypeError:
                raise SchemaError("IN requires an iterable")
        elif op in ("IS NULL", "IS NOT NULL"):
            value = None
        result.append((col, op, value))
    return result


def _eval_predicate(row, predicate):
    col, op, expected = predicate
    actual = row.get(col)
    if op == "IS NULL":
        return actual is None
    if op == "IS NOT NULL":
        return actual is not None
    if actual is None:
        return False
    if op == "IN":
        return any(expected_value is not None and _values_equal(actual, expected_value)
                   for expected_value in expected)
    if expected is None:
        return False
    if op == "=":
        return _values_equal(actual, expected)
    if op == "!=":
        return not _values_equal(actual, expected)
    comparison = _compare_nonnull(actual, expected)
    if op == "<":
        return comparison < 0
    if op == "<=":
        return comparison <= 0
    if op == ">":
        return comparison > 0
    if op == ">=":
        return comparison >= 0
    return False


def _row_passes(row, predicates):
    return all(_eval_predicate(row, predicate) for predicate in predicates)


def _normalize_order_by(order_by, columns, nonempty=False):
    if not isinstance(order_by, (list, tuple)) or (nonempty and not order_by):
        raise SchemaError("order_by must be a non-empty list")
    result = []
    for item in order_by:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            raise SchemaError("invalid order_by item")
        col, direction = item
        if col not in columns or not isinstance(direction, str):
            raise SchemaError("invalid order_by column or direction")
        direction = direction.upper()
        if direction not in ("ASC", "DESC"):
            raise SchemaError("invalid order direction")
        result.append((col, direction))
    return result


def _validate_output_name(name):
    if not isinstance(name, str) or not name:
        raise SchemaError("invalid output column name")


# ---------------------------------------------------------------------------
# Aggregate state


class _ValueMultiset:
    """A lazy-heap multiset used for incremental MIN and MAX."""

    __slots__ = ("counts", "values", "min_heap", "max_heap", "counter")

    def __init__(self):
        self.counts = {}
        self.values = {}
        self.min_heap = []
        self.max_heap = []
        self.counter = itertools.count()

    def add(self, value, weight):
        signature = _value_key(value)
        old_count = self.counts.get(signature, 0)
        new_count = old_count + weight
        if new_count < 0:
            raise IVMError("internal aggregate multiset became negative")
        if new_count == 0:
            self.counts.pop(signature, None)
            self.values.pop(signature, None)
            return
        if old_count == 0:
            self.values[signature] = value
            key = _order_key(value)
            heapq.heappush(self.min_heap, (key, next(self.counter), signature))
            heapq.heappush(self.max_heap, (_ReverseKey(key), next(self.counter), signature))
        self.counts[signature] = new_count

    def _current(self, heap, reverse=False):
        while heap:
            entry = heap[0]
            signature = entry[2]
            if self.counts.get(signature, 0) > 0:
                return self.values[signature]
            heapq.heappop(heap)
        return None

    def minimum(self):
        return self._current(self.min_heap)

    def maximum(self):
        return self._current(self.max_heap)


class _AggValueState:
    __slots__ = ("func", "col", "count", "sum", "values")

    def __init__(self, func, col):
        self.func = func
        self.col = col
        self.count = 0
        self.sum = 0
        self.values = _ValueMultiset() if func in ("MIN", "MAX") else None

    def apply(self, value, weight):
        if self.func == "COUNT" and self.col == "*":
            return
        if value is None:
            return
        self.count += weight
        if self.count < 0:
            raise IVMError("internal aggregate count became negative")
        if self.func in ("SUM", "AVG"):
            try:
                self.sum += weight * value
            except (TypeError, ValueError, OverflowError):
                # Arithmetic expressions in this engine use NULL for invalid
                # arithmetic; aggregates likewise ignore no non-NULL value, but
                # non-numeric input is outside the useful relational domain.
                self.sum = None
        elif self.func in ("MIN", "MAX"):
            self.values.add(value, weight)

    def output(self, total):
        if self.func == "COUNT" and self.col == "*":
            return total
        if self.func == "COUNT":
            return self.count
        if self.count == 0:
            return None
        if self.func == "SUM":
            return self.sum
        if self.func == "AVG":
            if self.sum is None:
                return None
            return self.sum / self.count
        if self.func == "MIN":
            return self.values.minimum()
        if self.func == "MAX":
            return self.values.maximum()
        return None


class _AggState:
    __slots__ = ("total", "group_values", "values")

    def __init__(self, group_values, aggs):
        self.total = 0
        self.group_values = tuple(group_values)
        self.values = {name: _AggValueState(func, col) for name, (func, col) in aggs.items()}

    def apply_row(self, row, weight, aggs):
        self.total += weight
        if self.total < 0:
            raise IVMError("internal aggregate group became negative")
        for name, (func, col) in aggs.items():
            value = None if col == "*" else row.get(col)
            self.values[name].apply(value, weight)

    def output_row(self, group_by, aggs):
        result = {col: value for col, value in zip(group_by, self.group_values)}
        for name in aggs:
            result[name] = self.values[name].output(self.total)
        return result


# ---------------------------------------------------------------------------
# Top-k ordered treap


class _TreapNode:
    __slots__ = ("key", "signature", "row", "count", "priority", "left", "right")

    def __init__(self, key, signature, row, count, priority):
        self.key = key
        self.signature = signature
        self.row = row
        self.count = count
        self.priority = priority
        self.left = None
        self.right = None


class _Treap:
    """Expected-O(log N) ordered multiset; nodes group identical bag rows."""

    __slots__ = ("root", "total")

    def __init__(self):
        self.root = None
        self.total = 0

    @staticmethod
    def _priority(signature):
        x = hash(signature) & 0xFFFFFFFFFFFFFFFF
        # splitmix-style mixing avoids adversarially sorted insertion patterns.
        x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9 & 0xFFFFFFFFFFFFFFFF
        x = (x ^ (x >> 27)) * 0x94D049BB133111EB & 0xFFFFFFFFFFFFFFFF
        return x ^ (x >> 31)

    @staticmethod
    def _merge(left, right):
        if left is None:
            return right
        if right is None:
            return left
        if left.priority > right.priority:
            left.right = _Treap._merge(left.right, right)
            return left
        right.left = _Treap._merge(left, right.left)
        return right

    @classmethod
    def _insert_node(cls, root, node):
        if root is None:
            return node
        if node.priority > root.priority:
            # Split by the node's key.  Equal keys are handled by _add before
            # reaching this routine.
            left, right = cls._split(root, node.key)
            node.left, node.right = left, right
            return node
        if node.key < root.key:
            root.left = cls._insert_node(root.left, node)
        else:
            root.right = cls._insert_node(root.right, node)
        return root

    @classmethod
    def _split(cls, root, key):
        if root is None:
            return None, None
        if key < root.key:
            left, right = cls._split(root.left, key)
            root.left = right
            return left, root
        left, right = cls._split(root.right, key)
        root.right = left
        return root, right

    @classmethod
    def _erase(cls, root, key):
        if root is None:
            return None
        if key < root.key:
            root.left = cls._erase(root.left, key)
            return root
        if root.key < key:
            root.right = cls._erase(root.right, key)
            return root
        return cls._merge(root.left, root.right)

    def _find(self, key):
        node = self.root
        while node is not None:
            comparison = key.compare(node.key)
            if comparison == 0:
                return node
            node = node.left if comparison < 0 else node.right
        return None

    def add(self, key, signature, row, weight):
        if not weight:
            return
        if weight > 0:
            node = self._find(key)
            if node is not None:
                node.count += weight
                node.row = dict(row)
            else:
                node = _TreapNode(key, signature, dict(row), weight, self._priority(signature))
                self.root = self._insert_node(self.root, node)
            self.total += weight
            return
        node = self._find(key)
        if node is None or node.count < -weight:
            raise IVMError("internal top-k multiset became negative")
        node.count += weight
        self.total += weight
        if node.count == 0:
            self.root = self._erase(self.root, key)

    def selected(self, k):
        """Return the first k individual rows, grouped by signature."""
        if k <= 0 or self.root is None:
            return {}
        result = {}
        remaining = k
        stack = []
        current = self.root
        while current is not None or stack:
            while current is not None:
                stack.append(current)
                current = current.left
            if not stack:
                break
            node = stack.pop()
            take = min(node.count, remaining)
            if take:
                result[node.signature] = [take, node.row]
                remaining -= take
            if remaining == 0:
                break
            current = node.right
        return result


# ---------------------------------------------------------------------------
# Window partition state


class _WindowPartition:
    __slots__ = ("rows", "keys", "out")

    def __init__(self, rows=None, keys=None):
        self.rows = [] if rows is None else rows
        self.keys = [] if keys is None else keys
        self.out = []


def _compare_row_counters(old_rows, new_rows, columns):
    old = {}
    new = {}
    for row in old_rows:
        signature = _row_signature(row, columns)
        entry = old.get(signature)
        if entry is None:
            old[signature] = [1, row]
        else:
            entry[0] += 1
    for row in new_rows:
        signature = _row_signature(row, columns)
        entry = new.get(signature)
        if entry is None:
            new[signature] = [1, row]
        else:
            entry[0] += 1
    delta = _Delta()
    for signature in set(old) | set(new):
        old_entry = old.get(signature)
        new_entry = new.get(signature)
        old_count = old_entry[0] if old_entry else 0
        new_count = new_entry[0] if new_entry else 0
        weight = new_count - old_count
        if weight:
            row = new_entry[1] if weight > 0 else old_entry[1]
            delta.add(signature, row, weight)
    return delta


# ---------------------------------------------------------------------------
# Views


class _View:
    __slots__ = (
        "name", "op", "spec", "columns", "deps", "output", "subscribers",
        "left_index", "right_index", "agg_states", "window_partitions",
        "top_partitions", "R", "r_index", "step_index", "derivations",
        "outgoing", "incoming", "by_step", "pending_window", "pending_recursive",
    )

    def __init__(self, name, op, spec, columns, deps):
        self.name = name
        self.op = op
        self.spec = spec
        self.columns = tuple(columns)
        self.deps = tuple(deps)
        self.output = _Bag(columns)
        self.subscribers = {}
        self.left_index = None
        self.right_index = None
        self.agg_states = None
        self.window_partitions = None
        self.top_partitions = None
        self.R = None
        self.r_index = None
        self.step_index = None
        self.derivations = None
        self.outgoing = None
        self.incoming = None
        self.by_step = None
        self.pending_window = None
        self.pending_recursive = None


# ---------------------------------------------------------------------------
# Engine


class IVMEngine:
    def __init__(self):
        self.tables = {}
        self.views = {}
        self.topo = []
        self.version = 0
        self._next_subscription = 1

    # ----- schema and basic queries -------------------------------------------------

    @staticmethod
    def _check_object_name(name):
        if not isinstance(name, str) or not name.strip():
            raise SchemaError("object name must be a non-empty string")

    def create_table(self, name: str, columns: list[str], primary_key: str) -> None:
        self._check_object_name(name)
        if name in self.tables or name in self.views:
            raise SchemaError("table/view already exists")
        if not isinstance(columns, (list, tuple)) or not columns:
            raise SchemaError("columns must be non-empty")
        if any(not isinstance(col, str) or not col for col in columns):
            raise SchemaError("invalid column name")
        if len(set(columns)) != len(columns):
            raise SchemaError("duplicate column name")
        if primary_key not in columns:
            raise SchemaError("primary key is not a column")
        self.tables[name] = _Table(name, list(columns), primary_key)

    def table_columns(self, name: str) -> list[str]:
        table = self.tables.get(name) if isinstance(name, str) else None
        if table is None:
            raise SchemaError("unknown table")
        return list(table.columns)

    def view_columns(self, name: str) -> list[str]:
        view = self.views.get(name) if isinstance(name, str) else None
        if view is None:
            raise SchemaError("unknown view")
        return list(view.columns)

    def _source_columns(self, name):
        if not isinstance(name, str):
            raise SchemaError("unknown source: %r" % (name,))
        if name in self.tables:
            return self.tables[name].columns
        if name in self.views:
            return self.views[name].columns
        raise SchemaError("unknown source: %r" % (name,))

    def _source_bag(self, name):
        if not isinstance(name, str):
            raise SchemaError("unknown source: %r" % (name,))
        if name in self.tables:
            return self.tables[name].bag
        if name in self.views:
            return self.views[name].output
        raise SchemaError("unknown source: %r" % (name,))

    def drop_view(self, name: str) -> None:
        view = self.views.get(name) if isinstance(name, str) else None
        if view is None:
            raise SchemaError("unknown view")
        for other in self.views.values():
            if other.name != name and name in other.deps:
                raise DependencyError("view %s is still depended upon" % name)
        del self.views[name]
        self.topo = [item for item in self.topo if item.name != name]

    def subscribe(self, view_name: str, callback):
        view = self.views.get(view_name) if isinstance(view_name, str) else None
        if view is None:
            raise SchemaError("unknown view")
        if not callable(callback):
            raise SchemaError("subscriber callback must be callable")
        subscription = self._next_subscription
        self._next_subscription += 1
        view.subscribers[subscription] = callback
        return subscription

    def unsubscribe(self, sub_id: int) -> None:
        if isinstance(sub_id, bool) or not isinstance(sub_id, int):
            raise KeyError(sub_id)
        for view in self.views.values():
            if sub_id in view.subscribers:
                del view.subscribers[sub_id]
                return
        raise KeyError(sub_id)

    def query_view(self, name: str, order_by=None, limit: int | None = None) -> list[dict[str, Any]]:
        view = self.views.get(name) if isinstance(name, str) else None
        if view is None:
            raise SchemaError("unknown view")
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise SchemaError("invalid limit")
        if order_by is None:
            # A bag has no intrinsic query order.  Avoid an unnecessary full
            # sort (and its scale cost) when the caller did not request one.
            ordering = None
        else:
            ordering = _normalize_order_by(order_by, view.columns)
        rows = []
        for signature, count in view.output.counts.items():
            row = view.output.rows[signature]
            for _ in range(count):
                rows.append(copy.deepcopy(row))
        if ordering is not None:
            rows.sort(key=lambda row: _RowOrderKey(row, view.columns, ordering))
        if limit is not None:
            rows = rows[:limit]
        return rows

    # ----- base-table transaction overlay ------------------------------------------

    @staticmethod
    def _missing():
        return _MISSING

    def _current_base_row(self, table, pk_key, overlay):
        changes = overlay.get(table.name)
        if changes is not None and pk_key in changes:
            return changes[pk_key][1]
        return table.rows_by_pk.get(pk_key, _MISSING)

    def _touch_base(self, table, pk_key, overlay):
        changes = overlay.setdefault(table.name, {})
        if pk_key not in changes:
            old = table.rows_by_pk.get(pk_key, _MISSING)
            changes[pk_key] = [old, old]
        return changes[pk_key]

    def _stage_batch(self, ops):
        overlay = {}
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be a list")
        for operation in ops:
            if not isinstance(operation, (list, tuple)) or not operation:
                raise SchemaError("invalid operation")
            tag = operation[0]
            if tag == "insert":
                if len(operation) != 3:
                    raise SchemaError("invalid insert operation")
                _, table_name, row = operation
                table = self.tables.get(table_name) if isinstance(table_name, str) else None
                if table is None:
                    raise SchemaError("unknown table")
                if not isinstance(row, dict):
                    raise SchemaError("insert row must be a dictionary")
                if any(col not in table.columns for col in row):
                    raise SchemaError("unknown insert column")
                pk = table.primary_key
                if pk not in row or row[pk] is None:
                    raise ConstraintError("primary key must be present and non-None")
                pk_key = _value_key(row[pk])
                current = self._current_base_row(table, pk_key, overlay)
                if current is not _MISSING:
                    raise ConstraintError("duplicate primary key")
                entry = self._touch_base(table, pk_key, overlay)
                full_row = {col: copy.deepcopy(row.get(col)) for col in table.columns}
                entry[1] = full_row
            elif tag == "update":
                if len(operation) != 4:
                    raise SchemaError("invalid update operation")
                _, table_name, pk_value, updates = operation
                table = self.tables.get(table_name) if isinstance(table_name, str) else None
                if table is None:
                    raise SchemaError("unknown table")
                if not isinstance(updates, dict):
                    raise SchemaError("updates must be a dictionary")
                if any(col not in table.columns for col in updates):
                    raise SchemaError("unknown update column")
                pk_key = _value_key(pk_value)
                current = self._current_base_row(table, pk_key, overlay)
                if current is _MISSING:
                    raise ConstraintError("primary key does not exist")
                pk = table.primary_key
                if pk in updates and not _values_equal(updates[pk], pk_value):
                    raise ConstraintError("primary key cannot be changed")
                entry = self._touch_base(table, pk_key, overlay)
                new_row = dict(current)
                new_row.update(copy.deepcopy(updates))
                # Keep all columns, including any missing values from insertion.
                new_row = {col: new_row.get(col) for col in table.columns}
                entry[1] = new_row
            elif tag == "delete":
                if len(operation) != 3:
                    raise SchemaError("invalid delete operation")
                _, table_name, pk_value = operation
                table = self.tables.get(table_name) if isinstance(table_name, str) else None
                if table is None:
                    raise SchemaError("unknown table")
                pk_key = _value_key(pk_value)
                current = self._current_base_row(table, pk_key, overlay)
                if current is _MISSING:
                    raise ConstraintError("primary key does not exist")
                entry = self._touch_base(table, pk_key, overlay)
                entry[1] = _MISSING
            else:
                raise SchemaError("unknown operation")
        deltas = {}
        for table_name, changes in overlay.items():
            table = self.tables[table_name]
            delta = _Delta()
            for pk_key, (old, new) in changes.items():
                if old is not _MISSING and new is not _MISSING:
                    if not _rows_equal(old, new, table.columns):
                        delta.add_row(old, -1, table.columns)
                        delta.add_row(new, 1, table.columns)
                elif old is not _MISSING:
                    delta.add_row(old, -1, table.columns)
                elif new is not _MISSING:
                    delta.add_row(new, 1, table.columns)
            if delta:
                deltas[table_name] = delta
        return overlay, deltas

    def _commit_base(self, overlay, deltas):
        for table_name, changes in overlay.items():
            table = self.tables[table_name]
            for pk_key, (_, new) in changes.items():
                if new is _MISSING:
                    table.rows_by_pk.pop(pk_key, None)
                else:
                    table.rows_by_pk[pk_key] = new
            if table_name in deltas:
                table.bag.apply(deltas[table_name])

    # ----- initial materialization --------------------------------------------------

    def create_view(self, name: str, spec: dict[str, Any]) -> None:
        self._check_object_name(name)
        if name in self.tables or name in self.views:
            raise SchemaError("table/view already exists")
        if not isinstance(spec, dict) or "op" not in spec:
            raise SchemaError("view spec must contain op")
        op = spec["op"]
        if not isinstance(op, str):
            raise SchemaError("invalid operator")
        if op not in {"filter", "project", "distinct", "join", "aggregate",
                      "union_all", "recursive_union", "window", "top_k"}:
            raise SchemaError("unknown operator")
        # Work on a private spec copy so caller mutations cannot alter a view.
        try:
            private_spec = copy.deepcopy(spec)
        except Exception:
            private_spec = dict(spec)
        private_spec["op"] = op
        try:
            view = self._make_view(name, op, private_spec)
            self._initialize_view(view)
        except SchemaError:
            raise
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise SchemaError("invalid view specification") from exc
        self.views[name] = view
        self.topo.append(view)

    def _make_view(self, name, op, spec):
        if op in ("filter", "project", "distinct", "aggregate", "window", "top_k"):
            source = spec.get("source")
            source_cols = self._source_columns(source)
            deps = (source,)
        elif op == "join":
            left, right = spec.get("left"), spec.get("right")
            left_cols, right_cols = self._source_columns(left), self._source_columns(right)
            deps = tuple(dict.fromkeys((left, right)))
        elif op == "union_all":
            sources = spec.get("sources")
            if not isinstance(sources, (list, tuple)) or len(sources) < 2:
                raise SchemaError("union_all needs at least two sources")
            source_cols_list = [self._source_columns(source) for source in sources]
            if any(cols != source_cols_list[0] for cols in source_cols_list[1:]):
                raise SchemaError("union_all schema mismatch")
            source_cols = source_cols_list[0]
            deps = tuple(dict.fromkeys(sources))
        elif op == "recursive_union":
            base, step = spec.get("base"), spec.get("step_right")
            base_cols, step_cols = self._source_columns(base), self._source_columns(step)
            deps = tuple(dict.fromkeys((base, step)))
            source_cols = base_cols
        else:  # pragma: no cover - guarded by create_view
            raise SchemaError("unknown operator")

        if op == "filter":
            if "where" not in spec:
                raise SchemaError("filter requires where")
            predicates = _validate_predicates(spec["where"], source_cols)
            columns = source_cols
            spec["_predicates"] = predicates
        elif op == "project":
            expressions = spec.get("columns")
            if not isinstance(expressions, dict) or not expressions:
                raise SchemaError("project columns must be a non-empty dict")
            for out_col, expr in expressions.items():
                _validate_output_name(out_col)
                _validate_expression(expr, source_cols)
            columns = tuple(expressions.keys())
            spec["_expressions"] = expressions
        elif op == "distinct":
            columns = source_cols
        elif op == "join":
            on = spec.get("on")
            if not isinstance(on, (list, tuple)) or not on:
                raise SchemaError("join requires a non-empty on list")
            normalized_on = []
            for pair in on:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise SchemaError("invalid join condition")
                lc, rc = pair
                if lc not in left_cols or rc not in right_cols:
                    raise SchemaError("unknown join column")
                normalized_on.append((lc, rc))
            how = spec.get("how", "inner")
            if how not in ("inner", "left", "semi", "anti"):
                raise SchemaError("invalid join type")
            left_prefix = spec.get("left_prefix", "")
            right_prefix = spec.get("right_prefix", "")
            if not isinstance(left_prefix, str) or not isinstance(right_prefix, str):
                raise SchemaError("invalid join prefix")
            if how in ("inner", "left"):
                columns = tuple(left_prefix + c for c in left_cols) + tuple(right_prefix + c for c in right_cols)
                if len(set(columns)) != len(columns):
                    raise SchemaError("join output column collision")
            else:
                columns = tuple(left_prefix + c for c in left_cols)
            spec["_on"] = normalized_on
            spec["_how"] = how
            spec["_left_prefix"] = left_prefix
            spec["_right_prefix"] = right_prefix
            spec["_left_cols"] = left_cols
            spec["_right_cols"] = right_cols
        elif op == "aggregate":
            if "group_by" not in spec:
                raise SchemaError("aggregate requires group_by")
            group_by = spec["group_by"]
            if not isinstance(group_by, (list, tuple)):
                raise SchemaError("group_by must be a list")
            if any(col not in source_cols for col in group_by):
                raise SchemaError("unknown group_by column")
            aggs = spec.get("aggs")
            if not isinstance(aggs, dict) or not aggs:
                raise SchemaError("aggs must be a non-empty dict")
            normalized_aggs = {}
            for out_col, agg in aggs.items():
                _validate_output_name(out_col)
                if not isinstance(agg, (list, tuple)) or len(agg) != 2:
                    raise SchemaError("invalid aggregate")
                func, col = agg
                if not isinstance(func, str) or func.upper() not in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
                    raise SchemaError("invalid aggregate function")
                func = func.upper()
                if col == "*":
                    if func != "COUNT":
                        raise SchemaError("only COUNT supports *")
                elif col not in source_cols:
                    raise SchemaError("unknown aggregate column")
                normalized_aggs[out_col] = (func, col)
            columns = tuple(list(group_by) + list(normalized_aggs.keys()))
            if len(set(columns)) != len(columns):
                raise SchemaError("aggregate output column collision")
            having = spec.get("having")
            if having is not None:
                having = _validate_predicates(having, columns)
            spec["_group_by"] = tuple(group_by)
            spec["_aggs"] = normalized_aggs
            spec["_having"] = having
        elif op == "union_all":
            columns = source_cols
        elif op == "recursive_union":
            on = spec.get("on")
            if not isinstance(on, (list, tuple)) or not on:
                raise SchemaError("recursive_union requires on")
            normalized_on = []
            for pair in on:
                if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    raise SchemaError("invalid recursive join condition")
                rec_col, step_col = pair
                if rec_col not in base_cols or step_col not in step_cols:
                    raise SchemaError("unknown recursive join column")
                normalized_on.append((rec_col, step_col))
            project = spec.get("project")
            if not isinstance(project, dict) or list(project.keys()) != list(base_cols):
                raise SchemaError("recursive project columns must exactly match base")
            rec_prefix = spec.get("rec_prefix", "rec_")
            step_prefix = spec.get("step_prefix", "step_")
            if not isinstance(rec_prefix, str) or not isinstance(step_prefix, str):
                raise SchemaError("invalid recursive prefix")
            combined_cols = tuple(rec_prefix + c for c in base_cols) + tuple(step_prefix + c for c in step_cols)
            if len(set(combined_cols)) != len(combined_cols):
                raise SchemaError("recursive combined column collision")
            for out_col, expr in project.items():
                _validate_expression(expr, combined_cols)
            max_iterations = spec.get("max_iterations", 1000)
            if isinstance(max_iterations, bool) or not isinstance(max_iterations, int) or max_iterations < 1:
                raise SchemaError("invalid max_iterations")
            columns = base_cols
            spec["_on"] = normalized_on
            spec["_project"] = project
            spec["_rec_prefix"] = rec_prefix
            spec["_step_prefix"] = step_prefix
            spec["_combined_cols"] = combined_cols
            spec["_max_iterations"] = max_iterations
            spec["_base_cols"] = base_cols
            spec["_step_cols"] = step_cols
        elif op == "window":
            if "partition_by" not in spec:
                raise SchemaError("window requires partition_by")
            partition_by = spec["partition_by"]
            if not isinstance(partition_by, (list, tuple)) or any(col not in source_cols for col in partition_by):
                raise SchemaError("invalid partition_by")
            order_by = _normalize_order_by(spec.get("order_by"), source_cols, nonempty=True)
            windows = spec.get("windows")
            if not isinstance(windows, dict) or not windows:
                raise SchemaError("windows must be a non-empty dict")
            normalized_windows = {}
            for out_col, window in windows.items():
                _validate_output_name(out_col)
                if not isinstance(window, (list, tuple)) or len(window) != 2:
                    raise SchemaError("invalid window function")
                func, col = window
                if not isinstance(func, str) or func.upper() not in ("ROW_NUMBER", "RANK", "DENSE_RANK", "RUNNING_SUM", "LAG", "LEAD"):
                    raise SchemaError("invalid window function")
                func = func.upper()
                if func in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                    if col is not None:
                        raise SchemaError("ranking functions take no column")
                elif col not in source_cols:
                    raise SchemaError("window function requires a source column")
                normalized_windows[out_col] = (func, col)
            columns = tuple(source_cols) + tuple(normalized_windows.keys())
            if len(set(columns)) != len(columns):
                raise SchemaError("window output column collision")
            spec["_partition_by"] = tuple(partition_by)
            spec["_order_by"] = tuple(order_by)
            spec["_windows"] = normalized_windows
        elif op == "top_k":
            if "partition_by" not in spec:
                raise SchemaError("top_k requires partition_by")
            partition_by = spec["partition_by"]
            if not isinstance(partition_by, (list, tuple)) or any(col not in source_cols for col in partition_by):
                raise SchemaError("invalid partition_by")
            order_by = _normalize_order_by(spec.get("order_by"), source_cols, nonempty=True)
            k = spec.get("k")
            if isinstance(k, bool) or not isinstance(k, int) or k < 0:
                raise SchemaError("invalid k")
            columns = source_cols
            spec["_partition_by"] = tuple(partition_by)
            spec["_order_by"] = tuple(order_by)
            spec["_k"] = k
        return _View(name, op, spec, columns, deps)

    # ----- full materialization helpers --------------------------------------------

    @staticmethod
    def _index(bag, columns, key_columns, set_mode=False):
        result = _JoinIndex()
        for signature, count in bag.counts.items():
            row = bag.rows[signature]
            key_values = [row.get(col) for col in key_columns]
            if any(value is None for value in key_values):
                continue
            key = tuple(_value_key(value) for value in key_values)
            entries = result.entries.setdefault(key, {})
            if signature not in entries:
                entries[signature] = [row, 1 if set_mode else count]
                result.totals[key] = result.totals.get(key, 0) + (1 if set_mode else count)
        return result

    @staticmethod
    def _join_key(row, pairs, left=True):
        values = [row.get(pair[0] if left else pair[1]) for pair in pairs]
        if any(value is None for value in values):
            return None
        return tuple(_value_key(value) for value in values)

    @staticmethod
    def _join_row(left_row, right_row, spec, how):
        left_cols = spec["_left_cols"]
        right_cols = spec["_right_cols"]
        lp, rp = spec["_left_prefix"], spec["_right_prefix"]
        if how in ("semi", "anti"):
            return {lp + col: left_row.get(col) for col in left_cols}
        result = {lp + col: left_row.get(col) for col in left_cols}
        if right_row is not None:
            result.update({rp + col: right_row.get(col) for col in right_cols})
        else:
            result.update({rp + col: None for col in right_cols})
        return result

    def _full_join(self, view, left_bag, right_bag):
        spec = view.spec
        how = spec["_how"]
        left_cols = spec["_left_cols"]
        right_cols = spec["_right_cols"]
        right_index = self._index(right_bag, right_cols, [pair[1] for pair in spec["_on"]])
        for left_sig, left_count in left_bag.counts.items():
            left_row = left_bag.rows[left_sig]
            key = self._join_key(left_row, spec["_on"], left=True)
            matches = {} if key is None else right_index.get(key, {})
            if how in ("inner", "left"):
                if matches:
                    for right_sig, (right_row, right_count) in matches.items():
                        row = self._join_row(left_row, right_row, spec, how)
                        view.output.add_row(row, left_count * right_count)
                elif how == "left":
                    view.output.add_row(self._join_row(left_row, None, spec, how), left_count)
            elif how == "semi":
                if matches:
                    view.output.add_row(self._join_row(left_row, None, spec, how), left_count)
            elif how == "anti":
                if not matches:
                    view.output.add_row(self._join_row(left_row, None, spec, how), left_count)

    def _full_aggregate(self, view, source_bag):
        spec = view.spec
        group_by, aggs, having = spec["_group_by"], spec["_aggs"], spec["_having"]
        states = {}
        if not group_by:
            states[()] = _AggState((), aggs)
        for signature, count in source_bag.counts.items():
            row = source_bag.rows[signature]
            key = _partition_key(row, group_by)
            state = states.get(key)
            if state is None:
                state = _AggState([row.get(col) for col in group_by], aggs)
                states[key] = state
            state.apply_row(row, count, aggs)
        view.agg_states = states
        for state in states.values():
            if group_by and state.total == 0:
                continue
            row = state.output_row(group_by, aggs)
            if having is None or _row_passes(row, having):
                view.output.add_row(row, 1)

    def _full_window(self, view, source_bag):
        spec = view.spec
        source_cols = self._source_columns(spec["source"])
        partition_by = spec["_partition_by"]
        order_by = spec["_order_by"]
        grouped = {}
        for signature, count in source_bag.counts.items():
            row = source_bag.rows[signature]
            key = _partition_key(row, partition_by)
            grouped.setdefault(key, []).append((signature, row, count))
        partitions = {}
        for key, entries in grouped.items():
            part = _WindowPartition()
            all_entries = []
            for signature, row, count in entries:
                all_entries.extend([(signature, row)] * count)
            all_entries.sort(key=lambda item: _RowOrderKey(item[1], source_cols, order_by))
            part.rows = all_entries
            part.keys = [_RowOrderKey(row, source_cols, order_by) for _, row in all_entries]
            part.out = self._window_output(part, view)
            partitions[key] = part
            for row in part.out:
                view.output.add_row(row, 1)
        view.window_partitions = partitions

    def _window_output(self, part, view):
        spec = view.spec
        source_cols = self._source_columns(spec["source"])
        order_cols = [col for col, _ in spec["_order_by"]]
        windows = spec["_windows"]
        result = []
        previous_peer = None
        rank = 0
        dense_rank = 0
        running = {name: None for name in windows}
        running_seen = {name: False for name in windows}
        for index, (_, source_row) in enumerate(part.rows):
            peer = tuple(_value_key(source_row.get(col)) for col in order_cols)
            new_peer = index == 0 or peer != previous_peer
            if new_peer:
                rank = index + 1
                dense_rank += 1
            previous_peer = peer
            output = {col: source_row.get(col) for col in source_cols}
            for name, (func, col) in windows.items():
                if func == "ROW_NUMBER":
                    value = index + 1
                elif func == "RANK":
                    value = rank
                elif func == "DENSE_RANK":
                    value = dense_rank
                elif func == "RUNNING_SUM":
                    value = source_row.get(col)
                    if value is not None:
                        if not running_seen[name]:
                            running[name] = value
                            running_seen[name] = True
                        else:
                            try:
                                running[name] += value
                            except (TypeError, ValueError, OverflowError):
                                running[name] = None
                                running_seen[name] = False
                    value = running[name] if running_seen[name] else None
                elif func == "LAG":
                    value = part.rows[index - 1][1].get(col) if index > 0 else None
                else:  # LEAD
                    value = part.rows[index + 1][1].get(col) if index + 1 < len(part.rows) else None
                output[name] = value
            result.append(output)
        return result

    def _full_top_k(self, view, source_bag):
        spec = view.spec
        source_cols = self._source_columns(spec["source"])
        partition_by = spec["_partition_by"]
        order_by = spec["_order_by"]
        k = spec["_k"]
        grouped = {}
        for signature, count in source_bag.counts.items():
            row = source_bag.rows[signature]
            key = _partition_key(row, partition_by)
            grouped.setdefault(key, []).append((signature, row, count))
        partitions = {}
        for key, entries in grouped.items():
            tree = _Treap()
            for signature, row, count in entries:
                order_key = _RowOrderKey(row, source_cols, order_by)
                tree.add(order_key, signature, row, count)
            partitions[key] = tree
            if k:
                for signature, (count, row) in tree.selected(k).items():
                    view.output.add(signature, row, count)
        view.top_partitions = partitions

    # ----- recursive union ----------------------------------------------------------

    @staticmethod
    def _recursive_key(row, pairs, left=True):
        return IVMEngine._join_key(row, pairs, left=left)

    def _recursive_derive(self, view, rec_row, step_row):
        spec = view.spec
        combined = {}
        for col in spec["_base_cols"]:
            combined[spec["_rec_prefix"] + col] = rec_row.get(col)
        for col in spec["_step_cols"]:
            combined[spec["_step_prefix"] + col] = step_row.get(col)
        return {out_col: _eval_expression(expr, combined)
                for out_col, expr in spec["_project"].items()}

    def _recursive_record_derivation(self, view, r_sig, s_sig, p_sig):
        key = (r_sig, s_sig)
        if key in view.derivations:
            return
        view.derivations[key] = p_sig
        view.outgoing.setdefault(r_sig, set()).add((s_sig, p_sig))
        view.incoming.setdefault(p_sig, set()).add((r_sig, s_sig))
        view.by_step.setdefault(s_sig, set()).add((r_sig, p_sig))

    def _recursive_remove_derivation(self, view, r_sig, s_sig):
        key = (r_sig, s_sig)
        p_sig = view.derivations.pop(key, None)
        if p_sig is None:
            return
        view.outgoing.get(r_sig, set()).discard((s_sig, p_sig))
        view.incoming.get(p_sig, set()).discard((r_sig, s_sig))
        view.by_step.get(s_sig, set()).discard((r_sig, p_sig))

    def _recursive_put_fact(self, view, signature, row):
        if signature in view.R:
            return False
        view.R[signature] = dict(row)
        view.output.add(signature, row, 1)
        key = self._recursive_key(row, view.spec["_on"], left=True)
        if key is not None:
            view.r_index.setdefault(key, {})[signature] = row
        return True

    def _recursive_remove_fact(self, view, signature):
        row = view.R.pop(signature, None)
        if row is None:
            return
        view.output.add(signature, row, -1)
        key = self._recursive_key(row, view.spec["_on"], left=True)
        if key is not None:
            entries = view.r_index.get(key)
            if entries is not None:
                entries.pop(signature, None)
                if not entries:
                    view.r_index.pop(key, None)

    def _initialize_recursive(self, view):
        spec = view.spec
        base_bag = self._source_bag(spec["base"])
        step_bag = self._source_bag(spec["step_right"])
        base_cols, step_cols = spec["_base_cols"], spec["_step_cols"]
        view.R = {}
        view.r_index = {}
        view.step_index = self._index(step_bag, step_cols, [pair[1] for pair in spec["_on"]], set_mode=True)
        view.derivations = {}
        view.outgoing = {}
        view.incoming = {}
        view.by_step = {}
        queue = []
        for signature, count in base_bag.counts.items():
            if count > 0:
                row = base_bag.rows[signature]
                if self._recursive_put_fact(view, signature, row):
                    queue.append(signature)
        rounds = 0
        while queue:
            rounds += 1
            if rounds > spec["_max_iterations"]:
                raise IVMError("recursive_union iteration limit exceeded")
            current, queue = queue, []
            for r_sig in current:
                rec_row = view.R[r_sig]
                key = self._recursive_key(rec_row, spec["_on"], left=True)
                if key is None:
                    continue
                for s_sig, (step_row, _) in view.step_index.get(key, {}).items():
                    derived = self._recursive_derive(view, rec_row, step_row)
                    p_sig = _row_signature(derived, view.columns)
                    self._recursive_record_derivation(view, r_sig, s_sig, p_sig)
                    if self._recursive_put_fact(view, p_sig, derived):
                        queue.append(p_sig)
        view.R = view.R
        # r_index and output were maintained by _recursive_put_fact.

    # ----- delta propagation --------------------------------------------------------

    def apply_batch(self, ops: list[tuple]) -> int:
        # Staging alone has no observable effects.  All potentially mutable
        # operator state is rolled back if a later view computation fails.
        try:
            overlay, base_deltas = self._stage_batch(ops)
        except (SchemaError, ConstraintError):
            raise
        except (TypeError, ValueError, KeyError, AttributeError) as exc:
            raise SchemaError("invalid batch operation") from exc
        pending = {}
        input_deltas = {}
        rollback = []
        try:
            for view in self.topo:
                deltas = {}
                for source in view.deps:
                    if source in self.tables:
                        delta = base_deltas.get(source, _Delta())
                    else:
                        delta = pending.get(source, _Delta())
                    if delta:
                        deltas[source] = delta
                input_deltas[view.name] = deltas
                if not deltas:
                    pending[view.name] = _Delta()
                    continue
                pending[view.name] = self._compute_view_delta(view, deltas, rollback)
        except Exception:
            self._rollback_internal(rollback)
            for view in self.topo:
                view.pending_window = None
                view.pending_recursive = None
            raise

        # No operation or view error can now be expected for a valid staged
        # batch.  Commit base state, then operator state and materialized bags.
        self._commit_base(overlay, base_deltas)
        for view in self.topo:
            deltas = input_deltas[view.name]
            if view.op == "join" and deltas:
                self._commit_join_indexes(view, deltas)
            if view.op == "window" and view.pending_window is not None:
                for key, part in view.pending_window:
                    if part is None:
                        view.window_partitions.pop(key, None)
                    else:
                        view.window_partitions[key] = part
                view.pending_window = None
            if view.op == "recursive_union" and view.pending_recursive is not None:
                self._commit_recursive(view, view.pending_recursive, deltas)
                view.pending_recursive = None
                # Recursive fact maintenance updates its set bag directly.
            else:
                view.output.apply(pending[view.name])
        self.version += 1

        # Notifications are deliberately after every commit.  Each callback gets
        # fresh dictionaries, so callback-side mutation cannot corrupt a view.
        for view in self.topo:
            delta = pending[view.name]
            if not delta or not view.subscribers:
                continue
            # Delta dictionary order is stable; row-level sorting is unnecessary
            # for the linear-time notification path.
            entries = list(delta.items())
            payload = [(weight, copy.deepcopy(row)) for _, (weight, row) in entries]
            for callback in list(view.subscribers.values()):
                callback(view.name, [(weight, copy.deepcopy(row)) for weight, row in payload])
        return self.version

    def _rollback_internal(self, rollback):
        for entry in reversed(rollback):
            kind = entry[0]
            try:
                if kind == "aggregate":
                    _, view, key, state, existed, old_group_values, items = entry
                    if existed:
                        for row, weight in reversed(items):
                            state.apply_row(row, -weight, view.spec["_aggs"])
                        state.group_values = old_group_values
                        view.agg_states[key] = state
                    else:
                        view.agg_states.pop(key, None)
                elif kind == "top_k":
                    _, view, key, tree, existed, items = entry
                    if existed:
                        spec = view.spec
                        source_cols = self._source_columns(spec["source"])
                        for signature, row, weight in reversed(items):
                            tree.add(_RowOrderKey(row, source_cols, spec["_order_by"]),
                                     signature, row, -weight)
                        view.top_partitions[key] = tree
                    else:
                        view.top_partitions.pop(key, None)
            except Exception:
                # Preserve the original exception.  Valid batches never take
                # this path; it is a last-resort safeguard for malformed data.
                pass

    def _compute_view_delta(self, view, deltas, rollback):
        op = view.op
        if op == "filter":
            source = view.spec["source"]
            delta = _Delta()
            for signature, (weight, row) in deltas[source].items():
                if _row_passes(row, view.spec["_predicates"]):
                    delta.add(signature, row, weight)
            return delta
        if op == "project":
            source = view.spec["source"]
            source_cols = self._source_columns(source)
            delta = _Delta()
            for signature, (weight, row) in deltas[source].items():
                # The signature is intentionally recomputed after projection.
                projected = {out_col: _eval_expression(expr, row)
                             for out_col, expr in view.spec["_expressions"].items()}
                delta.add_row(projected, weight, view.columns)
            return delta
        if op == "distinct":
            source = view.spec["source"]
            source_bag = self._source_bag(source)
            delta = _Delta()
            for signature, (weight, row) in deltas[source].items():
                old_count = source_bag.counts.get(signature, 0)
                old_present = old_count > 0
                new_present = old_count + weight > 0
                change = int(new_present) - int(old_present)
                if change:
                    delta.add(signature, row, change)
            return delta
        if op == "union_all":
            delta = _Delta()
            for source in view.spec["sources"]:
                delta.merge(deltas.get(source, _Delta()))
            return delta
        if op == "join":
            return self._delta_join(view, deltas)
        if op == "aggregate":
            return self._delta_aggregate(view, deltas, rollback)
        if op == "window":
            return self._delta_window(view, deltas)
        if op == "top_k":
            return self._delta_top_k(view, deltas, rollback)
        if op == "recursive_union":
            return self._delta_recursive(view, deltas)
        raise SchemaError("unknown operator")

    # ----- join deltas --------------------------------------------------------------

    def _delta_join(self, view, deltas):
        spec = view.spec
        left_name, right_name = spec["left"], spec["right"]
        left_delta = deltas.get(left_name, _Delta())
        right_delta = deltas.get(right_name, _Delta()) if right_name != left_name else left_delta
        left_bag = self._source_bag(left_name)
        right_bag = self._source_bag(right_name)
        how = spec["_how"]
        on = spec["_on"]
        left_index = view.left_index
        right_index = view.right_index
        output = _Delta()

        if how in ("inner", "left"):
            # J(dL, R_old): the first term of the bilinear inner-join delta.
            for left_sig, (left_weight, left_row) in left_delta.items():
                key = self._join_key(left_row, on, left=True)
                if key is None:
                    if how == "left":
                        output.add_row(self._join_row(left_row, None, spec, how), left_weight)
                    continue
                matches = right_index.get(key, {}) if right_index is not None else {}
                if matches:
                    for right_sig, (right_row, right_count) in matches.items():
                        row = self._join_row(left_row, right_row, spec, how)
                        output.add_row(row, left_weight * right_count)
                elif how == "left":
                    output.add_row(self._join_row(left_row, None, spec, how), left_weight)

            # Group right changes by join key.  The second term uses new left
            # multiplicities, thereby including J(dL,dR) exactly once.
            right_by_key = {}
            for right_sig, (right_weight, right_row) in right_delta.items():
                key = self._join_key(right_row, on, left=False)
                if key is not None:
                    right_by_key.setdefault(key, []).append((right_sig, right_weight, right_row))
            left_changes_by_key = defaultdict(list)
            for left_sig, (left_weight, left_row) in left_delta.items():
                key = self._join_key(left_row, on, left=True)
                if key is not None:
                    left_changes_by_key[key].append((left_sig, left_weight, left_row))
            for key, right_changes in right_by_key.items():
                old_left = left_index.get(key, {}) if left_index is not None else {}
                changed_left = left_changes_by_key.get(key, [])
                # Merge old and changed left rows without counting a signature
                # twice.  nL is the multiplicity after both source deltas.
                left_rows = {}
                for left_sig, (left_row, left_count) in old_left.items():
                    left_rows[left_sig] = [left_row, left_count, 0]
                for left_sig, left_weight, left_row in changed_left:
                    if left_sig in left_rows:
                        left_rows[left_sig][2] += left_weight
                    else:
                        left_rows[left_sig] = [left_row, 0, left_weight]
                old_match_count = right_index.total(key) if right_index is not None else 0
                new_match_count = old_match_count + sum(item[1] for item in right_changes)
                for left_sig, (left_row, old_count, left_change) in left_rows.items():
                    new_left_count = old_count + left_change
                    if not new_left_count:
                        continue
                    for right_sig, right_weight, right_row in right_changes:
                        row = self._join_row(left_row, right_row, spec, how)
                        output.add_row(row, new_left_count * right_weight)
                    if how == "left":
                        old_padding = old_match_count == 0
                        new_padding = new_match_count == 0
                        padding_change = int(new_padding) - int(old_padding)
                        if padding_change:
                            output.add_row(self._join_row(left_row, None, spec, how),
                                           new_left_count * padding_change)
            return output

        # Semi and anti joins need only left rows whose multiplicity or match
        # status can change.  This also handles self-joins without special cases.
        left_changes = {sig: (weight, row) for sig, (weight, row) in left_delta.items()}
        right_by_key = defaultdict(list)
        for right_sig, (right_weight, right_row) in right_delta.items():
            key = self._join_key(right_row, on, left=False)
            if key is not None:
                right_by_key[key].append((right_sig, right_weight, right_row))
        candidates = dict(left_changes)
        for key, right_changes in right_by_key.items():
            old_total = right_index.total(key) if right_index is not None else 0
            new_total = old_total + sum(item[1] for item in right_changes)
            # If the match/non-match status did not flip, this right-side delta
            # cannot change semi/anti output for any unchanged left row.  Avoid
            # scanning a large matching left partition in that common case.
            if (old_total > 0) == (new_total > 0):
                continue
            for left_sig, (left_row, _) in (left_index.get(key, {}) if left_index is not None else {}).items():
                if left_sig not in candidates:
                    candidates[left_sig] = (0, left_row)
        for left_sig, (left_weight, left_row) in candidates.items():
            old_left_count = left_bag.counts.get(left_sig, 0)
            new_left_count = old_left_count + left_weight
            key = self._join_key(left_row, on, left=True)
            old_match_count = right_index.total(key) if key is not None and right_index is not None else 0
            right_changes = right_by_key.get(key, []) if key is not None else []
            new_match_count = old_match_count + sum(item[1] for item in right_changes)
            if how == "semi":
                old_emit = old_left_count if old_match_count > 0 else 0
                new_emit = new_left_count if new_match_count > 0 else 0
            else:
                old_emit = old_left_count if old_match_count == 0 else 0
                new_emit = new_left_count if new_match_count == 0 else 0
            change = new_emit - old_emit
            if change:
                output.add_row(self._join_row(left_row, None, spec, how), change)
        return output

    def _commit_join_indexes(self, view, deltas):
        spec = view.spec
        left_name, right_name = spec["left"], spec["right"]
        left_delta = deltas.get(left_name, _Delta())
        right_delta = deltas.get(right_name, _Delta()) if right_name != left_name else left_delta
        left_cols, right_cols = spec["_left_cols"], spec["_right_cols"]
        left_keys = [pair[0] for pair in spec["_on"]]
        right_keys = [pair[1] for pair in spec["_on"]]

        def apply(index, bag_columns, key_columns, delta):
            for signature, (weight, row) in delta.items():
                values = [row.get(col) for col in key_columns]
                if any(value is None for value in values):
                    continue
                key = tuple(_value_key(value) for value in values)
                index.add_entry(key, signature, row, weight)

        apply(view.left_index, left_cols, left_keys, left_delta)
        apply(view.right_index, right_cols, right_keys, right_delta)

    # ----- aggregate deltas ---------------------------------------------------------

    def _delta_aggregate(self, view, deltas, rollback):
        spec = view.spec
        source = spec["source"]
        source_bag = self._source_bag(source)
        group_by, aggs, having = spec["_group_by"], spec["_aggs"], spec["_having"]
        groups = defaultdict(list)
        for signature, (weight, row) in deltas[source].items():
            groups[_partition_key(row, group_by)].append((row, weight))
        output = _Delta()
        for key, items in groups.items():
            state = view.agg_states.get(key)
            existed = state is not None
            if state is None:
                first_row = items[0][0]
                state = _AggState([first_row.get(col) for col in group_by], aggs)
                view.agg_states[key] = state
            old_group_values = state.group_values
            old_row = state.output_row(group_by, aggs) if (not group_by or state.total > 0) else None
            old_emit = old_row if old_row is not None and (having is None or _row_passes(old_row, having)) else None
            rollback.append(("aggregate", view, key, state, existed, old_group_values, items))
            if state.total == 0:
                state.group_values = tuple(items[0][0].get(col) for col in group_by)
            for row, weight in items:
                state.apply_row(row, weight, aggs)
            new_row = state.output_row(group_by, aggs) if (not group_by or state.total > 0) else None
            new_emit = new_row if new_row is not None and (having is None or _row_passes(new_row, having)) else None
            if old_emit is None and new_emit is not None:
                output.add_row(new_emit, 1, view.columns)
            elif old_emit is not None and new_emit is None:
                output.add_row(old_emit, -1, view.columns)
            elif old_emit is not None and new_emit is not None:
                old_sig = _row_signature(old_emit, view.columns)
                new_sig = _row_signature(new_emit, view.columns)
                if old_sig != new_sig:
                    output.add_row(old_emit, -1, view.columns)
                    output.add_row(new_emit, 1, view.columns)
        return output

    # ----- window deltas ------------------------------------------------------------

    def _delta_window(self, view, deltas):
        spec = view.spec
        source = spec["source"]
        source_cols = self._source_columns(source)
        partition_by = spec["_partition_by"]
        order_by = spec["_order_by"]
        groups = defaultdict(list)
        for signature, (weight, row) in deltas[source].items():
            groups[_partition_key(row, partition_by)].append((signature, row, weight))
        output = _Delta()
        pending = []
        for key, items in groups.items():
            old_part = view.window_partitions.get(key)
            old_rows = list(old_part.rows) if old_part is not None else []
            old_keys = list(old_part.keys) if old_part is not None else []
            part = _WindowPartition(old_rows, old_keys)
            for signature, row, weight in items:
                order_key = _RowOrderKey(row, source_cols, order_by)
                if weight > 0:
                    position = bisect.bisect_left(part.keys, order_key)
                    part.rows[position:position] = [(signature, row)] * weight
                    part.keys[position:position] = [order_key] * weight
                else:
                    position = bisect.bisect_left(part.keys, order_key)
                    # The final signature component makes equal ordering keys
                    # identify the same bag row.
                    if position >= len(part.keys) or part.rows[position][0] != signature:
                        # Be defensive about representative values and unusual
                        # Python ordering objects by scanning the equal-key range.
                        position = 0
                        while position < len(part.rows) and part.rows[position][0] != signature:
                            position += 1
                    if position + (-weight) > len(part.rows):
                        raise IVMError("window delete without source row")
                    for offset in range(-weight):
                        if part.rows[position + offset][0] != signature:
                            raise IVMError("window delete row mismatch")
                    del part.rows[position:position + (-weight)]
                    del part.keys[position:position + (-weight)]
            part.out = self._window_output(part, view)
            old_out = old_part.out if old_part is not None else []
            output.merge(_compare_row_counters(old_out, part.out, view.columns))
            pending.append((key, part if part.rows else None))
        view.pending_window = pending
        return output

    # ----- top-k deltas -------------------------------------------------------------

    def _delta_top_k(self, view, deltas, rollback):
        spec = view.spec
        k = spec["_k"]
        if k == 0:
            return _Delta()
        source = spec["source"]
        source_cols = self._source_columns(source)
        partition_by = spec["_partition_by"]
        order_by = spec["_order_by"]
        groups = defaultdict(list)
        for signature, (weight, row) in deltas[source].items():
            groups[_partition_key(row, partition_by)].append((signature, row, weight))
        output = _Delta()
        for key, items in groups.items():
            tree = view.top_partitions.get(key)
            existed = tree is not None
            old_selected = tree.selected(k) if tree is not None else {}
            rollback.append(("top_k", view, key, tree, existed, items))
            if tree is None:
                tree = _Treap()
                view.top_partitions[key] = tree
            for signature, row, weight in items:
                tree.add(_RowOrderKey(row, source_cols, order_by), signature, row, weight)
            new_selected = tree.selected(k)
            output.merge(_compare_selected(old_selected, new_selected, view.columns))
        return output

    # ----- recursive deltas (DRed) --------------------------------------------------

    def _delta_recursive(self, view, deltas):
        spec = view.spec
        base_name, step_name = spec["base"], spec["step_right"]
        base_delta = deltas.get(base_name, _Delta())
        step_delta = deltas.get(step_name, _Delta()) if step_name != base_name else base_delta
        base_bag = self._source_bag(base_name)
        step_bag = self._source_bag(step_name)
        base_changes = []
        step_changes = []
        for signature, (weight, row) in base_delta.items():
            old_active = base_bag.counts.get(signature, 0) > 0
            new_active = base_bag.counts.get(signature, 0) + weight > 0
            if old_active != new_active:
                base_changes.append((signature, row, old_active, new_active))
        for signature, (weight, row) in step_delta.items():
            old_active = step_bag.counts.get(signature, 0) > 0
            new_active = step_bag.counts.get(signature, 0) + weight > 0
            if old_active != new_active:
                step_changes.append((signature, row, old_active, new_active))
        if not base_changes and not step_changes:
            view.pending_recursive = None
            return _Delta()

        old_R = view.R
        old_derivations = view.derivations
        base_status = {sig: new for sig, _, _, new in base_changes}
        step_status = {sig: new for sig, _, _, new in step_changes}
        base_removed = {sig for sig, _, old, new in base_changes if old and not new}
        base_added = [(sig, row) for sig, row, old, new in base_changes if not old and new]
        step_removed = {sig for sig, _, old, new in step_changes if old and not new}
        step_added = [(sig, row) for sig, row, old, new in step_changes if not old and new]

        def base_active_new(sig):
            if sig in base_status:
                return base_status[sig]
            return base_bag.counts.get(sig, 0) > 0

        def step_active_new(sig):
            if sig in step_status:
                return step_status[sig]
            return step_bag.counts.get(sig, 0) > 0

        def external(sig):
            return sig in old_R and sig not in over

        # Over-delete the complete old downstream closure of every fact that
        # may have lost support.  This is the DRed over-deletion phase.
        seeds = {sig for sig in base_removed if sig in old_R}
        for s_sig in step_removed:
            for r_sig, p_sig in view.by_step.get(s_sig, set()):
                if p_sig in old_R:
                    seeds.add(p_sig)
        over = set()
        stack = list(seeds)
        while stack:
            r_sig = stack.pop()
            if r_sig in over or r_sig not in old_R:
                continue
            over.add(r_sig)
            for _, p_sig in view.outgoing.get(r_sig, set()):
                if p_sig in old_R and p_sig not in over:
                    stack.append(p_sig)

        accepted = set()       # re-derived/over-deleted facts plus new facts
        accepted_rows = {}
        queue = []

        def accept(sig, row):
            if external(sig) or sig in accepted:
                return
            accepted.add(sig)
            accepted_rows[sig] = dict(row)
            queue.append(sig)

        # Base support and surviving incoming derivations seed re-derivation.
        for p_sig in over:
            if base_active_new(p_sig):
                accept(p_sig, old_R[p_sig])
            for r_sig, s_sig in view.incoming.get(p_sig, set()):
                if step_active_new(s_sig) and external(r_sig):
                    accept(p_sig, old_R[p_sig])
                    break
        for sig, row in base_added:
            if sig in old_R and sig not in over:
                continue
            accept(sig, row)

        # Lookup of active new step rows uses an overlay only for keys whose
        # active status changed; unchanged keys are returned without copying.
        step_changes_by_key = defaultdict(list)
        for sig, row, old, new in step_changes:
            key = self._recursive_key(row, spec["_on"], left=False)
            if key is not None:
                step_changes_by_key[key].append((sig, row, new))
        step_lookup_cache = {}

        def active_step_rows(key):
            if key in step_lookup_cache:
                return step_lookup_cache[key]
            old_entries = view.step_index.get(key, {})
            changes = step_changes_by_key.get(key)
            if not changes:
                result = old_entries
            else:
                result = {sig: list(entry) for sig, entry in old_entries.items()}
                for sig, row, new in changes:
                    if new:
                        result[sig] = [row, 1]
                    else:
                        result.pop(sig, None)
            step_lookup_cache[key] = result
            return result

        required_pairs = set()

        def derive_and_accept(r_sig, rec_row, s_sig, step_row):
            derived = self._recursive_derive(view, rec_row, step_row)
            p_sig = _row_signature(derived, view.columns)
            required_pairs.add((r_sig, s_sig, p_sig))
            if not external(p_sig):
                accept(p_sig, derived)

        # New step rows can derive from surviving old facts immediately.
        for s_sig, step_row in step_added:
            key = self._recursive_key(step_row, spec["_on"], left=False)
            if key is None:
                continue
            for r_sig, rec_row in view.r_index.get(key, {}).items():
                if external(r_sig):
                    derive_and_accept(r_sig, rec_row, s_sig, step_row)

        rounds = 0
        while queue:
            rounds += 1
            if rounds > spec["_max_iterations"]:
                raise IVMError("recursive_union iteration limit exceeded")
            current, queue = queue, []
            for r_sig in current:
                rec_row = accepted_rows.get(r_sig, old_R.get(r_sig))
                if rec_row is None:
                    continue
                key = self._recursive_key(rec_row, spec["_on"], left=True)
                if key is None:
                    continue
                for s_sig, (step_row, _) in active_step_rows(key).items():
                    derive_and_accept(r_sig, rec_row, s_sig, step_row)

        removed = over - accepted
        new_facts = {sig for sig in accepted if sig not in old_R}
        output = _Delta()
        for sig in removed:
            output.add(sig, old_R[sig], -1)
        for sig in new_facts:
            output.add(sig, accepted_rows[sig], 1)
        view.pending_recursive = {
            "removed": removed,
            "new": new_facts,
            "accepted": accepted,
            "accepted_rows": accepted_rows,
            "step_removed": step_removed,
            "step_removed_rows": {sig: row for sig, row, old, new in step_changes if old and not new},
            "step_added": step_added,
            "required": required_pairs,
            "step_status": step_status,
            "base_status": base_status,
        }
        return output

    def _commit_recursive(self, view, action, deltas):
        spec = view.spec
        removed = action["removed"]
        new_facts = action["new"]
        accepted = action["accepted"]
        accepted_rows = action["accepted_rows"]
        step_removed = action["step_removed"]
        step_removed_rows = action["step_removed_rows"]
        step_added = action["step_added"]
        step_status = action["step_status"]
        old_R = view.R

        def final(sig):
            return (sig in old_R and sig not in removed) or sig in new_facts

        # Remove derivations invalidated by deleted steps, sources, or targets.
        for s_sig in step_removed:
            for r_sig, _ in list(view.by_step.get(s_sig, set())):
                self._recursive_remove_derivation(view, r_sig, s_sig)
        for r_sig in removed:
            for s_sig, _ in list(view.outgoing.get(r_sig, set())):
                self._recursive_remove_derivation(view, r_sig, s_sig)
        for p_sig in removed:
            for r_sig, s_sig in list(view.incoming.get(p_sig, set())):
                self._recursive_remove_derivation(view, r_sig, s_sig)

        # Add every derivation encountered by the local fixed-point re-derivation.
        for r_sig, s_sig, p_sig in action["required"]:
            if final(r_sig) and final(p_sig) and step_status.get(s_sig, True):
                # The last expression is refined below using the old bag plus
                # active changes; unchanged steps are true.
                if s_sig in step_status and not step_status[s_sig]:
                    continue
                self._recursive_record_derivation(view, r_sig, s_sig, p_sig)

        # Update the recursive fact set and its lookup index.
        for sig in removed:
            self._recursive_remove_fact(view, sig)
        for sig in new_facts:
            self._recursive_put_fact(view, sig, accepted_rows[sig])

        # Update the active step index.  Multiplicity-only changes do not alter
        # this set-based graph.
        for sig in step_removed:
            row = step_removed_rows[sig]
            key = self._recursive_key(row, spec["_on"], left=False)
            if key is not None:
                view.step_index.add_entry(key, sig, row, -1)
        for sig, row in step_added:
            key = self._recursive_key(row, spec["_on"], left=False)
            if key is not None:
                view.step_index.add_entry(key, sig, row, 1)


_MISSING = object()


def _rows_equal(left, right, columns):
    return all(_values_equal(left.get(col), right.get(col)) for col in columns)


def _compare_selected(old, new, columns):
    delta = _Delta()
    for signature in set(old) | set(new):
        old_entry = old.get(signature)
        new_entry = new.get(signature)
        old_count = old_entry[0] if old_entry else 0
        new_count = new_entry[0] if new_entry else 0
        weight = new_count - old_count
        if weight:
            row = new_entry[1] if weight > 0 else old_entry[1]
            delta.add(signature, row, weight)
    return delta


# The remaining initialization/dispatch methods are installed below to keep the
# main batch transaction code readable.
def _initialize_view(self, view):
    spec = view.spec
    op = view.op
    if op in ("filter", "project", "distinct"):
        source_bag = self._source_bag(spec["source"])
        if op == "filter":
            for signature, count in source_bag.counts.items():
                row = source_bag.rows[signature]
                if _row_passes(row, spec["_predicates"]):
                    view.output.add(signature, row, count)
        elif op == "project":
            for signature, count in source_bag.counts.items():
                row = source_bag.rows[signature]
                projected = {out_col: _eval_expression(expr, row)
                             for out_col, expr in spec["_expressions"].items()}
                view.output.add_row(projected, count)
        else:
            for signature, count in source_bag.counts.items():
                if count > 0:
                    view.output.add(signature, source_bag.rows[signature], 1)
    elif op == "union_all":
        for source in spec["sources"]:
            source_bag = self._source_bag(source)
            for signature, count in source_bag.counts.items():
                view.output.add(signature, source_bag.rows[signature], count)
    elif op == "join":
        left_bag = self._source_bag(spec["left"])
        right_bag = self._source_bag(spec["right"])
        left_cols, right_cols = spec["_left_cols"], spec["_right_cols"]
        view.left_index = self._index(left_bag, left_cols, [p[0] for p in spec["_on"]])
        # Keep separate keyings even for a self-join: the left and right join
        # columns may be different columns of the same source.
        view.right_index = self._index(right_bag, right_cols, [p[1] for p in spec["_on"]])
        self._full_join(view, left_bag, right_bag)
    elif op == "aggregate":
        self._full_aggregate(view, self._source_bag(spec["source"]))
    elif op == "window":
        self._full_window(view, self._source_bag(spec["source"]))
    elif op == "top_k":
        self._full_top_k(view, self._source_bag(spec["source"]))
    elif op == "recursive_union":
        self._initialize_recursive(view)
    else:
        raise SchemaError("unknown operator")


IVMEngine._initialize_view = _initialize_view
IVMEngine._compare_selected = staticmethod(_compare_selected)
