"""A small, standard-library incremental view maintenance engine.

The implementation deliberately keeps the public API small.  Internally a view is
maintained from signed row deltas; a batch is not applied to a view until all
base operations have succeeded.
"""

from __future__ import annotations

import copy
import heapq
from collections import defaultdict, deque


# ---------------------------------------------------------------------------
# Values, rows, and bags


class _Reverse:
    """A comparable wrapper used for DESC ordering."""

    __slots__ = ("key",)

    def __init__(self, key):
        self.key = key

    def __lt__(self, other):
        return other.key < self.key

    def __eq__(self, other):
        return isinstance(other, _Reverse) and self.key == other.key

    def __hash__(self):
        return hash(self.key)


def _value_key(value):
    """Return a hashable key with the equality rules required by the API.

    In particular, bool is not an integer for row signatures and primary keys.
    Numeric ints and floats intentionally share a key.
    """
    if value is None:
        return (0,)
    if isinstance(value, bool):
        return (1, value)
    if isinstance(value, (int, float)):
        # Python's numeric hash/equality gives 1 == 1.0 and -0.0 == 0.0.
        return (2, value)
    if isinstance(value, str):
        return (3, value)
    if isinstance(value, bytes):
        return (4, value)
    # Freeze the common container cases as well.  Relational values are
    # normally scalar, but this avoids surprising failures for simple lists.
    if isinstance(value, (list, tuple)):
        return (5, type(value).__name__, tuple(_value_key(x) for x in value))
    if isinstance(value, dict):
        items = [(_value_key(k), _value_key(v)) for k, v in value.items()]
        items.sort(key=repr)
        return (6, tuple(items))
    try:
        hash(value)
    except Exception:
        return (7, type(value).__module__, type(value).__name__, repr(value))
    return (8, type(value).__module__, type(value).__name__, value)


def _values_equal(left, right):
    return _value_key(left) == _value_key(right)


def _value_order_key(value):
    """A totally comparable key for non-None values of ordinary SQL types."""
    if isinstance(value, bool):
        return (2, value)
    if isinstance(value, (int, float)):
        return (0, value)
    if isinstance(value, str):
        return (1, value)
    if isinstance(value, bytes):
        return (3, value)
    if isinstance(value, (list, tuple)):
        return (4, type(value).__name__, repr(value))
    if isinstance(value, dict):
        return (5, repr(value))
    return (6, type(value).__module__, type(value).__name__, repr(value))


def _row_sig(row, columns):
    return tuple(_value_key(row.get(c)) for c in columns)


def _copy_row(row):
    return copy.deepcopy(row)


class _Bag:
    """A bag of rows, keyed by a type-safe row signature."""

    __slots__ = ("columns", "entries")

    def __init__(self, columns):
        self.columns = list(columns)
        # signature -> [row, multiplicity]
        self.entries = {}

    def add(self, row, weight=1):
        if weight == 0:
            return
        sig = _row_sig(row, self.columns)
        old = self.entries.get(sig)
        if old is None:
            self.entries[sig] = [row, weight]
        else:
            old[1] += weight
            if old[1] == 0:
                del self.entries[sig]
            elif old[1] < 0:
                raise RuntimeError("negative bag multiplicity")

    def apply_delta(self, delta):
        for sig, (row, weight) in delta.items():
            if weight == 0:
                continue
            old = self.entries.get(sig)
            if old is None:
                self.entries[sig] = [row, weight]
                if weight < 0:
                    raise RuntimeError("negative bag multiplicity")
            else:
                old[1] += weight
                if old[1] == 0:
                    del self.entries[sig]
                elif old[1] < 0:
                    raise RuntimeError("negative bag multiplicity")

    def count(self, sig):
        entry = self.entries.get(sig)
        return 0 if entry is None else entry[1]

    def copy(self):
        result = _Bag(self.columns)
        result.entries = {sig: [row, count] for sig, (row, count) in self.entries.items()}
        return result


def _delta_add(delta, row, weight, columns):
    if weight == 0:
        return
    sig = _row_sig(row, columns)
    old = delta.get(sig)
    if old is None:
        delta[sig] = (row, weight)
    else:
        new_weight = old[1] + weight
        if new_weight == 0:
            del delta[sig]
        else:
            # Keep the first representation.  Signatures already enforce the
            # type-safe equality relation.
            delta[sig] = (old[0], new_weight)


def _delta_from_bag(delta, bag, weight, columns):
    for sig, (row, count) in bag.entries.items():
        _delta_add(delta, row, weight * count, columns)


def _merge_delta(target, source, columns):
    for sig, (row, weight) in source.items():
        _delta_add(target, row, weight, columns)


# ---------------------------------------------------------------------------
# Expressions and predicates


_ARITHMETIC = {"add", "sub", "mul", "div"}
_PREDICATES = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}


def _validate_expr(expr, columns):
    if isinstance(expr, str):
        if expr not in columns:
            raise SchemaError("unknown expression column: %s" % expr)
        return ("col", expr)
    if not isinstance(expr, (tuple, list)) or not expr:
        raise SchemaError("invalid expression")
    tag = expr[0]
    if not isinstance(tag, str):
        raise SchemaError("invalid expression operator")
    if tag == "col":
        if len(expr) != 2 or not isinstance(expr[1], str) or expr[1] not in columns:
            raise SchemaError("invalid column expression")
        return ("col", expr[1])
    if tag == "lit":
        if len(expr) != 2:
            raise SchemaError("invalid literal expression")
        return ("lit", copy.deepcopy(expr[1]))
    if tag in _ARITHMETIC:
        if len(expr) != 3:
            raise SchemaError("invalid arithmetic expression")
        return (tag, _validate_expr(expr[1], columns), _validate_expr(expr[2], columns))
    if tag == "coalesce":
        if len(expr) < 2:
            raise SchemaError("coalesce needs an argument")
        return (tag, tuple(_validate_expr(x, columns) for x in expr[1:]))
    raise SchemaError("invalid expression operator: %r" % (tag,))


def _eval_expr(expr, row):
    tag = expr[0]
    if tag == "col":
        return row.get(expr[1])
    if tag == "lit":
        return copy.deepcopy(expr[1])
    if tag == "coalesce":
        for child in expr[1]:
            value = _eval_expr(child, row)
            if value is not None:
                return value
        return None
    left = _eval_expr(expr[1], row)
    right = _eval_expr(expr[2], row)
    if left is None or right is None:
        return None
    if tag == "add":
        return left + right
    if tag == "sub":
        return left - right
    if tag == "mul":
        return left * right
    if tag == "div":
        if right == 0:
            return None
        return left / right
    raise RuntimeError("unknown expression")


def _validate_predicates(where, columns):
    if where is None:
        return []
    if not isinstance(where, (list, tuple)):
        raise SchemaError("where/having must be a list")
    result = []
    for item in where:
        if not isinstance(item, (tuple, list)) or len(item) != 3:
            raise SchemaError("invalid predicate")
        col, op, value = item
        if not isinstance(col, str) or col not in columns:
            raise SchemaError("unknown predicate column")
        if not isinstance(op, str):
            raise SchemaError("invalid predicate operator")
        op_upper = op.upper()
        if op_upper not in _PREDICATES and op not in _PREDICATES:
            raise SchemaError("invalid predicate operator: %r" % op)
        if op_upper in {"IN", "IS NULL", "IS NOT NULL"}:
            op = op_upper
        if op == "IN":
            try:
                value = tuple(value)
            except (TypeError, ValueError):
                raise SchemaError("IN requires an iterable value")
        result.append((col, op, copy.deepcopy(value)))
    return result


def _compare_order(left, right):
    """Return -1/0/1 with numeric and mixed-type ordering kept separate."""
    if _values_equal(left, right):
        return 0
    left_numeric = isinstance(left, (int, float)) and not isinstance(left, bool)
    right_numeric = isinstance(right, (int, float)) and not isinstance(right, bool)
    if left_numeric and right_numeric:
        if left < right:
            return -1
        if left > right:
            return 1
    elif type(left) is type(right):
        try:
            if left < right:
                return -1
            if left > right:
                return 1
        except Exception:
            pass
    # Unlike types get a deterministic type-aware order.  In particular,
    # bool is not silently treated as an integer for range predicates.
    left_key = _value_order_key(left)
    right_key = _value_order_key(right)
    try:
        if left_key < right_key:
            return -1
        if left_key > right_key:
            return 1
    except Exception:
        pass
    left_repr, right_repr = repr(left), repr(right)
    return -1 if left_repr < right_repr else 1


def _eval_predicate(row, predicate):
    col, op, value = predicate
    actual = row.get(col)
    if op == "IS NULL":
        return actual is None
    if op == "IS NOT NULL":
        return actual is not None
    if actual is None or value is None:
        return False
    if op == "=":
        return _values_equal(actual, value)
    if op == "!=":
        return not _values_equal(actual, value)
    if op == "IN":
        return any(_values_equal(actual, x) for x in value)
    cmp = _compare_order(actual, value)
    if op == "<":
        return cmp < 0
    if op == "<=":
        return cmp <= 0
    if op == ">":
        return cmp > 0
    if op == ">=":
        return cmp >= 0
    return False


def _order_component(value, direction):
    if value is None:
        # ASC: None last; DESC: None first.
        return (1 if direction == "ASC" else 0, (0,))
    key = _value_order_key(value)
    if direction == "DESC":
        key = _Reverse(key)
    return (0 if direction == "ASC" else 1, key)


def _row_order_key(row, columns, order_by):
    order_columns = {c for c, _ in order_by}
    result = tuple(_order_component(row.get(c), d) for c, d in order_by)
    # The remaining columns are the deterministic tie-breaker, ASC/None last.
    for col in columns:
        if col in order_columns:
            continue
        value = row.get(col)
        result += ((1 if value is None else 0, _value_order_key(value)),)
    return result


def _peer_key(row, order_columns):
    return tuple(_value_key(row.get(c)) for c in order_columns)


# ---------------------------------------------------------------------------
# Errors and public engine


class IVMError(Exception):
    pass


class SchemaError(IVMError):
    pass


class ConstraintError(IVMError):
    pass


class DependencyError(IVMError):
    pass


class _BaseTable:
    __slots__ = ("name", "columns", "primary_key", "rows", "signatures")

    def __init__(self, name, columns, primary_key):
        self.name = name
        self.columns = list(columns)
        self.primary_key = primary_key
        self.rows = {}
        # Full row signature -> PK key.  The PK alone is insufficient for
        # Distinct after a non-PK update.
        self.signatures = {}

    def reindex_signatures(self):
        self.signatures = {
            _row_sig(row, self.columns): pk_key for pk_key, row in self.rows.items()
        }


class _View:
    """Base class for all non-recursive view implementations."""

    def __init__(self, engine, name, spec):
        self.engine = engine
        self.name = name
        self.spec = copy.deepcopy(spec)
        self.op = spec.get("op")
        self.columns = []
        self.rows = None
        self.dependents = set()
        self.view_dependencies = set()
        self.created_seq = engine._next_view_seq
        engine._next_view_seq += 1

    def source_columns(self, source):
        return self.engine._relation_columns(source)

    def require_source(self, source):
        if not isinstance(source, str) or source not in self.engine._all_relations():
            raise SchemaError("unknown source: %r" % (source,))
        return source

    def initialize(self):
        raise NotImplementedError

    def apply_batch(self, source_deltas):
        raise NotImplementedError


# ---------------------------------------------------------------------------
# Filter, project, distinct, and union


class _FilterView(_View):
    def initialize(self):
        source = self.require_source(self.spec.get("source"))
        self.source = source
        self.source_cols = self.source_columns(source)
        self.columns = list(self.source_cols)
        where = self.spec.get("where", [])
        if where is None:
            raise SchemaError("filter where must be a list")
        self.where = _validate_predicates(where, self.source_cols)
        self.view_dependencies = {source} if source in self.engine.views else set()
        self.rows = _Bag(self.columns)
        for row, count in self.engine._iter_relation(source):
            if all(_eval_predicate(row, p) for p in self.where):
                self.rows.add(row, count)

    def apply_batch(self, source_deltas):
        delta = {}
        for sig, (row, weight) in source_deltas.get(self.source, {}).items():
            if all(_eval_predicate(row, p) for p in self.where):
                _delta_add(delta, row, weight, self.columns)
        self.rows.apply_delta(delta)
        return delta


class _ProjectView(_View):
    def initialize(self):
        source = self.require_source(self.spec.get("source"))
        self.source = source
        self.source_cols = self.source_columns(source)
        expressions = self.spec.get("columns")
        if not isinstance(expressions, dict) or not expressions:
            raise SchemaError("project columns must be a non-empty dict")
        self.expressions = {}
        for out_col, expr in expressions.items():
            if not isinstance(out_col, str) or not out_col:
                raise SchemaError("invalid projected column name")
            self.expressions[out_col] = _validate_expr(expr, self.source_cols)
        self.columns = list(self.expressions.keys())
        self.view_dependencies = {source} if source in self.engine.views else set()
        self.rows = _Bag(self.columns)
        for row, count in self.engine._iter_relation(source):
            self.rows.add(self._project(row), count)

    def _project(self, row):
        return {out: _eval_expr(expr, row) for out, expr in self.expressions.items()}

    def apply_batch(self, source_deltas):
        delta = {}
        for sig, (row, weight) in source_deltas.get(self.source, {}).items():
            _delta_add(delta, self._project(row), weight, self.columns)
        self.rows.apply_delta(delta)
        return delta


class _DistinctView(_View):
    def initialize(self):
        source = self.require_source(self.spec.get("source"))
        self.source = source
        self.columns = list(self.source_columns(source))
        self.view_dependencies = {source} if source in self.engine.views else set()
        self.rows = _Bag(self.columns)
        for row, count in self.engine._iter_relation(source):
            if count > 0:
                self.rows.add(row, 1)

    def apply_batch(self, source_deltas):
        source_delta = source_deltas.get(self.source, {})
        if not source_delta:
            return {}
        # The source has already been updated in topological order.  Recover
        # its old count from the signed delta, rather than scanning the source.
        delta = {}
        for sig, (row, weight) in source_delta.items():
            new_count = self.engine._relation_count(self.source, sig)
            old_count = new_count - weight
            if old_count == 0 and new_count > 0:
                _delta_add(delta, row, 1, self.columns)
            elif old_count > 0 and new_count == 0:
                _delta_add(delta, row, -1, self.columns)
        self.rows.apply_delta(delta)
        return delta


class _UnionView(_View):
    def initialize(self):
        sources = self.spec.get("sources")
        if not isinstance(sources, (list, tuple)) or len(sources) < 2:
            raise SchemaError("union_all needs at least two sources")
        self.sources = [self.require_source(s) for s in sources]
        self.columns = list(self.source_columns(self.sources[0]))
        for source in self.sources[1:]:
            if self.source_columns(source) != self.columns:
                raise SchemaError("union_all schema mismatch")
        self.view_dependencies = {s for s in self.sources if s in self.engine.views}
        self.rows = _Bag(self.columns)
        for source in self.sources:
            for row, count in self.engine._iter_relation(source):
                self.rows.add(row, count)

    def apply_batch(self, source_deltas):
        delta = {}
        for source in self.sources:
            _merge_delta(delta, source_deltas.get(source, {}), self.columns)
        self.rows.apply_delta(delta)
        return delta


# ---------------------------------------------------------------------------
# Joins


def _key_has_none(key):
    return any(x == (0,) for x in key)


class _JoinView(_View):
    def initialize(self):
        left = self.require_source(self.spec.get("left"))
        right = self.require_source(self.spec.get("right"))
        self.left = left
        self.right = right
        self.left_cols = list(self.source_columns(left))
        self.right_cols = list(self.source_columns(right))
        on = self.spec.get("on")
        if not isinstance(on, (list, tuple)) or not on:
            raise SchemaError("join on must be non-empty")
        self.on = []
        for pair in on:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise SchemaError("invalid join pair")
            lc, rc = pair
            if lc not in self.left_cols or rc not in self.right_cols:
                raise SchemaError("unknown join column")
            self.on.append((lc, rc))
        self.how = self.spec.get("how", "inner")
        if not isinstance(self.how, str) or self.how not in {"inner", "left", "semi", "anti"}:
            raise SchemaError("invalid join type")
        self.left_prefix = self.spec.get("left_prefix", "")
        self.right_prefix = self.spec.get("right_prefix", "")
        if not isinstance(self.left_prefix, str) or not isinstance(self.right_prefix, str):
            raise SchemaError("join prefixes must be strings")
        self.left_output_cols = [self.left_prefix + c for c in self.left_cols]
        if self.how in {"inner", "left"}:
            self.columns = self.left_output_cols + [self.right_prefix + c for c in self.right_cols]
            if len(set(self.columns)) != len(self.columns):
                raise SchemaError("join column collision")
        else:
            self.columns = self.left_output_cols
            if len(set(self.columns)) != len(self.columns):
                raise SchemaError("join column collision")
        self.view_dependencies = {s for s in (left, right) if s in self.engine.views}
        self.left_index = self._make_index(self.left, self.left_cols, 0)
        self.right_index = self._make_index(self.right, self.right_cols, 1)
        self.rows = _Bag(self.columns)
        for key, left_group in self.left_index.items():
            self._add_initial_key(key, left_group, self.right_index.get(key))

    def _key(self, row, side):
        if side == 0:
            return tuple(_value_key(row[lc]) for lc, _ in self.on)
        return tuple(_value_key(row[rc]) for _, rc in self.on)

    def _make_index(self, source, columns, side):
        index = {}
        for row, count in self.engine._iter_relation(source):
            key = self._key(row, side)
            group = index.get(key)
            if group is None:
                group = _Bag(columns)
                index[key] = group
            group.add(row, count)
        return index

    def _output_row(self, left_row, right_row, matched):
        if self.how in {"semi", "anti"}:
            return {self.left_prefix + c: left_row[c] for c in self.left_cols}
        result = {self.left_prefix + c: left_row[c] for c in self.left_cols}
        for c in self.right_cols:
            result[self.right_prefix + c] = right_row[c] if matched else None
        return result

    def _output_for_key(self, key, left_group, right_group):
        result = _Bag(self.columns)
        if left_group is None or not left_group.entries:
            return result
        has_right = right_group is not None and bool(right_group.entries)
        none_key = _key_has_none(key)
        if self.how == "inner":
            if none_key or not has_right:
                return result
            for lrow, lcount in left_group.entries.values():
                for rrow, rcount in right_group.entries.values():
                    result.add(self._output_row(lrow, rrow, True), lcount * rcount)
            return result
        if self.how == "left":
            if none_key or not has_right:
                for lrow, lcount in left_group.entries.values():
                    result.add(self._output_row(lrow, None, False), lcount)
            else:
                for lrow, lcount in left_group.entries.values():
                    for rrow, rcount in right_group.entries.values():
                        result.add(self._output_row(lrow, rrow, True), lcount * rcount)
            return result
        if self.how == "semi":
            if not none_key and has_right:
                for lrow, lcount in left_group.entries.values():
                    result.add(self._output_row(lrow, None, True), lcount)
            return result
        # anti
        if none_key or not has_right:
            for lrow, lcount in left_group.entries.values():
                result.add(self._output_row(lrow, None, True), lcount)
        return result

    def _add_initial_key(self, key, left_group, right_group):
        contribution = self._output_for_key(key, left_group, right_group)
        for sig, (row, count) in contribution.entries.items():
            self.rows.add(row, count)

    def _update_index(self, index, delta, side, columns):
        for sig, (row, weight) in delta.items():
            key = self._key(row, side)
            group = index.get(key)
            if group is None:
                group = _Bag(columns)
                index[key] = group
            group.add(row, weight)
            if not group.entries:
                del index[key]

    def apply_batch(self, source_deltas):
        left_delta = source_deltas.get(self.left, {})
        right_delta = source_deltas.get(self.right, {})
        if not left_delta and not right_delta:
            return {}
        affected = set()
        for sig, (row, weight) in left_delta.items():
            affected.add(self._key(row, 0))
        for sig, (row, weight) in right_delta.items():
            affected.add(self._key(row, 1))
        # Save the old contribution of just the affected keys before changing
        # either index.  This also handles simultaneous changes on both sides.
        old_contributions = {
            key: self._output_for_key(key, self.left_index.get(key), self.right_index.get(key))
            for key in affected
        }
        if left_delta:
            self._update_index(self.left_index, left_delta, 0, self.left_cols)
        if right_delta:
            self._update_index(self.right_index, right_delta, 1, self.right_cols)
        delta = {}
        for key in affected:
            new_contribution = self._output_for_key(
                key, self.left_index.get(key), self.right_index.get(key)
            )
            _delta_from_bag(delta, new_contribution, 1, self.columns)
            _delta_from_bag(delta, old_contributions[key], -1, self.columns)
        self.rows.apply_delta(delta)
        return delta


# ---------------------------------------------------------------------------
# Aggregates


class _AggState:
    __slots__ = ("func", "col", "count", "total", "active", "heap", "max_heap", "serial")

    def __init__(self, func, col):
        self.func = func
        self.col = col
        self.count = 0
        self.total = 0
        self.active = {}  # value key -> [value, count], for MIN/MAX
        self.heap = []
        self.max_heap = []
        self.serial = 0

    def update(self, value, weight):
        if self.func == "COUNT":
            if self.col != "*" and value is not None:
                self.count += weight
            return
        if value is None:
            return
        if self.func in {"SUM", "AVG"}:
            self.count += weight
            self.total += value * weight
            return
        key = _value_key(value)
        old = self.active.get(key)
        if old is None:
            old = [value, 0]
            self.active[key] = old
        if old[1] == 0:
            # A value can leave a group and later re-enter it.  Its old heap
            # entries are stale once the count reached zero, so push a fresh
            # generation even though the active dictionary entry still exists.
            self.serial += 1
            order_key = _value_order_key(value)
            heapq.heappush(self.heap, (order_key, self.serial, key))
            heapq.heappush(self.max_heap, (_Reverse(order_key), self.serial, key))
        old[1] += weight

    def clean(self, maximum=False):
        heap = self.max_heap if maximum else self.heap
        while heap:
            key = heap[0][2]
            active = self.active.get(key)
            if active is not None and active[1] > 0:
                break
            heapq.heappop(heap)
        if not heap:
            return None
        return self.active[heap[0][2]][0]


class _AggGroup:
    __slots__ = ("values", "total", "states")

    def __init__(self, values, agg_defs):
        self.values = values
        self.total = 0
        self.states = [_AggState(func, col) for func, col in agg_defs]

    def update(self, row, weight, agg_defs):
        self.total += weight
        for state, (func, col) in zip(self.states, agg_defs):
            state.update(None if col == "*" else row.get(col), weight)


class _AggregateView(_View):
    def initialize(self):
        source = self.require_source(self.spec.get("source"))
        self.source = source
        self.source_cols = list(self.source_columns(source))
        group_by = self.spec.get("group_by", [])
        if not isinstance(group_by, (list, tuple)) or any(not isinstance(c, str) for c in group_by):
            raise SchemaError("group_by must be a list of column names")
        if len(set(group_by)) != len(group_by) or any(c not in self.source_cols for c in group_by):
            raise SchemaError("invalid group_by")
        self.group_by = list(group_by)
        aggs = self.spec.get("aggs")
        if not isinstance(aggs, dict) or not aggs:
            raise SchemaError("aggs must be a non-empty dict")
        self.agg_defs = []
        self.aggs = {}
        for out_col, definition in aggs.items():
            if not isinstance(out_col, str) or not out_col:
                raise SchemaError("invalid aggregate output column")
            if not isinstance(definition, (tuple, list)) or len(definition) != 2:
                raise SchemaError("invalid aggregate definition")
            func, col = definition
            if not isinstance(func, str):
                raise SchemaError("invalid aggregate function")
            func = func.upper()
            if func not in {"COUNT", "SUM", "AVG", "MIN", "MAX"}:
                raise SchemaError("invalid aggregate function")
            if col == "*":
                if func != "COUNT":
                    raise SchemaError("only COUNT supports *")
            elif col not in self.source_cols:
                raise SchemaError("unknown aggregate column")
            self.aggs[out_col] = (func, col)
            self.agg_defs.append((func, col))
        self.columns = self.group_by + list(self.aggs.keys())
        if len(set(self.columns)) != len(self.columns):
            raise SchemaError("aggregate column collision")
        self.having = _validate_predicates(self.spec.get("having"), self.columns)
        self.view_dependencies = {source} if source in self.engine.views else set()
        self.groups = {}
        self.rows = _Bag(self.columns)
        if not self.group_by:
            self.groups[()] = _AggGroup((), self.agg_defs)
        for row, count in self.engine._iter_relation(source):
            key = tuple(_value_key(row[c]) for c in self.group_by)
            group = self.groups.get(key)
            if group is None:
                group = _AggGroup(tuple(row[c] for c in self.group_by), self.agg_defs)
                self.groups[key] = group
            group.update(row, count, self.agg_defs)
        for key, group in self.groups.items():
            row = self._output(group)
            if row is not None:
                self.rows.add(row, 1)

    def _group_key(self, row):
        return tuple(_value_key(row[c]) for c in self.group_by)

    def _output(self, group):
        if self.group_by and group.total == 0:
            return None
        row = {c: value for c, value in zip(self.group_by, group.values)}
        for out_col, (func, col) in self.aggs.items():
            state = group.states[list(self.aggs).index(out_col)]
            if func == "COUNT" and col == "*":
                value = group.total
            elif func == "COUNT":
                value = state.count
            elif func in {"SUM", "AVG"}:
                value = None if state.count == 0 else (state.total if func == "SUM" else state.total / state.count)
            else:
                value = state.clean(func == "MAX")
            row[out_col] = value
        if any(not _eval_predicate(row, p) for p in self.having):
            return None
        return row

    def apply_batch(self, source_deltas):
        source_delta = source_deltas.get(self.source, {})
        if not source_delta:
            return {}
        affected = {self._group_key(row) for sig, (row, weight) in source_delta.items()}
        old_rows = {}
        for key in affected:
            group = self.groups.get(key)
            old_rows[key] = None if group is None else self._output(group)
        for sig, (row, weight) in source_delta.items():
            key = self._group_key(row)
            group = self.groups.get(key)
            if group is None:
                group = _AggGroup(tuple(row[c] for c in self.group_by), self.agg_defs)
                self.groups[key] = group
            group.update(row, weight, self.agg_defs)
        delta = {}
        for key in affected:
            group = self.groups.get(key)
            new_row = None if group is None else self._output(group)
            if old_rows[key] is not None:
                _delta_add(delta, old_rows[key], -1, self.columns)
            if new_row is not None:
                _delta_add(delta, new_row, 1, self.columns)
        self.rows.apply_delta(delta)
        return delta


# ---------------------------------------------------------------------------
# Window functions


class _WindowEntry:
    __slots__ = ("sig", "row", "count", "order_key")

    def __init__(self, sig, row, count, order_key):
        self.sig = sig
        self.row = row
        self.count = count
        self.order_key = order_key


class _WindowPartition:
    __slots__ = ("entries", "by_sig")

    def __init__(self):
        self.entries = []
        self.by_sig = {}


class _WindowView(_View):
    def initialize(self):
        source = self.require_source(self.spec.get("source"))
        self.source = source
        self.source_cols = list(self.source_columns(source))
        self.partition_by = self.spec.get("partition_by", [])
        if not isinstance(self.partition_by, (list, tuple)) or any(not isinstance(c, str) for c in self.partition_by) or len(set(self.partition_by)) != len(self.partition_by):
            raise SchemaError("invalid partition_by")
        if any(c not in self.source_cols for c in self.partition_by):
            raise SchemaError("unknown partition column")
        self.partition_by = list(self.partition_by)
        self.order_by = self._parse_order_by(self.spec.get("order_by"))
        windows = self.spec.get("windows")
        if not isinstance(windows, dict) or not windows:
            raise SchemaError("windows must be a non-empty dict")
        self.windows = {}
        for out_col, definition in windows.items():
            if not isinstance(out_col, str) or not out_col:
                raise SchemaError("invalid window output column")
            if not isinstance(definition, (tuple, list)) or len(definition) != 2:
                raise SchemaError("invalid window definition")
            func, col = definition
            if not isinstance(func, str):
                raise SchemaError("invalid window function")
            func = func.upper()
            if func not in {"ROW_NUMBER", "RANK", "DENSE_RANK", "RUNNING_SUM", "LAG", "LEAD"}:
                raise SchemaError("invalid window function")
            if func in {"ROW_NUMBER", "RANK", "DENSE_RANK"}:
                if col is not None:
                    raise SchemaError("ranking functions take no column")
            elif col not in self.source_cols:
                raise SchemaError("unknown window column")
            self.windows[out_col] = (func, col)
        self.columns = self.source_cols + list(self.windows.keys())
        if len(set(self.columns)) != len(self.columns):
            raise SchemaError("window column collision")
        self.view_dependencies = {source} if source in self.engine.views else set()
        self.partitions = {}
        self.rows = _Bag(self.columns)
        for row, count in self.engine._iter_relation(source):
            key = self._partition_key(row)
            partition = self.partitions.get(key)
            if partition is None:
                partition = _WindowPartition()
                self.partitions[key] = partition
            sig = _row_sig(row, self.source_cols)
            entry = partition.by_sig.get(sig)
            if entry is None:
                entry = _WindowEntry(sig, row, 0, _row_order_key(row, self.source_cols, self.order_by))
                partition.by_sig[sig] = entry
                partition.entries.append(entry)
            entry.count += count
        for partition in self.partitions.values():
            partition.entries.sort(key=lambda e: e.order_key)
            contribution = self._output(partition)
            for sig, (row, count) in contribution.entries.items():
                self.rows.add(row, count)

    def _parse_order_by(self, order_by):
        if not isinstance(order_by, (list, tuple)) or not order_by:
            raise SchemaError("order_by must be non-empty")
        result = []
        for item in order_by:
            if not isinstance(item, (tuple, list)) or len(item) != 2:
                raise SchemaError("invalid order_by")
            col, direction = item
            if col not in self.source_cols or not isinstance(direction, str) or direction.upper() not in {"ASC", "DESC"}:
                raise SchemaError("invalid order_by")
            result.append((col, direction.upper()))
        return result

    def _partition_key(self, row):
        return tuple(_value_key(row[c]) for c in self.partition_by)

    def _insert_entry(self, partition, entry):
        key = entry.order_key
        lo, hi = 0, len(partition.entries)
        while lo < hi:
            mid = (lo + hi) // 2
            if partition.entries[mid].order_key < key:
                lo = mid + 1
            else:
                hi = mid
        partition.entries.insert(lo, entry)
        partition.by_sig[entry.sig] = entry

    def _remove_entry(self, partition, entry):
        partition.entries.remove(entry)
        del partition.by_sig[entry.sig]

    def _output(self, partition):
        result = _Bag(self.columns)
        if partition is None or not partition.entries:
            return result
        occurrences = []
        for entry in partition.entries:
            occurrences.extend([entry.row] * entry.count)
        order_columns = [c for c, _ in self.order_by]
        previous_peer = None
        rank = 0
        dense = 0
        running = {out: [0, 0] for out, (func, col) in self.windows.items() if func == "RUNNING_SUM"}
        for pos, row in enumerate(occurrences):
            peer = _peer_key(row, order_columns)
            if pos == 0 or peer != previous_peer:
                rank = pos + 1
                dense += 1
                previous_peer = peer
            values = {}
            for out, (func, col) in self.windows.items():
                if func == "ROW_NUMBER":
                    values[out] = pos + 1
                elif func == "RANK":
                    values[out] = rank
                elif func == "DENSE_RANK":
                    values[out] = dense
                elif func == "RUNNING_SUM":
                    value = row.get(col)
                    if value is not None:
                        running[out][0] += value
                        running[out][1] += 1
                    values[out] = running[out][0] if running[out][1] else None
                elif func == "LAG":
                    values[out] = occurrences[pos - 1].get(col) if pos > 0 else None
                elif func == "LEAD":
                    values[out] = occurrences[pos + 1].get(col) if pos + 1 < len(occurrences) else None
            output = dict(row)
            output.update(values)
            result.add(output, 1)
        return result

    def apply_batch(self, source_deltas):
        source_delta = source_deltas.get(self.source, {})
        if not source_delta:
            return {}
        affected = {self._partition_key(row) for sig, (row, weight) in source_delta.items()}
        old_outputs = {key: self._output(self.partitions.get(key)) for key in affected}
        for sig, (row, weight) in source_delta.items():
            key = self._partition_key(row)
            partition = self.partitions.get(key)
            if partition is None:
                partition = _WindowPartition()
                self.partitions[key] = partition
            entry = partition.by_sig.get(sig)
            if weight < 0:
                if entry is None:
                    raise RuntimeError("window deletion of unknown row")
                entry.count += weight
                if entry.count == 0:
                    self._remove_entry(partition, entry)
                elif entry.count < 0:
                    raise RuntimeError("negative window multiplicity")
            else:
                if entry is None:
                    entry = _WindowEntry(sig, row, 0, _row_order_key(row, self.source_cols, self.order_by))
                    self._insert_entry(partition, entry)
                entry.count += weight
        delta = {}
        for key in affected:
            new_output = self._output(self.partitions.get(key))
            _delta_from_bag(delta, new_output, 1, self.columns)
            _delta_from_bag(delta, old_outputs[key], -1, self.columns)
            partition = self.partitions.get(key)
            if partition is not None and not partition.entries:
                del self.partitions[key]
        self.rows.apply_delta(delta)
        return delta


# ---------------------------------------------------------------------------
# Top-K


class _TopEntry:
    __slots__ = ("sig", "row", "count", "serial", "order_key")

    def __init__(self, sig, row, count, serial, order_key):
        self.sig = sig
        self.row = row
        self.count = count
        self.serial = serial
        self.order_key = order_key


class _TopPartition:
    __slots__ = ("entries", "heap")

    def __init__(self):
        self.entries = {}
        self.heap = []


class _TopKView(_View):
    def initialize(self):
        source = self.require_source(self.spec.get("source"))
        self.source = source
        self.source_cols = list(self.source_columns(source))
        self.partition_by = self.spec.get("partition_by", [])
        if not isinstance(self.partition_by, (list, tuple)) or any(not isinstance(c, str) for c in self.partition_by) or len(set(self.partition_by)) != len(self.partition_by):
            raise SchemaError("invalid partition_by")
        if any(c not in self.source_cols for c in self.partition_by):
            raise SchemaError("unknown partition column")
        self.partition_by = list(self.partition_by)
        self.order_by = self._parse_order_by(self.spec.get("order_by"))
        k = self.spec.get("k")
        if isinstance(k, bool) or not isinstance(k, int) or k < 0:
            raise SchemaError("k must be a non-negative integer")
        self.k = k
        self.columns = list(self.source_cols)
        self.view_dependencies = {source} if source in self.engine.views else set()
        self.partitions = {}
        self.rows = _Bag(self.columns)
        self.serial = 0
        for row, count in self.engine._iter_relation(source):
            key = self._partition_key(row)
            partition = self.partitions.get(key)
            if partition is None:
                partition = _TopPartition()
                self.partitions[key] = partition
            sig = _row_sig(row, self.source_cols)
            entry = partition.entries.get(sig)
            if entry is None:
                self.serial += 1
                entry = _TopEntry(sig, row, 0, self.serial, _row_order_key(row, self.source_cols, self.order_by))
                partition.entries[sig] = entry
                heapq.heappush(partition.heap, (entry.order_key, entry.serial, sig))
            entry.count += count
        for key, partition in self.partitions.items():
            contribution = self._top_output(partition)
            for sig, (row, count) in contribution.entries.items():
                self.rows.add(row, count)

    def _parse_order_by(self, order_by):
        if not isinstance(order_by, (list, tuple)) or not order_by:
            raise SchemaError("order_by must be non-empty")
        result = []
        for item in order_by:
            if not isinstance(item, (tuple, list)) or len(item) != 2:
                raise SchemaError("invalid order_by")
            col, direction = item
            if col not in self.source_cols or not isinstance(direction, str) or direction.upper() not in {"ASC", "DESC"}:
                raise SchemaError("invalid order_by")
            result.append((col, direction.upper()))
        return result

    def _partition_key(self, row):
        return tuple(_value_key(row[c]) for c in self.partition_by)

    def _top_output(self, partition):
        result = _Bag(self.columns)
        if partition is None or self.k == 0:
            return result
        remaining = self.k
        restored = []
        while remaining > 0 and partition.heap:
            item = heapq.heappop(partition.heap)
            order_key, serial, sig = item
            entry = partition.entries.get(sig)
            if entry is None or entry.serial != serial or entry.count <= 0:
                # Lazy deletion: discard stale heap items permanently.
                continue
            restored.append(item)
            take = min(remaining, entry.count)
            result.add(entry.row, take)
            remaining -= take
        for item in restored:
            heapq.heappush(partition.heap, item)
        return result

    def apply_batch(self, source_deltas):
        source_delta = source_deltas.get(self.source, {})
        if not source_delta:
            return {}
        affected = {self._partition_key(row) for sig, (row, weight) in source_delta.items()}
        old_outputs = {key: self._top_output(self.partitions.get(key)) for key in affected}
        for sig, (row, weight) in source_deltas[self.source].items():
            key = self._partition_key(row)
            partition = self.partitions.get(key)
            if partition is None:
                partition = _TopPartition()
                self.partitions[key] = partition
            entry = partition.entries.get(sig)
            if weight < 0:
                if entry is None:
                    raise RuntimeError("top-k deletion of unknown row")
                entry.count += weight
                if entry.count == 0:
                    del partition.entries[sig]
                elif entry.count < 0:
                    raise RuntimeError("negative top-k multiplicity")
            else:
                if entry is None:
                    self.serial += 1
                    entry = _TopEntry(sig, row, 0, self.serial, _row_order_key(row, self.source_cols, self.order_by))
                    partition.entries[sig] = entry
                    heapq.heappush(partition.heap, (entry.order_key, entry.serial, sig))
                entry.count += weight
        delta = {}
        for key in affected:
            partition = self.partitions.get(key)
            new_output = self._top_output(partition)
            _delta_from_bag(delta, new_output, 1, self.columns)
            _delta_from_bag(delta, old_outputs[key], -1, self.columns)
            if partition is not None and not partition.entries:
                del self.partitions[key]
        self.rows.apply_delta(delta)
        return delta


# ---------------------------------------------------------------------------
# Recursive union (set fixed point with DRed)


class _RecursiveView(_View):
    def initialize(self):
        base = self.require_source(self.spec.get("base"))
        step = self.require_source(self.spec.get("step_right"))
        self.base_name = base
        self.step_name = step
        self.base_cols = list(self.source_columns(base))
        self.step_cols = list(self.source_columns(step))
        self.columns = list(self.base_cols)
        on = self.spec.get("on")
        if not isinstance(on, (list, tuple)) or not on:
            raise SchemaError("recursive on must be non-empty")
        self.on = []
        for pair in on:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise SchemaError("invalid recursive join pair")
            rc, sc = pair
            if rc not in self.base_cols or sc not in self.step_cols:
                raise SchemaError("unknown recursive join column")
            self.on.append((rc, sc))
        self.rec_prefix = self.spec.get("rec_prefix", "rec_")
        self.step_prefix = self.spec.get("step_prefix", "step_")
        if not isinstance(self.rec_prefix, str) or not isinstance(self.step_prefix, str):
            raise SchemaError("recursive prefixes must be strings")
        self.combined_cols = [self.rec_prefix + c for c in self.base_cols] + [self.step_prefix + c for c in self.step_cols]
        if len(set(self.combined_cols)) != len(self.combined_cols):
            raise SchemaError("recursive column collision")
        project = self.spec.get("project")
        if not isinstance(project, dict) or list(project.keys()) != self.base_cols:
            raise SchemaError("recursive project must produce exactly the base columns")
        self.project = {out: _validate_expr(expr, self.combined_cols) for out, expr in project.items()}
        max_iterations = self.spec.get("max_iterations", 1000)
        if isinstance(max_iterations, bool) or not isinstance(max_iterations, int) or max_iterations < 1:
            raise SchemaError("max_iterations must be a positive integer")
        self.max_iterations = max_iterations
        self.view_dependencies = {s for s in (base, step) if s in self.engine.views}
        self.base_bag = _Bag(self.base_cols)
        self.step_bag = _Bag(self.step_cols)
        for row, count in self.engine._iter_relation(base):
            self.base_bag.add(row, count)
        for row, count in self.engine._iter_relation(step):
            self.step_bag.add(row, count)
        self.step_index = {}
        for sig, (row, count) in self.step_bag.entries.items():
            key = self._step_key(row)
            group = self.step_index.get(key)
            if group is None:
                group = _Bag(self.step_cols)
                self.step_index[key] = group
            group.add(row, count)
        self.R = {}  # signature -> row; all multiplicities are one
        self.rows = _Bag(self.columns)
        self.adj = {}  # rec signature -> {derived signature: edge support}
        self.rev = {}  # derived signature -> {rec signature: edge support}
        self._serial = 0
        # Initial materialization is a ordinary worklist fixed point.
        for sig, (row, count) in self.base_bag.entries.items():
            if count > 0:
                self._add_initial_fact(sig, row)
        self._initial_closure()

    def _rec_key(self, row):
        return tuple(_value_key(row[rc]) for rc, _ in self.on)

    def _step_key(self, row):
        return tuple(_value_key(row[sc]) for _, sc in self.on)

    def _derive(self, rec_row, step_row):
        combined = {}
        for col in self.base_cols:
            combined[self.rec_prefix + col] = rec_row[col]
        for col in self.step_cols:
            combined[self.step_prefix + col] = step_row[col]
        return {out: _eval_expr(expr, combined) for out, expr in self.project.items()}

    def _add_edge(self, rec_sig, derived_sig, amount):
        if amount == 0:
            return
        outgoing = self.adj.get(rec_sig)
        if outgoing is None:
            outgoing = {}
            self.adj[rec_sig] = outgoing
        old = outgoing.get(derived_sig, 0) + amount
        incoming = self.rev.get(derived_sig)
        if incoming is None:
            incoming = {}
            self.rev[derived_sig] = incoming
        old_in = incoming.get(rec_sig, 0) + amount
        if old <= 0:
            if old < 0:
                raise RuntimeError("negative recursive edge support")
            outgoing.pop(derived_sig, None)
        else:
            outgoing[derived_sig] = old
        if old_in <= 0:
            if old_in < 0:
                raise RuntimeError("negative recursive reverse support")
            incoming.pop(rec_sig, None)
        else:
            incoming[rec_sig] = old_in
        if not incoming:
            self.rev.pop(derived_sig, None)

    def _generate_edges(self, rec_sig, rec_row):
        key = self._rec_key(rec_row)
        if _key_has_none(key):
            return
        group = self.step_index.get(key)
        if group is None:
            return
        for step_sig, (step_row, count) in group.entries.items():
            derived = self._derive(rec_row, step_row)
            derived_sig = _row_sig(derived, self.base_cols)
            self._add_edge(rec_sig, derived_sig, count)

    def _add_initial_fact(self, sig, row):
        if sig in self.R:
            return
        self.R[sig] = row
        self.rows.add(row, 1)
        self.adj[sig] = {}
        self._generate_edges(sig, row)

    def _initial_closure(self):
        # The queue contains facts whose outgoing edges have already been
        # generated.  A fact can be discovered through several edges; R makes
        # this a set fixed point and prevents cycles from looping forever.
        queue = deque(self.R.keys())
        queued = set(queue)
        iterations = 0
        # A worklist fact is not a fixed-point *round*.  Allow enough work for
        # large finite graphs while retaining a safety cap for pathological,
        # ever-growing derivations.
        work_limit = self.max_iterations + len(self.base_bag.entries) + len(self.step_bag.entries) + 100
        while queue:
            iterations += 1
            if iterations > work_limit:
                raise SchemaError("recursive max_iterations exceeded")
            rec_sig = queue.popleft()
            queued.discard(rec_sig)
            rec_row = self.R[rec_sig]
            # Edges were generated when the fact was added.  New facts are
            # added by _discover below, which generates their edges too.
            for derived_sig, support in list(self.adj.get(rec_sig, {}).items()):
                if support <= 0 or derived_sig in self.R:
                    continue
                # Find the derived row by deriving through one supporting edge.
                # The row is reconstructed from the rec and a matching step row.
                derived_row = self._row_for_derived_edge(rec_sig, derived_sig)
                self._add_initial_fact(derived_sig, derived_row)
                if derived_sig not in queued:
                    queue.append(derived_sig)
                    queued.add(derived_sig)

    def _row_for_derived_edge(self, rec_sig, derived_sig):
        # This method is used only during initial materialization.  Deriving
        # again is inexpensive and avoids storing a second row for every edge.
        rec_row = self.R[rec_sig]
        key = self._rec_key(rec_row)
        group = self.step_index.get(key, {})
        for step_sig, (step_row, count) in group.entries.items():
            derived = self._derive(rec_row, step_row)
            if _row_sig(derived, self.base_cols) == derived_sig:
                return derived
        raise RuntimeError("missing recursive derivation row")

    # The incremental implementation below keeps rows for newly discovered
    # facts in `new_rows`; old rows remain in R until the final delta is built.

    def _apply_relation_delta(self, bag, index, delta, columns, key_func):
        for sig, (row, weight) in delta.items():
            bag.add(row, weight)
            key = key_func(row)
            group = index.get(key)
            if group is None:
                group = _Bag(columns)
                index[key] = group
            group.add(row, weight)
            if not group.entries:
                del index[key]

    def _edge_changes_for_step_delta(self, delta):
        """Return (rec_sig, derived_sig, amount) changes for old R facts."""
        changes = []
        for step_sig, (step_row, amount) in delta.items():
            key = self._step_key(step_row)
            if _key_has_none(key):
                continue
            for rec_sig, rec_row in self.R.items():
                if self._rec_key(rec_row) != key:
                    continue
                derived = self._derive(rec_row, step_row)
                derived_sig = _row_sig(derived, self.base_cols)
                changes.append((rec_sig, derived_sig, amount, derived))
        return changes

    def _downstream(self, starts):
        """Old-R downstream closure, used to choose an over-delete region."""
        seen = set(starts)
        queue = list(starts)
        while queue:
            rec_sig = queue.pop()
            for derived_sig, support in self.adj.get(rec_sig, {}).items():
                if support > 0 and derived_sig in self.R and derived_sig not in seen:
                    seen.add(derived_sig)
                    queue.append(derived_sig)
        return seen

    def _generate_new_fact_edges(self, sig, row):
        self.adj[sig] = {}
        self._generate_edges(sig, row)

    def apply_batch(self, source_deltas):
        base_delta = source_deltas.get(self.base_name, {})
        step_delta = source_deltas.get(self.step_name, {})
        if not base_delta and not step_delta:
            return {}

        # Distinct base presence changes, based on the old internal bag.
        base_added = {}
        base_removed = set()
        for sig, (row, weight) in base_delta.items():
            old_count = self.base_bag.count(sig)
            new_count = old_count + weight
            if old_count == 0 and new_count > 0:
                base_added[sig] = row
            elif old_count > 0 and new_count == 0:
                base_removed.add(sig)

        # Compute edge support changes before mutating the old adjacency.  A
        # deleted edge is relevant only when its last supporting step row goes
        # away; duplicate step rows therefore do not cause spurious DRed.
        edge_changes = self._edge_changes_for_step_delta(step_delta)
        old_edge_support = {}
        for rec_sig, derived_sig, amount, derived_row in edge_changes:
            old_edge_support[(rec_sig, derived_sig)] = self.adj.get(rec_sig, {}).get(derived_sig, 0)
        net_edge_change = defaultdict(int)
        for rec_sig, derived_sig, amount, derived_row in edge_changes:
            net_edge_change[(rec_sig, derived_sig)] += amount
        deleted_starts = set()
        for (rec_sig, derived_sig), old_support in old_edge_support.items():
            if old_support > 0 and old_support + net_edge_change[(rec_sig, derived_sig)] == 0:
                deleted_starts.add(derived_sig)
        starts = {sig for sig in (base_removed | deleted_starts) if sig in self.R}
        overdelete = self._downstream(starts)

        # Apply relation deltas to the internal copies and indexes.  Adjacency
        # for old R is updated at the same time; it then describes the new step
        # graph for every old reachable fact.
        self._apply_relation_delta(self.base_bag, {}, base_delta, self.base_cols, self._rec_key)
        self._apply_relation_delta(self.step_bag, self.step_index, step_delta, self.step_cols, self._step_key)
        for rec_sig, derived_sig, amount, derived_row in edge_changes:
            self._add_edge(rec_sig, derived_sig, amount)

        # Bound worklist processing as a safety measure for ever-growing
        # derivations.  The engine rolls back the whole batch if this raises.
        work_limit = self.max_iterations + len(self.base_bag.entries) + len(self.step_bag.entries) + 100
        work_steps = 0

        # Facts outside the over-delete region remain supported.  Inside the
        # region, seed from current base facts and from reverse edges whose
        # source is outside the region.  Then follow current outgoing edges.
        rederived = set()
        queue = deque()

        def seed(sig):
            if sig in overdelete and sig not in rederived:
                rederived.add(sig)
                queue.append(sig)

        # A removed base fact can still be derived through another path; it is
        # not automatically a seed.
        for sig in overdelete:
            row = self.R.get(sig)
            if row is not None and self.base_bag.count(sig) > 0:
                seed(sig)
            incoming = self.rev.get(sig, {})
            for rec_sig, support in incoming.items():
                if support > 0 and rec_sig in self.R and rec_sig not in overdelete:
                    seed(sig)
                    break

        added_rows = {}
        # New base facts are not in old R and are handled by the same worklist
        # machinery after the DRed pass.
        def discover(sig, row):
            if sig in self.R and sig not in overdelete:
                return
            if sig in rederived or sig in added_rows:
                return
            if sig in overdelete:
                rederived.add(sig)
            else:
                added_rows[sig] = row
                self._generate_new_fact_edges(sig, row)
            queue.append(sig)

        # Process the rederive region.  For an old fact its adjacency already
        # exists; for a newly discovered fact it was just generated.
        while queue:
            work_steps += 1
            if work_steps > work_limit:
                raise SchemaError("recursive max_iterations exceeded")
            rec_sig = queue.popleft()
            if rec_sig in self.R:
                rec_row = self.R[rec_sig]
            else:
                rec_row = added_rows.get(rec_sig)
                if rec_row is None:
                    continue
            outgoing = self.adj.get(rec_sig, {})
            for derived_sig, support in list(outgoing.items()):
                if support <= 0:
                    continue
                if derived_sig in rederived or derived_sig in added_rows:
                    continue
                if derived_sig in self.R and derived_sig not in overdelete:
                    continue
                if derived_sig in overdelete:
                    # The row is already in old R.
                    discover(derived_sig, self.R[derived_sig])
                else:
                    derived_row = self._row_for_new_derived_edge(rec_sig, rec_row, derived_sig)
                    discover(derived_sig, derived_row)

        # Insertions can create reachability outside the over-delete region.
        # Start from new base facts and from old-R sources touched by positive
        # step deltas.  Newly discovered facts generate all their edges.
        insertion_starts = set(base_added)
        for rec_sig, derived_sig, amount, derived_row in edge_changes:
            if amount > 0 and rec_sig in self.R and rec_sig not in overdelete:
                insertion_starts.add(rec_sig)
        # Include rederived sources too; their new edges may lead outside D.
        insertion_starts.update(rederived)
        queue2 = deque()
        queued2 = set()

        def queue_insert(sig):
            if sig in queued2:
                return
            queued2.add(sig)
            queue2.append(sig)

        for sig in insertion_starts:
            if sig in added_rows or sig in rederived or (sig in self.R and sig not in overdelete):
                queue_insert(sig)
        for sig, row in base_added.items():
            if sig not in self.R and sig not in added_rows:
                added_rows[sig] = row
                self._generate_new_fact_edges(sig, row)
            if sig in added_rows or sig in rederived or (sig in self.R and sig not in overdelete):
                queue_insert(sig)

        while queue2:
            work_steps += 1
            if work_steps > work_limit:
                raise SchemaError("recursive max_iterations exceeded")
            rec_sig = queue2.popleft()
            if rec_sig in self.R:
                rec_row = self.R[rec_sig]
            else:
                rec_row = added_rows.get(rec_sig)
                if rec_row is None:
                    continue
            for derived_sig, support in list(self.adj.get(rec_sig, {}).items()):
                if support <= 0:
                    continue
                if derived_sig in self.R and derived_sig not in overdelete:
                    continue
                if derived_sig in rederived or derived_sig in added_rows:
                    continue
                if derived_sig in overdelete:
                    discover(derived_sig, self.R[derived_sig])
                else:
                    derived_row = self._row_for_new_derived_edge(rec_sig, rec_row, derived_sig)
                    discover(derived_sig, derived_row)
                if derived_sig in rederived or derived_sig in added_rows:
                    queue_insert(derived_sig)

        # Build the final set delta without copying the unchanged part of R.
        final_removed = overdelete - rederived
        # A fact in overdelete can also have been added by insertion logic only
        # through rederived, so this is sufficient.
        delta = {}
        for sig in final_removed:
            _delta_add(delta, self.R[sig], -1, self.columns)
        for sig, row in added_rows.items():
            _delta_add(delta, row, 1, self.columns)
        # Rederived facts were never removed from the old output in the final
        # set; no delta is needed for them.
        # Update R and adjacency to the final active set.
        for sig in final_removed:
            del self.R[sig]
            self._remove_active_edges(sig)
        for sig in rederived:
            if sig not in self.R:
                # This case is not expected (overdelete is a subset of R), but
                # keep the representation robust.
                self.R[sig] = self.rows.entries.get(sig, [None, 1])[0]
        for sig, row in added_rows.items():
            self.R[sig] = row
        self.rows.apply_delta(delta)
        return delta

    def _row_for_new_derived_edge(self, rec_sig, rec_row, derived_sig):
        key = self._rec_key(rec_row)
        group = self.step_index.get(key, {})
        for step_sig, (step_row, count) in group.entries.items():
            derived = self._derive(rec_row, step_row)
            if _row_sig(derived, self.base_cols) == derived_sig:
                return derived
        raise RuntimeError("missing recursive derivation row")

    def _remove_active_edges(self, rec_sig):
        outgoing = self.adj.pop(rec_sig, {})
        for derived_sig, support in outgoing.items():
            incoming = self.rev.get(derived_sig)
            if incoming is None:
                continue
            new_support = incoming.get(rec_sig, 0) - support
            if new_support <= 0:
                incoming.pop(rec_sig, None)
            else:
                incoming[rec_sig] = new_support
            if not incoming:
                self.rev.pop(derived_sig, None)


# ---------------------------------------------------------------------------
# Engine public methods


class IVMEngine:
    def __init__(self):
        self.tables = {}
        self.views = {}
        self.version = 0
        self._next_view_seq = 0
        self._topo = []
        self._subscribers = {}
        self._next_sub_id = 1

    def _all_relations(self):
        return set(self.tables) | set(self.views)

    def _relation_columns(self, name):
        if name in self.tables:
            return list(self.tables[name].columns)
        if name in self.views:
            return list(self.views[name].columns)
        raise SchemaError("unknown relation: %r" % (name,))

    def _relation_count(self, name, sig):
        if name in self.tables:
            return 1 if sig in self.tables[name].signatures else 0
        return self.views[name].rows.count(sig)

    def _iter_relation(self, name):
        if name in self.tables:
            return [(row, 1) for row in self.tables[name].rows.values()]
        if name in self.views:
            return [(row, count) for row, count in self.views[name].rows.entries.values()]
        raise SchemaError("unknown relation: %r" % (name,))

    @staticmethod
    def _validate_relation_name(name):
        if not isinstance(name, str) or name == "":
            raise SchemaError("relation name must be a non-empty string")

    def create_table(self, name: str, columns: list[str], primary_key: str) -> None:
        self._validate_relation_name(name)
        if name in self.tables or name in self.views:
            raise SchemaError("table/view already exists")
        if not isinstance(columns, (list, tuple)) or not columns:
            raise SchemaError("columns must be non-empty")
        if any(not isinstance(c, str) or c == "" for c in columns) or len(set(columns)) != len(columns):
            raise SchemaError("invalid or duplicate columns")
        if not isinstance(primary_key, str) or primary_key not in columns:
            raise SchemaError("primary key is not a column")
        self.tables[name] = _BaseTable(name, columns, primary_key)

    def table_columns(self, name: str) -> list[str]:
        if not isinstance(name, str) or name not in self.tables:
            raise SchemaError("unknown table")
        return list(self.tables[name].columns)

    def view_columns(self, name: str) -> list[str]:
        if not isinstance(name, str) or name not in self.views:
            raise SchemaError("unknown view")
        return list(self.views[name].columns)

    def create_view(self, name: str, spec: dict[str, Any]) -> None:
        self._validate_relation_name(name)
        if name in self.tables or name in self.views:
            raise SchemaError("table/view already exists")
        if not isinstance(spec, dict) or "op" not in spec:
            raise SchemaError("view spec must be a dict with op")
        op = spec["op"]
        if op == "filter":
            view = _FilterView(self, name, spec)
        elif op == "project":
            view = _ProjectView(self, name, spec)
        elif op == "distinct":
            view = _DistinctView(self, name, spec)
        elif op == "join":
            view = _JoinView(self, name, spec)
        elif op == "aggregate":
            view = _AggregateView(self, name, spec)
        elif op == "union_all":
            view = _UnionView(self, name, spec)
        elif op == "recursive_union":
            view = _RecursiveView(self, name, spec)
        elif op == "window":
            view = _WindowView(self, name, spec)
        elif op == "top_k":
            view = _TopKView(self, name, spec)
        else:
            raise SchemaError("invalid view operator")
        view.initialize()
        self.views[name] = view
        self._topo.append(name)
        for dependency in view.view_dependencies:
            self.views[dependency].dependents.add(name)

    def drop_view(self, name: str) -> None:
        if not isinstance(name, str) or name not in self.views:
            raise SchemaError("unknown view")
        if self.views[name].dependents:
            raise DependencyError("view is still depended upon")
        view = self.views[name]
        for dependency in view.view_dependencies:
            if dependency in self.views:
                self.views[dependency].dependents.discard(name)
        del self.views[name]
        self._topo.remove(name)
        for sub_id in [sid for sid, (view_name, callback) in self._subscribers.items() if view_name == name]:
            del self._subscribers[sub_id]

    def subscribe(self, view_name: str, callback):
        if not isinstance(view_name, str) or view_name not in self.views:
            raise SchemaError("unknown view")
        if not callable(callback):
            raise SchemaError("subscriber callback must be callable")
        sub_id = self._next_sub_id
        self._next_sub_id += 1
        self._subscribers[sub_id] = (view_name, callback)
        return sub_id

    def unsubscribe(self, sub_id: int) -> None:
        try:
            known = sub_id in self._subscribers
        except TypeError:
            known = False
        if not known:
            raise KeyError(sub_id)
        del self._subscribers[sub_id]

    def _normalize_insert(self, table, row):
        if not isinstance(row, dict):
            raise SchemaError("insert row must be a dict")
        unknown = set(row) - set(table.columns)
        if unknown:
            raise SchemaError("unknown insert column")
        if table.primary_key not in row or row[table.primary_key] is None:
            raise ConstraintError("primary key must be present and non-None")
        result = {c: copy.deepcopy(row.get(c)) for c in table.columns}
        return result

    def _restore_base_rows(self, touched):
        for table_name, rows in touched.items():
            table = self.tables[table_name]
            for pk_key, old_row in rows.items():
                current_row = table.rows.get(pk_key)
                if current_row is not None:
                    current_sig = _row_sig(current_row, table.columns)
                    if table.signatures.get(current_sig) == pk_key:
                        del table.signatures[current_sig]
                if old_row is None:
                    table.rows.pop(pk_key, None)
                else:
                    table.rows[pk_key] = old_row
                    table.signatures[_row_sig(old_row, table.columns)] = pk_key

    def _rebuild_views_after_rollback(self):
        """Recompute the pre-batch views after an exceptional maintenance error.

        This path is not used for successful batches.  It makes the public
        atomicity guarantee hold even for a data evaluation or safety-limit
        error raised by a view operator.
        """
        backup = IVMEngine()
        for table_name, table in self.tables.items():
            backup.create_table(table_name, table.columns, table.primary_key)
            backup.tables[table_name].rows = copy.deepcopy(table.rows)
            backup.tables[table_name].reindex_signatures()
        for view_name in self._topo:
            backup.create_view(view_name, self.views[view_name].spec)
        self.views = backup.views
        self._topo = backup._topo
        for view in self.views.values():
            view.engine = self

    def apply_batch(self, ops: list[tuple]) -> int:
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be a list")
        touched = defaultdict(dict)  # table -> pk key -> old row (None if absent)
        try:
            for op in ops:
                if not isinstance(op, (tuple, list)) or not op:
                    raise SchemaError("invalid operation")
                tag = op[0]
                if tag == "insert":
                    if len(op) != 3:
                        raise SchemaError("invalid insert operation")
                    _, table_name, row = op
                    if not isinstance(table_name, str) or table_name not in self.tables:
                        raise SchemaError("unknown table")
                    table = self.tables[table_name]
                    new_row = self._normalize_insert(table, row)
                    pk = new_row[table.primary_key]
                    pk_key = _value_key(pk)
                    if pk_key in table.rows:
                        raise ConstraintError("duplicate primary key")
                    if pk_key not in touched[table_name]:
                        touched[table_name][pk_key] = copy.deepcopy(table.rows.get(pk_key))
                    table.rows[pk_key] = new_row
                    table.signatures[_row_sig(new_row, table.columns)] = pk_key
                elif tag == "update":
                    if len(op) != 4:
                        raise SchemaError("invalid update operation")
                    _, table_name, pk, updates = op
                    if not isinstance(table_name, str) or table_name not in self.tables:
                        raise SchemaError("unknown table")
                    table = self.tables[table_name]
                    if not isinstance(updates, dict):
                        raise SchemaError("updates must be a dict")
                    if set(updates) - set(table.columns):
                        raise SchemaError("unknown update column")
                    pk_key = _value_key(pk)
                    old_row = table.rows.get(pk_key)
                    if old_row is None:
                        raise ConstraintError("unknown primary key")
                    if table.primary_key in updates and not _values_equal(updates[table.primary_key], pk):
                        raise ConstraintError("cannot modify primary key")
                    if pk_key not in touched[table_name]:
                        touched[table_name][pk_key] = copy.deepcopy(old_row)
                    new_row = copy.deepcopy(old_row)
                    for col, value in updates.items():
                        new_row[col] = copy.deepcopy(value)
                    old_sig = _row_sig(old_row, table.columns)
                    new_sig = _row_sig(new_row, table.columns)
                    if old_sig != new_sig:
                        if table.signatures.get(old_sig) == pk_key:
                            del table.signatures[old_sig]
                        table.signatures[new_sig] = pk_key
                    table.rows[pk_key] = new_row
                elif tag == "delete":
                    if len(op) != 3:
                        raise SchemaError("invalid delete operation")
                    _, table_name, pk = op
                    if not isinstance(table_name, str) or table_name not in self.tables:
                        raise SchemaError("unknown table")
                    table = self.tables[table_name]
                    pk_key = _value_key(pk)
                    if pk_key not in table.rows:
                        raise ConstraintError("unknown primary key")
                    if pk_key not in touched[table_name]:
                        touched[table_name][pk_key] = copy.deepcopy(table.rows[pk_key])
                    old_sig = _row_sig(table.rows[pk_key], table.columns)
                    if table.signatures.get(old_sig) == pk_key:
                        del table.signatures[old_sig]
                    del table.rows[pk_key]
                else:
                    raise SchemaError("unknown operation")
        except Exception:
            self._restore_base_rows(touched)
            raise

        # Compute the net base transition.  No view has been touched yet.
        deltas = {}
        for table_name, rows in touched.items():
            table = self.tables[table_name]
            delta = {}
            for pk_key, old_row in rows.items():
                new_row = table.rows.get(pk_key)
                if old_row is None and new_row is not None:
                    _delta_add(delta, new_row, 1, table.columns)
                elif old_row is not None and new_row is None:
                    _delta_add(delta, old_row, -1, table.columns)
                elif old_row is not None and new_row is not None:
                    if _row_sig(old_row, table.columns) != _row_sig(new_row, table.columns):
                        _delta_add(delta, old_row, -1, table.columns)
                        _delta_add(delta, new_row, 1, table.columns)
            if delta:
                deltas[table_name] = delta

        view_deltas = {}
        # Include both base-table deltas and deltas emitted by upstream views.
        # Updating this mapping as we walk the topological order is what makes
        # chains and diamond DAGs propagate correctly.
        all_deltas = dict(deltas)
        # Creation order is a topological order because every source of a new
        # view must already exist.  Keep an explicit check for safety.
        try:
            for view_name in self._topo:
                view = self.views[view_name]
                source_deltas = {}
                if view.op == "recursive_union":
                    source_deltas[view.base_name] = all_deltas.get(view.base_name, {})
                    source_deltas[view.step_name] = all_deltas.get(view.step_name, {})
                elif isinstance(view, _JoinView):
                    source_deltas[view.left] = all_deltas.get(view.left, {})
                    source_deltas[view.right] = all_deltas.get(view.right, {})
                elif isinstance(view, _UnionView):
                    for source in view.sources:
                        source_deltas[source] = all_deltas.get(source, {})
                else:
                    source_deltas[view.source] = all_deltas.get(view.source, {})
                view_deltas[view_name] = view.apply_batch(source_deltas)
                all_deltas[view_name] = view_deltas[view_name]
        except Exception:
            # No view notification has been sent yet.  Restore the base rows
            # and reconstruct the old materialized state before propagating the
            # exception, preserving the batch atomicity guarantee.
            self._restore_base_rows(touched)
            self._rebuild_views_after_rollback()
            raise

        self.version += 1

        # Notifications are delayed until every view has committed.  Each view
        # gets one coalesced payload per subscriber, upstream before downstream.
        for view_name in self._topo:
            delta = view_deltas.get(view_name, {})
            if not delta:
                continue
            subscribers = [(sid, cb) for sid, (vn, cb) in self._subscribers.items() if vn == view_name]
            if not subscribers:
                continue
            entries = sorted(delta.items(), key=lambda item: repr(item[0]))
            for sid, callback in subscribers:
                payload = [(weight, _copy_row(row)) for sig, (row, weight) in entries if weight != 0]
                callback(view_name, payload)
        return self.version

    def query_view(self, name: str, order_by: list[tuple[str, str]] | None = None, limit: int | None = None) -> list[dict[str, Any]]:
        if not isinstance(name, str) or name not in self.views:
            raise SchemaError("unknown view")
        view = self.views[name]
        if order_by is None:
            parsed_order = []
        else:
            if not isinstance(order_by, (list, tuple)):
                raise SchemaError("invalid order_by")
            parsed_order = []
            for item in order_by:
                if not isinstance(item, (tuple, list)) or len(item) != 2:
                    raise SchemaError("invalid order_by")
                col, direction = item
                if col not in view.columns or not isinstance(direction, str) or direction.upper() not in {"ASC", "DESC"}:
                    raise SchemaError("invalid order_by")
                parsed_order.append((col, direction.upper()))
        if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit < 0):
            raise SchemaError("invalid limit")
        if limit == 0:
            return []
        if parsed_order:
            entries = sorted(view.rows.entries.values(), key=lambda entry: _row_order_key(entry[0], view.columns, parsed_order))
        else:
            # A deterministic schema-order fallback; no ordering is implied by
            # the API when order_by is omitted.
            entries = sorted(view.rows.entries.values(), key=lambda entry: _row_order_key(entry[0], view.columns, []))
        result = []
        for row, count in entries:
            for _ in range(count):
                result.append(_copy_row(row))
                if limit is not None and len(result) >= limit:
                    return result
        return result


# Any is only used in annotations; importing it here keeps the public module
# friendly to callers using `from ivm_engine import *` on older Python versions.
from typing import Any


__all__ = ["IVMEngine", "IVMError", "SchemaError", "ConstraintError", "DependencyError"]
