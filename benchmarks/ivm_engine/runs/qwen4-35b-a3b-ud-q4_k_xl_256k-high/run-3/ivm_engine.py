"""Incremental View Maintenance (IVM) Engine.

Maintains arbitrary DAGs of relational materialized views incrementally in
O(delta) work per mutation batch.  Pure Python 3 standard library.

Design overview
---------------
* Every base table and view materializes a *bag* (multiset) of rows stored as
  ``dict[rowkey -> [values, count]]`` where ``rowkey`` is a tuple of
  type-safe key wrappers (bools are wrapped so ``True != 1`` while
  ``1 == 1.0``).  Rowkeys are bijective with value tuples, so any node can
  recover row values from a rowkey alone.
* Each committed batch is processed in two phases:
    1. validate/plan all ops against a lightweight scratch overlay (atomic;
       nothing mutates if any op fails),
    2. apply ops, compute the *net* row-level delta per touched base table,
       then walk the view DAG in topological order, feeding each view the
       coalesced net deltas of its upstream sources and collecting its own
       net output delta.
* Because every node's state is kept consistent with its sources and deltas
  are *net* changes (not raw events), sequential topological application
  yields exact post-batch state with no double counting or drift, even for
  diamonds, self-joins, multi-level chains and cyclic ``recursive_union``
  graphs (handled with DRed delete-and-rederive).
"""

from __future__ import annotations

import bisect
import heapq
import itertools
from collections import defaultdict

__all__ = [
    "IVMEngine",
    "IVMError",
    "SchemaError",
    "ConstraintError",
    "DependencyError",
]


# --------------------------------------------------------------------------
# Exceptions
# --------------------------------------------------------------------------

class IVMError(Exception):
    """Base exception for all IVM errors."""


class SchemaError(IVMError):
    """Invalid table/view name, duplicate, unknown symbol, bad syntax, ..."""


class ConstraintError(IVMError):
    """Primary-key / uniqueness constraint violation."""


class DependencyError(IVMError):
    """Attempted to drop a view other views still depend on."""


# --------------------------------------------------------------------------
# Type-safe value semantics
# --------------------------------------------------------------------------
# bool is distinct from int/float (True != 1, False != 0), while int and
# float compare numerically (1 == 1.0, -0.0 == 0.0).  None never equals
# anything (SQL NULL semantics for equality).

class _BKey:
    """Hashable wrapper making bools distinct from every other value."""
    __slots__ = ("v",)

    def __init__(self, v):
        self.v = v

    def __eq__(self, other):
        return isinstance(other, _BKey) and self.v == other.v

    def __lt__(self, other):
        if isinstance(other, _BKey):
            return self.v < other.v
        return NotImplemented

    def __le__(self, other):
        if isinstance(other, _BKey):
            return self.v <= other.v
        return NotImplemented

    def __gt__(self, other):
        if isinstance(other, _BKey):
            return self.v > other.v
        return NotImplemented

    def __ge__(self, other):
        if isinstance(other, _BKey):
            return self.v >= other.v
        return NotImplemented

    def __hash__(self):
        return hash(("__ivm_bool__", self.v))

    def __repr__(self):  # pragma: no cover - debugging aid
        return "BKey(%r)" % (self.v,)


def vkey(v):
    """Map a raw value to its hashable/equatable key form."""
    if v is None:
        return None
    if isinstance(v, bool):
        return _BKey(v)
    return v


def unkey(k):
    """Inverse of :func:`vkey` applied elementwise to a rowkey."""
    return tuple(x.v if type(x) is _BKey else x for x in k)


def veq(a, b):
    """Type-safe equality: bool != int/float, None never equals anything."""
    if a is None or b is None:
        return False
    if isinstance(a, bool) is not isinstance(b, bool):
        return False
    return a == b


def vhash(v):
    return hash(vkey(v))


# --------------------------------------------------------------------------
# Deterministic total ordering (standard ordering rule)
# --------------------------------------------------------------------------
# Sort key per (col, direction):
#   ASC : None LAST, then type rank (bool < numeric < str < other), value
#   DESC: None FIRST, then reversed type rank / value
# Ties are broken by remaining columns in schema order ASC (None last), so
# results are fully deterministic.

class _Rev:
    """Reverse-comparison wrapper used inside sort keys for DESC columns."""
    __slots__ = ("v",)

    def __init__(self, v):
        self.v = v

    def __lt__(self, o):
        return self.v > o.v

    def __le__(self, o):
        return self.v <= o.v

    def __gt__(self, o):
        return self.v < o.v

    def __ge__(self, o):
        return self.v >= o.v

    def __eq__(self, o):
        return self.v == o.v


def _vpart(v):
    """(type_rank, comparable_value) for a non-None value."""
    if isinstance(v, bool):
        return (0, int(v))
    if isinstance(v, (int, float)):
        return (1, v)
    if isinstance(v, str):
        return (2, v)
    return (3, repr(v))


def _col_key(v, asc):
    if v is None:
        # ASC: None last (flag 1); DESC: None first (flag 0, rank -1 so it
        # never collides with the bool rank 0 third-slot comparison)
        return (1, 0, 0) if asc else (0, -1, 0)
    rank, val = _vpart(v)
    if asc:
        return (0, rank, val)
    return (0, rank, _Rev(val))


def make_sort_key(columns, order_by, extra_order=None):
    """Build a ``key=`` function for rows (dicts) over ``columns``.

    ``order_by`` is a list of ``(col, dir)``; ``extra_order`` (if given) is
    appended as additional ASC tie-breakers (used for the deterministic
    "remaining columns" rule).  Returns ``(keyfunc, col_index_list)``.
    """
    keys = []
    for col, direction in order_by:
        asc = direction.upper() == "ASC"
        keys.append((col, asc))
    if extra_order:
        keys.extend((c, True) for c in extra_order)
    idx = [columns.index(c) for c, _ in keys]
    names = [c for c, _ in keys]
    asc_flags = [a for _, a in keys]

    def keyf(row):
        return tuple(_col_key(row[c], a) for c, a in zip(names, asc_flags))

    return keyf, idx


def sort_rows(rows, columns, order_by, extra_tiebreak=True):
    """Sort a list of row dicts using the standard ordering rule."""
    used = {c for c, _ in order_by}
    extra = [c for c in columns if c not in used] if extra_tiebreak else None
    keyf, _ = make_sort_key(columns, order_by, extra)
    return sorted(rows, key=keyf)


def _norm_order_by(order_by, columns, cidx, what):
    """Validate/normalize an order_by spec into [(col, 'ASC'|'DESC'), ...]."""
    if not isinstance(order_by, (list, tuple)) or len(order_by) == 0:
        raise SchemaError("%s 'order_by' must be a non-empty list" % what)
    out = []
    for entry in order_by:
        if not isinstance(entry, (tuple, list)) or len(entry) != 2:
            raise SchemaError(
                "%s 'order_by' entries must be (col, direction) pairs" % what)
        col, direction = entry
        if col not in cidx:
            raise SchemaError("%s 'order_by' references unknown column %r"
                              % (what, col))
        if not isinstance(direction, str) or direction.upper() not in ("ASC", "DESC"):
            raise SchemaError("%s 'order_by' direction must be ASC or DESC, got %r"
                              % (what, direction))
        out.append((col, direction.upper()))
    return out


def _norm_partition_by(partition_by, columns, cidx, what):
    if not isinstance(partition_by, (list, tuple)):
        raise SchemaError("%s 'partition_by' must be a list" % what)
    out = []
    for c in partition_by:
        if c not in cidx:
            raise SchemaError("%s 'partition_by' references unknown column %r"
                              % (what, c))
        out.append(cidx[c])
    return out


def _make_row_keyfn(src_columns, src_cidx, order_by):
    """Build keyfn(values_tuple) implementing the standard ordering rule
    (order_by columns + deterministic tie-break by remaining source columns
    ASC, None last)."""
    ob = [(src_cidx[c], d == "ASC") for c, d in order_by]
    used = {c for c, _ in order_by}
    extra = [src_cidx[c] for c in src_columns if c not in used]

    def keyf(values):
        ks = [_col_key(values[i], a) for i, a in ob]
        ks.extend(_col_key(values[i], True) for i in extra)
        return tuple(ks)

    return keyf


# --------------------------------------------------------------------------
# Predicates / expressions
# --------------------------------------------------------------------------

VALID_PRED_OPS = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}
_ARITH_OPS = {"add", "sub", "mul", "div"}


def _norm_pred_op(op):
    if not isinstance(op, str):
        raise SchemaError("predicate operator must be a string, got %r" % (op,))
    o = op.strip()
    if o in VALID_PRED_OPS:
        return o
    raise SchemaError("invalid predicate operator %r" % (op,))


def eval_pred(value, op, val):
    """SQL NULL-semantics predicate evaluation on a single value."""
    if op == "IS NULL":
        return value is None
    if op == "IS NOT NULL":
        return value is not None
    if value is None or val is None:
        return False
    if isinstance(value, bool) is not isinstance(val, bool):
        return False
    try:
        if op == "=":
            return value == val
        if op == "!=":
            return value != val
        if op == "<":
            return value < val
        if op == "<=":
            return value <= val
        if op == ">":
            return value > val
        if op == ">=":
            return value >= val
        if op == "IN":
            if isinstance(val, (str, bytes)) or not hasattr(val, "__iter__"):
                raise SchemaError("'IN' requires an iterable value, got %r" % (val,))
            for item in val:
                if veq(value, item):
                    return True
            return False
    except TypeError:
        # incomparable types (e.g. str < int) never match
        return False
    raise SchemaError("invalid predicate operator %r" % (op,))


def _norm_expr(e):
    """Normalize an expression to a nested tuple; validate recursively."""
    if isinstance(e, str):
        return ("col", e)
    if isinstance(e, (tuple, list)):
        if len(e) == 0:
            raise SchemaError("empty expression")
        tag = e[0]
        if not isinstance(tag, str):
            raise SchemaError("invalid expression tag %r" % (tag,))
        if tag == "col":
            if len(e) != 2:
                raise SchemaError("('col', name) expects exactly 1 argument")
            return ("col", e[1])
        if tag == "lit":
            if len(e) != 2:
                raise SchemaError("('lit', value) expects exactly 1 argument")
            return ("lit", e[1])
        if tag in _ARITH_OPS:
            if len(e) != 3:
                raise SchemaError("%s expects exactly 2 arguments" % tag)
            return (tag, _norm_expr(e[1]), _norm_expr(e[2]))
        if tag == "coalesce":
            if len(e) < 2:
                raise SchemaError("coalesce expects at least 1 argument")
            return ("coalesce",) + tuple(_norm_expr(x) for x in e[1:])
        raise SchemaError("invalid expression operator %r" % (tag,))
    raise SchemaError("invalid expression %r" % (e,))


def _num(v):
    # bools are not numbers here
    return v is not None and not isinstance(v, bool) and isinstance(v, (int, float))


def eval_expr(expr, row_get):
    """Evaluate a normalized expression; ``row_get(col)`` fetches a value."""
    tag = expr[0]
    if tag == "col":
        return row_get(expr[1])
    if tag == "lit":
        return expr[1]
    if tag in _ARITH_OPS:
        a = eval_expr(expr[1], row_get)
        b = eval_expr(expr[2], row_get)
        if a is None or b is None:
            return None
        if not (_num(a) and _num(b)):
            return None
        if tag == "add":
            return a + b
        if tag == "sub":
            return a - b
        if tag == "mul":
            return a * b
        # div
        if b == 0:
            return None
        return a / b
    if tag == "coalesce":
        for sub in expr[1:]:
            v = eval_expr(sub, row_get)
            if v is not None:
                return v
        return None
    raise SchemaError("invalid expression operator %r" % (tag,))


def expr_columns(expr):
    """Set of source columns referenced by a normalized expression."""
    tag = expr[0]
    if tag == "col":
        return {expr[1]}
    if tag == "lit":
        return set()
    if tag == "coalesce":
        out = set()
        for sub in expr[1:]:
            out |= expr_columns(sub)
        return out
    return expr_columns(expr[1]) | expr_columns(expr[2])


# --------------------------------------------------------------------------
# Node base: bag (multiset) storage
# --------------------------------------------------------------------------

class _Node:
    """Common state for base tables and materialized views."""

    kind = "node"

    def __init__(self, engine, name, columns):
        self.engine = engine
        self.name = name
        self.columns = list(columns)
        self._cidx = {c: i for i, c in enumerate(self.columns)}
        # bag: rowkey -> [values_tuple, count]
        self.bag = {}
        # sources this node reads from (tables or other views)
        self.sources = []
        # views that read from this node
        self.dependents = []
        # per-batch net deltas flowing INTO this node (list parallel to sources)
        self.delta_in = None
        # per-batch net delta produced by this node (rowkey -> weight)
        self.delta_out = None
        self.version = 0  # last batch version that changed this node

    # -- bag helpers -------------------------------------------------------

    def _get(self, rowkey):
        ent = self.bag.get(rowkey)
        return None if ent is None else ent[1]

    def _put(self, rowkey, values, count):
        self.bag[rowkey] = [values, count]

    def _add(self, rowkey, values, weight):
        """Add ``weight`` copies of ``values`` under ``rowkey``; prune at 0."""
        ent = self.bag.get(rowkey)
        if ent is None:
            if weight > 0:
                self.bag[rowkey] = [values, weight]
            return
        c = ent[1] + weight
        if c > 0:
            ent[1] = c
        else:
            del self.bag[rowkey]

    def row_dicts(self):
        """Fresh list of dict copies for every bag entry (multiplicity copies)."""
        cols = self.columns
        out = []
        for values, count in self.bag.values():
            d = dict(zip(cols, values))
            for _ in range(count):
                out.append(dict(d))
        return out

    def total_rows(self):
        return sum(ent[1] for ent in self.bag.values())


class _Table(_Node):
    kind = "table"

    def __init__(self, engine, name, columns, primary_key):
        super().__init__(engine, name, columns)
        self.primary_key = primary_key
        self.pk_idx = columns.index(primary_key)
        # pk key -> rowkey
        self.by_pk = {}

    def make_rowkey(self, values):
        return tuple(vkey(v) for v in values)

    def insert_row(self, values):
        rk = self.make_rowkey(values)
        pk = vkey(values[self.pk_idx])
        self.bag[rk] = [tuple(values), 1]
        self.by_pk[pk] = rk

    def remove_row(self, pk_key):
        rk = self.by_pk.pop(pk_key)
        del self.bag[rk]

    def set_row(self, pk_key, values):
        """Replace the row with the given PK (PK value itself unchanged)."""
        old_rk = self.by_pk[pk_key]
        new_rk = self.make_rowkey(values)
        del self.bag[old_rk]
        ent = self.bag.get(new_rk)
        if ent is None:
            self.bag[new_rk] = [tuple(values), 1]
        else:
            ent[1] += 1
        self.by_pk[pk_key] = new_rk

    def get_by_pk(self, pk_key):
        rk = self.by_pk.get(pk_key)
        return None if rk is None else self.bag[rk][0]

    def snapshot(self):
        return dict(self.bag)


# --------------------------------------------------------------------------
# Simple views
# --------------------------------------------------------------------------

class _FilterView(_Node):
    kind = "filter"

    def __init__(self, engine, name, source, where):
        super().__init__(engine, name, source.columns)
        self.source_node = source
        self.sources = [source]
        # list of (col_index, pred_op, val)
        self.preds = []
        for col, op, val in where:
            self.preds.append((source._cidx[col], _norm_pred_op(op), val))

    def _matches(self, values):
        for i, op, val in self.preds:
            if not eval_pred(values[i], op, val):
                return False
        return True

    def materialize(self):
        src = self.source_node
        bag = self.bag
        for rk, (values, count) in src.bag.items():
            if self._matches(values):
                ent = bag.get(rk)
                if ent is None:
                    bag[rk] = [values, count]
                else:
                    ent[1] += count

    def update(self, deltas):
        delta = deltas[0]
        src = self.source_node
        out = {}
        for rk, w in delta.items():
            if w == 0:
                continue
            values = src.bag[rk][0] if rk in src.bag else unkey(rk)
            if self._matches(values):
                self._add(rk, values, w)
                out[rk] = out.get(rk, 0) + w
        self.delta_out = out


class _ProjectView(_Node):
    kind = "project"

    def __init__(self, engine, name, source, columns_spec):
        # output columns = list(columns_spec) preserving insertion order
        super().__init__(engine, name, list(columns_spec))
        self.source_node = source
        self.sources = [source]
        self.exprs = []  # list of normalized expressions (col refs as indices)
        src_cols = set(source.columns)
        src_idx = source._cidx
        for out_col, raw in columns_spec.items():
            ne = _norm_expr(raw)
            refs = expr_columns(ne)
            unknown = refs - src_cols
            if unknown:
                raise SchemaError(
                    "project %r references unknown column(s) %s"
                    % (name, sorted(unknown)))
            self.exprs.append(_rewrite_cols(ne, src_idx))

    def _eval(self, expr, values):
        tag = expr[0]
        if tag == "idx":
            return values[expr[1]]
        if tag == "lit":
            return expr[1]
        if tag in _ARITH_OPS:
            a = self._eval(expr[1], values)
            b = self._eval(expr[2], values)
            if a is None or b is None:
                return None
            if not (_num(a) and _num(b)):
                return None
            if tag == "add":
                return a + b
            if tag == "sub":
                return a - b
            if tag == "mul":
                return a * b
            if b == 0:
                return None
            return a / b
        if tag == "coalesce":
            for sub in expr[1:]:
                v = self._eval(sub, values)
                if v is not None:
                    return v
            return None
        raise SchemaError("invalid expression operator %r" % (tag,))

    def _eval_all(self, values):
        return tuple(self._eval(e, values) for e in self.exprs)

    def materialize(self):
        src = self.source_node
        bag = self.bag
        for values, count in src.bag.values():
            ovals = self._eval_all(values)
            ork = tuple(vkey(v) for v in ovals)
            ent = bag.get(ork)
            if ent is None:
                bag[ork] = [ovals, count]
            else:
                ent[1] += count

    def update(self, deltas):
        delta = deltas[0]
        src = self.source_node
        out = {}
        for rk, w in delta.items():
            if w == 0:
                continue
            values = src.bag[rk][0] if rk in src.bag else unkey(rk)
            ovals = self._eval_all(values)
            ork = tuple(vkey(v) for v in ovals)
            self._add(ork, ovals, w)
            out[ork] = out.get(ork, 0) + w
        self.delta_out = out


def _rewrite_cols(ne, src_idx):
    """Recursively rewrite ('col', name) -> ('idx', position)."""
    tag = ne[0]
    if tag == "col":
        return ("idx", src_idx[ne[1]])
    if tag == "lit":
        return ne
    if tag == "coalesce":
        return ("coalesce",) + tuple(_rewrite_cols(s, src_idx) for s in ne[1:])
    return (tag, _rewrite_cols(ne[1], src_idx), _rewrite_cols(ne[2], src_idx))


class _DistinctView(_Node):
    kind = "distinct"

    def __init__(self, engine, name, source):
        super().__init__(engine, name, source.columns)
        self.source_node = source
        self.sources = [source]
        # mirror of source bag: rowkey -> [values, count]
        self.src = {}

    def materialize(self):
        src = self.source_node
        for rk, (values, count) in src.bag.items():
            self.src[rk] = [values, count]
            if count > 0:
                self.bag[rk] = [values, 1]

    def update(self, deltas):
        delta = deltas[0]
        out = {}
        for rk, w in delta.items():
            if w == 0:
                continue
            ent = self.src.get(rk)
            old = 0 if ent is None else ent[1]
            values = ent[0] if ent is not None else unkey(rk)
            new = old + w
            if new > 0:
                if ent is None:
                    self.src[rk] = [values, new]
                else:
                    ent[1] = new
                if old == 0:
                    self.bag[rk] = [values, 1]
                    out[rk] = out.get(rk, 0) + 1
            else:
                if ent is not None:
                    del self.src[rk]
                if old > 0:
                    if rk in self.bag:
                        del self.bag[rk]
                    out[rk] = out.get(rk, 0) - 1
        self.delta_out = out


class _UnionAllView(_Node):
    kind = "union_all"

    def __init__(self, engine, name, sources):
        if len(sources) < 2:
            raise SchemaError("union_all requires at least 2 sources")
        cols0 = sources[0].columns
        for s in sources[1:]:
            if s.columns != cols0:
                raise SchemaError(
                    "union_all sources must have identical ordered columns: "
                    "%s vs %s" % (cols0, s.columns))
        super().__init__(engine, name, cols0)
        self.source_nodes = list(sources)
        self.sources = list(sources)

    def materialize(self):
        for s in self.source_nodes:
            for rk, (values, count) in s.bag.items():
                ent = self.bag.get(rk)
                if ent is None:
                    self.bag[rk] = [values, count]
                else:
                    ent[1] += count

    def update(self, deltas):
        out = {}
        for delta in deltas:
            for rk, w in delta.items():
                if w == 0:
                    continue
                values = unkey(rk)
                self._add(rk, values, w)
                out[rk] = out.get(rk, 0) + w
        self.delta_out = out


# --------------------------------------------------------------------------
# Join views (inner / left / semi / anti)
# --------------------------------------------------------------------------
# Incremental strategy for a batch with left-delta dL and right-delta dR:
#   out(newL, newR) - out(oldL, oldR)
#     = [effect of dL against OLD right index]      (step 1)
#     + [effect of dR against NEW left mirror]      (step 2)
# which is an exact algebraic decomposition (no double counting).  Match
# existence is uniform per join-key equivalence class (sumR / sumL totals),
# so membership flips for left/semi/anti joins are handled per affected
# class in O(class size) only when the 0-boundary is actually crossed.

class _JoinView(_Node):
    kind = "join"

    def __init__(self, engine, name, left, right, on, how, left_prefix,
                 right_prefix):
        if how not in ("inner", "left", "semi", "anti"):
            raise SchemaError("invalid join type %r" % (how,))
        if not isinstance(on, (list, tuple)) or len(on) == 0:
            raise SchemaError("join 'on' must be a non-empty list of pairs")
        pairs = []
        for pair in on:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise SchemaError("join 'on' entries must be (left_col, right_col) pairs")
            lc, rc = pair
            if lc not in left._cidx:
                raise SchemaError("join left column %r not found in %s" % (lc, left.name))
            if rc not in right._cidx:
                raise SchemaError("join right column %r not found in %s" % (rc, right.name))
            pairs.append((lc, rc))
        lcols = [left_prefix + c for c in left.columns]
        rcols = [right_prefix + c for c in right.columns]
        if how in ("inner", "left"):
            allcols = lcols + rcols
            if len(set(allcols)) != len(allcols):
                raise SchemaError(
                    "join column name collision in output schema: %s" % allcols)
            out_cols = allcols
        else:
            out_cols = lcols  # semi / anti keep left columns only
        super().__init__(engine, name, out_cols)
        self.left_node = left
        self.right_node = right
        self.sources = [left, right]
        self.how = how
        self.on_l = [left._cidx[lc] for lc, _ in pairs]
        self.on_r = [right._cidx[rc] for _, rc in pairs]
        self.rpad_len = len(right.columns)
        # mirrors of both source bags
        self.L = {}   # lrowkey -> [values, count]
        self.R = {}   # rrowkey -> [values, count]
        # join-key indexes: jkey -> {rowkey: count}, jkey -> total count
        self.idxL = {}
        self.sumL = {}
        self.idxR = {}
        self.sumR = {}

    # -- join key helpers ---------------------------------------------------

    def _jkey(self, values, idxs):
        for i in idxs:
            if values[i] is None:
                return None
        return tuple(vkey(values[i]) for i in idxs)

    def _jkey_l(self, values):
        return self._jkey(values, self.on_l)

    def _jkey_r(self, values):
        return self._jkey(values, self.on_r)

    @staticmethod
    def _idx_up(idx, sums, jkey, rk, delta):
        """Signed multiplicity update of one index entry; prune empties."""
        if jkey is None or delta == 0:
            return
        d = idx.get(jkey)
        if d is None:
            if delta > 0:
                idx[jkey] = {rk: delta}
                sums[jkey] = delta
            return
        c = d.get(rk, 0) + delta
        if c > 0:
            d[rk] = c
        else:
            d.pop(rk, None)
        s = sums.get(jkey, 0) + delta
        if s > 0:
            sums[jkey] = s
        else:
            sums.pop(jkey, None)
            if not d:
                idx.pop(jkey, None)

    # -- materialization ----------------------------------------------------

    def materialize(self):
        for rk, (values, count) in self.left_node.bag.items():
            self.L[rk] = [values, count]
            self._idx_up(self.idxL, self.sumL, self._jkey_l(values), rk, count)
        for rk, (values, count) in self.right_node.bag.items():
            self.R[rk] = [values, count]
            self._idx_up(self.idxR, self.sumR, self._jkey_r(values), rk, count)
        how = self.how
        if how in ("semi", "anti"):
            for rk, (values, count) in self.L.items():
                jk = self._jkey_l(values)
                m = 0 if jk is None else self.sumR.get(jk, 0)
                if (m >= 1) if how == "semi" else (m == 0):
                    self.bag[rk] = [values, count]
        else:
            pad = (None,) * self.rpad_len
            for rk, (values, count) in self.L.items():
                jk = self._jkey_l(values)
                matches = None if jk is None else self.idxR.get(jk)
                if matches:
                    for rrk, rc in matches.items():
                        ovals = values + self.R[rrk][0]
                        ork = tuple(vkey(v) for v in ovals)
                        ent = self.bag.get(ork)
                        if ent is None:
                            self.bag[ork] = [ovals, count * rc]
                        else:
                            ent[1] += count * rc
                elif how == "left":
                    ovals = values + pad
                    ork = tuple(vkey(v) for v in ovals)
                    self.bag[ork] = [ovals, count]

    # -- incremental update ---------------------------------------------------

    def update(self, deltas):
        delta_l, delta_r = deltas[0], deltas[1]
        how = self.how
        L, R = self.L, self.R
        idxL, sumL, idxR, sumR = self.idxL, self.sumL, self.idxR, self.sumR
        out = {}

        def out_add(ovals, w):
            if w == 0:
                return
            ork = tuple(vkey(v) for v in ovals)
            self._add(ork, ovals, w)
            out[ork] = out.get(ork, 0) + w

        # ---- step 1: left delta against OLD right index ----
        for rk, w in delta_l.items():
            if w == 0:
                continue
            ent = L.get(rk)
            old = 0 if ent is None else ent[1]
            values = unkey(rk) if ent is None else ent[0]
            new = old + w
            if new > 0:
                if ent is None:
                    L[rk] = [values, new]
                else:
                    ent[1] = new
                self._idx_up(idxL, sumL, self._jkey_l(values), rk, w)
            else:
                if ent is not None:
                    del L[rk]
                self._idx_up(idxL, sumL, self._jkey_l(values), rk, -old)
            jk = self._jkey_l(values)
            m = 0 if jk is None else sumR.get(jk, 0)
            if how == "inner":
                if m > 0:
                    for rrk, rc in idxR[jk].items():
                        out_add(values + R[rrk][0], w * rc)
            elif how == "left":
                if m > 0:
                    for rrk, rc in idxR[jk].items():
                        out_add(values + R[rrk][0], w * rc)
                else:
                    out_add(values + (None,) * self.rpad_len, w)
            elif how == "semi":
                if m > 0:
                    out_add(values, w)
            else:  # anti
                if m == 0:
                    out_add(values, w)

        # ---- step 2a: right delta -> mirrors + right index ----
        affected = {}  # jkey -> sumR value BEFORE this batch's right changes
        for rk, w in delta_r.items():
            if w == 0:
                continue
            ent = R.get(rk)
            old = 0 if ent is None else ent[1]
            values = unkey(rk) if ent is None else ent[0]
            new = old + w
            if new > 0:
                if ent is None:
                    R[rk] = [values, new]
                else:
                    ent[1] = new
            else:
                if ent is not None:
                    del R[rk]
            jk = self._jkey_r(values)
            if jk is not None:
                if jk not in affected:
                    affected[jk] = sumR.get(jk, 0)
                self._idx_up(idxR, sumR, jk, rk, w)

        # ---- step 2b: output emission against NEW left state ----
        if how == "inner":
            for rk, w in delta_r.items():
                if w == 0:
                    continue
                values = R[rk][0] if rk in R else unkey(rk)
                jk = self._jkey_r(values)
                if jk is None:
                    continue
                d = idxL.get(jk)
                if not d:
                    continue
                for lrk, lc in d.items():
                    out_add(L[lrk][0] + values, w * lc)
        elif how == "left":
            for rk, w in delta_r.items():
                if w == 0:
                    continue
                values = R[rk][0] if rk in R else unkey(rk)
                jk = self._jkey_r(values)
                if jk is None:
                    continue
                d = idxL.get(jk)
                if d:
                    for lrk, lc in d.items():
                        out_add(L[lrk][0] + values, w * lc)
            # NULL-padding flips: a left row's padded entry appears/disappears
            # when its match count crosses the 0 boundary.
            for jk, m_old in affected.items():
                m_new = sumR.get(jk, 0)
                if (m_old > 0) == (m_new > 0):
                    continue
                d = idxL.get(jk)
                if not d:
                    continue
                for lrk, lc in d.items():
                    if m_new == 0:
                        out_add(L[lrk][0] + (None,) * self.rpad_len, lc)
                    else:
                        out_add(L[lrk][0] + (None,) * self.rpad_len, -lc)
        else:
            # semi / anti: membership ("has match" / "has no match") flips
            # exactly when the class match count crosses the 0 boundary.
            for jk, m_old in affected.items():
                m_new = sumR.get(jk, 0)
                if (m_old == 0) == (m_new == 0):
                    continue
                d = idxL.get(jk)
                if not d:
                    continue
                for lrk, lc in d.items():
                    lvalues = L[lrk][0]
                    if how == "semi":
                        # member iff M >= 1: entering membership adds c_L
                        out_add(lvalues, lc if m_new >= 1 else -lc)
                    else:
                        # anti: member iff M == 0: entering membership adds
                        out_add(lvalues, lc if m_new == 0 else -lc)
        self.delta_out = out


# --------------------------------------------------------------------------
# Aggregate views
# --------------------------------------------------------------------------

def _msort_key(v):
    """Ordering key for MIN/MAX multisets; keeps original values intact."""
    rank, _ = _vpart(v)
    return (rank, v)


class _AggGroup:
    __slots__ = ("gvalues", "rowcount", "astates", "in_output",
                 "out_vals", "out_key")

    def __init__(self, gvalues):
        self.gvalues = gvalues
        self.rowcount = 0
        self.astates = None      # list parallel to engine agg specs
        self.in_output = False
        self.out_vals = None
        self.out_key = None


class _AggregateView(_Node):
    kind = "aggregate"

    def __init__(self, engine, name, source, group_by, aggs, having):
        for c in group_by:
            if c not in source._cidx:
                raise SchemaError("aggregate group_by column %r unknown in %s"
                                  % (c, source.name))
        if not isinstance(aggs, dict) or len(aggs) == 0:
            raise SchemaError("aggregate 'aggs' must be a non-empty dict")
        out_cols = list(group_by) + list(aggs.keys())
        if len(set(out_cols)) != len(out_cols):
            raise SchemaError("aggregate output column name collision: %s"
                              % out_cols)
        super().__init__(engine, name, out_cols)
        self.source_node = source
        self.sources = [source]
        self.group_by = list(group_by)
        self.gidx = [source._cidx[c] for c in self.group_by]
        # specs: (func, col_idx_or_None)  col_idx None only for COUNT('*')
        self.agg_specs = []
        for out_col, spec in aggs.items():
            if not isinstance(spec, (tuple, list)) or len(spec) != 2:
                raise SchemaError(
                    "aggregate %r: agg spec must be (func, col) tuple" % out_col)
            func, col = spec
            if not isinstance(func, str):
                raise SchemaError("aggregate %r: func must be a string" % out_col)
            f = func.upper()
            if f not in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
                raise SchemaError("aggregate %r: unknown function %r"
                                  % (out_col, func))
            if col == "*":
                if f != "COUNT":
                    raise SchemaError(
                        "aggregate %r: only COUNT accepts '*'" % out_col)
                self.agg_specs.append((f, None))
            else:
                if col not in source._cidx:
                    raise SchemaError("aggregate %r: unknown column %r"
                                      % (out_col, col))
                self.agg_specs.append((f, source._cidx[col]))
        # having
        self.having = []
        if having is not None:
            if not isinstance(having, (list, tuple)):
                raise SchemaError("aggregate 'having' must be a list of tuples")
            for entry in having:
                if not isinstance(entry, (tuple, list)) or len(entry) != 3:
                    raise SchemaError("having entries must be (col, op, val)")
                col, op, val = entry
                if col not in self._cidx:
                    raise SchemaError("having references unknown column %r"
                                      % (col,))
                op = _norm_pred_op(op)
                if op == "IN" and (isinstance(val, (str, bytes))
                                   or not hasattr(val, "__iter__")):
                    raise SchemaError("having 'IN' requires an iterable value")
                self.having.append((self._cidx[col], op, val))
        self.groups = {}

    # -- group state helpers --------------------------------------------------

    def _fresh_states(self):
        states = []
        for func, col_idx in self.agg_specs:
            if func == "COUNT" and col_idx is None:
                states.append(None)          # uses group.rowcount
            elif func == "COUNT":
                states.append([0])           # [nonnull_count]
            elif func in ("SUM", "AVG"):
                states.append([0, 0])        # [total, nonnull_count]
            else:                            # MIN / MAX
                states.append([])            # sorted multiset of keys
        return states

    def _agg_value(self, g, i):
        func, col_idx = self.agg_specs[i]
        st = g.astates[i]
        if func == "COUNT" and col_idx is None:
            return g.rowcount
        if func == "COUNT":
            return st[0]
        if func == "SUM":
            return st[0] if st[1] > 0 else None
        if func == "AVG":
            return (st[0] / st[1]) if st[1] > 0 else None
        if func == "MIN":
            return st[0][1] if st else None
        return st[-1][1] if st else None  # MAX

    def _out_values(self, g):
        return g.gvalues + tuple(self._agg_value(g, i)
                                 for i in range(len(self.agg_specs)))

    def _having_ok(self, g):
        vals = self._out_values(g)
        for idx, op, val in self.having:
            if not eval_pred(vals[idx], op, val):
                return False
        return True

    def _apply_row(self, g, values, w):
        g.rowcount += w
        for i, (func, col_idx) in enumerate(self.agg_specs):
            if col_idx is None:
                continue  # COUNT(*) handled via rowcount
            v = values[col_idx]
            st = g.astates[i]
            if func == "COUNT":
                if v is not None:
                    st[0] += w
            elif func in ("SUM", "AVG"):
                if v is not None:
                    st[0] += w * v
                    st[1] += w
            else:  # MIN / MAX
                if v is not None:
                    k = _msort_key(v)
                    if w > 0:
                        p = bisect.bisect_left(st, k)
                        st[p:p] = [k] * w
                    else:
                        p = bisect.bisect_left(st, k)
                        n = min(-w, len(st) - p)
                        if n > 0 and st[p] == k:
                            del st[p:p + n]
                        elif n > 0:
                            # defensive: key not found exactly (should not
                            # happen with consistent state); drop nearest
                            del st[p:p + n]

    def _ensure_group(self, values):
        gkey = tuple(vkey(values[i]) for i in self.gidx)
        g = self.groups.get(gkey)
        if g is None:
            g = _AggGroup(tuple(values[i] for i in self.gidx))
            g.astates = self._fresh_states()
            self.groups[gkey] = g
        return gkey, g

    # -- materialization / update -------------------------------------------

    def materialize(self):
        for values, count in self.source_node.bag.values():
            gkey, g = self._ensure_group(values)
            self._apply_row(g, values, count)
        if not self.group_by and () not in self.groups:
            # global aggregate ALWAYS produces one row even on empty source
            self._ensure_group(())
        for gkey, g in self.groups.items():
            if self.group_by and g.rowcount <= 0:
                del self.groups[gkey]
                continue
            if self._having_ok(g):
                ovals = self._out_values(g)
                ork = tuple(vkey(v) for v in ovals)
                self.bag[ork] = [ovals, 1]
                g.in_output = True
                g.out_vals = ovals
                g.out_key = ork

    def update(self, deltas):
        delta = deltas[0]
        src = self.source_node
        out = {}
        has_group_by = bool(self.group_by)
        for rk, w in delta.items():
            if w == 0:
                continue
            values = src.bag[rk][0] if rk in src.bag else unkey(rk)
            gkey, g = self._ensure_group(values)
            old_key = g.out_key if g.in_output else None
            old_vals = g.out_vals if g.in_output else None
            self._apply_row(g, values, w)
            if has_group_by and g.rowcount <= 0:
                # empty group is dropped
                if g.in_output:
                    self._add(old_key, old_vals, -1)
                    out[old_key] = out.get(old_key, 0) - 1
                del self.groups[gkey]
                continue
            new_in = self._having_ok(g)
            if new_in:
                ovals = self._out_values(g)
                ork = tuple(vkey(v) for v in ovals)
                g.out_vals = ovals
                g.out_key = ork
                g.in_output = True
                if old_key == ork:
                    continue  # unchanged output row
                self._add(old_key, old_vals, -1)
                self._add(ork, ovals, 1)
                out[old_key] = out.get(old_key, 0) - 1
                out[ork] = out.get(ork, 0) + 1
            else:
                g.in_output = False
                g.out_vals = None
                g.out_key = None
                if old_key is not None:
                    self._add(old_key, old_vals, -1)
                    out[old_key] = out.get(old_key, 0) - 1
        self.delta_out = {k: v for k, v in out.items() if v != 0}


# --------------------------------------------------------------------------
# Window views (incremental, per-partition state)
# --------------------------------------------------------------------------

class _WindowView(_Node):
    kind = "window"

    def __init__(self, engine, name, source, partition_by, order_by, windows):
        if not isinstance(windows, dict) or len(windows) == 0:
            raise SchemaError("window 'windows' must be a non-empty dict")
        out_cols = list(source.columns) + list(windows.keys())
        if len(set(out_cols)) != len(out_cols):
            raise SchemaError("window output column name collision: %s" % out_cols)
        super().__init__(engine, name, out_cols)
        self.source_node = source
        self.sources = [source]
        src_cols = source.columns
        src_cidx = source._cidx
        self.pidx = _norm_partition_by(partition_by, src_cols, src_cidx, "window")
        self.order_by = _norm_order_by(order_by, src_cols, src_cidx, "window")
        self.row_keyfn = _make_row_keyfn(src_cols, src_cidx, self.order_by)
        # peer key = order_by columns only (vkey tuple, type-safe)
        self.obidx = [src_cidx[c] for c, _ in self.order_by]
        # window specs: (func, col_idx or None)
        self.wspeclist = []
        for out_col, spec in windows.items():
            if not isinstance(spec, (tuple, list)) or len(spec) != 2:
                raise SchemaError(
                    "window %r: spec must be (func, col) tuple" % out_col)
            func, col = spec
            if not isinstance(func, str):
                raise SchemaError("window %r: func must be a string" % out_col)
            f = func.upper()
            if f in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                if col is not None and col != "*":
                    raise SchemaError(
                        "window %r: %s takes no column argument" % (out_col, f))
                self.wspeclist.append((f, None))
            elif f in ("RUNNING_SUM", "LAG", "LEAD"):
                if col is None:
                    raise SchemaError("window %r: %s requires a column" % (out_col, f))
                if col not in src_cidx:
                    raise SchemaError("window %r: unknown column %r" % (out_col, col))
                self.wspeclist.append((f, src_cidx[col]))
            else:
                raise SchemaError("window %r: unknown function %r" % (out_col, func))
        # per-partition ordered index: pkey -> sorted list of rowkeys
        self.parts = {}
        # per-partition cached output: pkey -> {out_rk: [outvals, count]}
        self.pcache = {}

    # -- helpers -------------------------------------------------------------

    def _part_key(self, values):
        if not self.pidx:
            return ()
        return tuple(vkey(values[i]) for i in self.pidx)

    def _vals(self, rk, src_bag):
        ent = src_bag.get(rk)
        return ent[0] if ent is not None else unkey(rk)

    # -- materialization -------------------------------------------------------

    def materialize(self):
        src = self.source_node
        parts = self.parts
        for rk, (values, _count) in src.bag.items():
            pk = self._part_key(values)
            lst = parts.get(pk)
            if lst is None:
                parts[pk] = [(self.row_keyfn(values), rk)]
            else:
                lst.append((self.row_keyfn(values), rk))
        for pk, lst in parts.items():
            lst.sort()
        for pk in list(parts):
            self._recompute_partition(pk)

    # -- per-partition recomputation ------------------------------------------

    def _compute_outputs(self, rks, src_bag):
        """Compute (out_rk -> [outvals, count]) for one ordered partition."""
        n = len(rks)
        entries = [(rk, self._vals(rk, src_bag)) for rk in rks]
        okeys = [tuple(vkey(values[i]) for i in self.obidx)
                 for _rk, values in entries]
        # rank information per row
        rank_info = [None] * n  # (row_number, rank, dense_rank)
        pos = 0
        dense = 0
        while pos < n:
            q = pos + 1
            while q < n and okeys[q] == okeys[pos]:
                q += 1
            dense += 1
            for j in range(pos, q):
                rank_info[j] = (j + 1, pos + 1, dense)
            pos = q
        # running sums state per needed column
        run_state = {}
        for f, ci in self.wspeclist:
            if f == "RUNNING_SUM":
                run_state[ci] = [0, False]
        out = {}
        for j, (rk, values) in enumerate(entries):
            extras = []
            rn, rnk, drnk = rank_info[j]
            for (f, ci) in self.wspeclist:
                if f == "ROW_NUMBER":
                    extras.append(rn)
                elif f == "RANK":
                    extras.append(rnk)
                elif f == "DENSE_RANK":
                    extras.append(drnk)
                elif f == "RUNNING_SUM":
                    st = run_state[ci]
                    v = values[ci]
                    if v is not None:
                        st[0] += v
                        st[1] = True
                    extras.append(st[0] if st[1] else None)
                elif f == "LAG":
                    extras.append(entries[j - 1][1][ci] if j > 0 else None)
                else:  # LEAD
                    extras.append(entries[j + 1][1][ci] if j < n - 1 else None)
            ovals = values + tuple(extras)
            ork = tuple(vkey(v) for v in ovals)
            ent = out.get(ork)
            if ent is None:
                out[ork] = [ovals, 1]
            else:
                ent[1] += 1
        return out

    def _recompute_partition(self, pk):
        src = self.source_node
        lst = self.parts.get(pk, [])
        new_out = self._compute_outputs([rk for _k, rk in lst], src.bag)
        old = self.pcache.get(pk)
        out = {}
        if old is not None:
            for ork, ent in new_out.items():
                oe = old.get(ork)
                oldc = 0 if oe is None else oe[1]
                if ent[1] != oldc:
                    w = ent[1] - oldc
                    self._add(ork, ent[0], w)
                    out[ork] = out.get(ork, 0) + w
            for ork, oe in old.items():
                if ork not in new_out:
                    self._add(ork, oe[0], -oe[1])
                    out[ork] = out.get(ork, 0) - oe[1]
        else:
            for ork, ent in new_out.items():
                self._add(ork, ent[0], ent[1])
                out[ork] = out.get(ork, 0) + ent[1]
        if new_out:
            self.pcache[pk] = new_out
        else:
            self.pcache.pop(pk, None)
        return out

    # -- incremental update ----------------------------------------------------

    def update(self, deltas):
        delta = deltas[0]
        src = self.source_node
        touched = set()
        for rk, w in delta.items():
            if w == 0:
                continue
            values = self._vals(rk, src.bag)
            pk = self._part_key(values)
            if w > 0:
                lst = self.parts.get(pk)
                if lst is None:
                    self.parts[pk] = [(self.row_keyfn(values), rk)]
                else:
                    bisect.insort(lst, (self.row_keyfn(values), rk))
            else:
                lst = self.parts.get(pk)
                if lst:
                    k = self.row_keyfn(values)
                    p = bisect.bisect_left(lst, (k, rk))
                    found = False
                    while p < len(lst):
                        e = lst[p]
                        if e[0] == k and e[1] == rk:
                            found = True
                            break
                        if e[0] > k:
                            break
                        p += 1
                    if found:
                        del lst[p]
                        if not lst:
                            del self.parts[pk]
            touched.add(pk)
        out = {}
        for pk in touched:
            for ork, w in self._recompute_partition(pk).items():
                out[ork] = out.get(ork, 0) + w
        self.delta_out = out


# --------------------------------------------------------------------------
# Top-K views (incremental, per-partition sorted structure)
# --------------------------------------------------------------------------

class _TopKView(_Node):
    kind = "top_k"

    def __init__(self, engine, name, source, partition_by, order_by, k):
        if isinstance(k, bool) or not isinstance(k, int):
            raise SchemaError("top_k 'k' must be an int >= 0, got %r" % (k,))
        if k < 0:
            raise SchemaError("top_k 'k' must be >= 0, got %r" % (k,))
        out_cols = list(source.columns)
        super().__init__(engine, name, out_cols)
        self.source_node = source
        self.sources = [source]
        src_cols = source.columns
        src_cidx = source._cidx
        self.pidx = _norm_partition_by(partition_by, src_cols, src_cidx, "top_k")
        self.order_by = _norm_order_by(order_by, src_cols, src_cidx, "top_k")
        self.k = k
        self.row_keyfn = _make_row_keyfn(src_cols, src_cidx, self.order_by)
        # per-partition ascending sorted list of ALL rowkeys (with multiplicity)
        self.parts = {}
        # per-partition cached selected output: pkey -> {rk: count}
        self.pcache = {}

    def _part_key(self, values):
        if not self.pidx:
            return ()
        return tuple(vkey(values[i]) for i in self.pidx)

    def _vals(self, rk, src_bag):
        ent = src_bag.get(rk)
        return ent[0] if ent is not None else unkey(rk)

    def materialize(self):
        src = self.source_node
        for rk, (values, _count) in src.bag.items():
            pk = self._part_key(values)
            lst = self.parts.get(pk)
            item = (self.row_keyfn(values), rk)
            if lst is None:
                self.parts[pk] = [item]
            else:
                lst.append(item)
        for pk, lst in self.parts.items():
            lst.sort()
            self._select(pk)

    def _select(self, pk):
        """Recompute the selected top-k slice for one partition; emit delta."""
        src = self.source_node
        lst = self.parts.get(pk, [])
        k = self.k
        new_sel = {}
        if k > 0:
            for _key, rk in lst[:k]:
                new_sel[rk] = new_sel.get(rk, 0) + 1
        old = self.pcache.get(pk)
        out = {}
        if old is not None:
            for rk, c in new_sel.items():
                oldc = old.get(rk, 0)
                if c != oldc:
                    w = c - oldc
                    values = self._vals(rk, src.bag)
                    self._add(rk, values, w)
                    out[rk] = out.get(rk, 0) + w
            for rk, c in old.items():
                if rk not in new_sel:
                    values = self._vals(rk, src.bag)
                    self._add(rk, values, -c)
                    out[rk] = out.get(rk, 0) - c
        else:
            for rk, c in new_sel.items():
                values = self._vals(rk, src.bag)
                self._add(rk, values, c)
                out[rk] = out.get(rk, 0) + c
        if new_sel:
            self.pcache[pk] = new_sel
        else:
            self.pcache.pop(pk, None)
        return out

    def update(self, deltas):
        delta = deltas[0]
        src = self.source_node
        touched = set()
        for rk, w in delta.items():
            if w == 0:
                continue
            values = self._vals(rk, src.bag)
            pk = self._part_key(values)
            if w > 0:
                lst = self.parts.get(pk)
                item = (self.row_keyfn(values), rk)
                if lst is None:
                    self.parts[pk] = [item]
                else:
                    bisect.insort(lst, item)
            else:
                lst = self.parts.get(pk)
                if lst:
                    key = self.row_keyfn(values)
                    p = bisect.bisect_left(lst, (key, rk))
                    found = False
                    while p < len(lst):
                        e = lst[p]
                        if e[0] == key and e[1] == rk:
                            found = True
                            break
                        if e[0] > key:
                            break
                        p += 1
                    if found:
                        del lst[p]
                        if not lst:
                            del self.parts[pk]
            touched.add(pk)
        out = {}
        for pk in touched:
            for rk, w in self._select(pk).items():
                out[rk] = out.get(rk, 0) + w
        self.delta_out = out


# --------------------------------------------------------------------------
# Recursive union views (incremental fixed point with DRed for cycles)
# --------------------------------------------------------------------------

class _RecView(_Node):
    kind = "recursive_union"

    def __init__(self, engine, name, base, step_right, on, project_spec,
                 rec_prefix, step_prefix, max_iterations):
        if not isinstance(project_spec, dict) or len(project_spec) == 0:
            raise SchemaError("recursive_union 'project' must be a non-empty dict")
        if list(project_spec.keys()) != list(base.columns):
            raise SchemaError(
                "recursive_union project columns %s must equal base columns %s "
                "in order" % (list(project_spec.keys()), list(base.columns)))
        combined_cols = ([rec_prefix + c for c in base.columns] +
                         [step_prefix + c for c in step_right.columns])
        if len(set(combined_cols)) != len(combined_cols):
            raise SchemaError(
                "recursive_union rec_prefix/step_prefix produce colliding columns")
        if not isinstance(on, (list, tuple)) or len(on) == 0:
            raise SchemaError("recursive_union 'on' must be a non-empty list of pairs")
        pairs = []
        for pair in on:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise SchemaError("'on' entries must be (rec_col, step_col) pairs")
            rc_col, st_col = pair
            if rc_col not in base._cidx:
                raise SchemaError("recursive_union rec column %r not in base" % rc_col)
            if st_col not in step_right._cidx:
                raise SchemaError("recursive_union step column %r not in step_right"
                                  % st_col)
            pairs.append((rc_col, st_col))
        cidx = {c: i for i, c in enumerate(combined_cols)}
        exprs = []
        for out_col, raw in project_spec.items():
            ne = _norm_expr(raw)
            refs = expr_columns(ne)
            unknown = refs - set(combined_cols)
            if unknown:
                raise SchemaError(
                    "recursive_union project references unknown column(s) %s"
                    % sorted(unknown))
            exprs.append(_rewrite_cols(ne, cidx))
        super().__init__(engine, name, list(project_spec.keys()))
        self.base_node = base
        self.step_node = step_right
        self.sources = [base, step_right]
        self.on_rec = [base._cidx[c] for c, _ in pairs]
        self.on_step = [step_right._cidx[c] for _, c in pairs]
        self.exprs = exprs
        self.max_iterations = max_iterations
        # fixed point R: self.bag (rowkey -> [values, 1])
        # fact stores:
        self.base_cnt = {}          # base rowkey -> base multiplicity
        self.s_vals = {}            # step rowkey -> values (current step rows)
        self.s_by_on = {}           # step jkey -> set of step rowkeys
        self.r_by_on = {}           # rec jkey -> set of R rowkeys
        # derivation support:
        self.preds = {}             # derived rowkey -> set of (rec_rk, step_rk)
        self.deriv = {}             # (rec_rk, step_rk) -> derived rowkey
        self.succR = {}             # rec rowkey -> set of derived rowkeys
        self.succS = {}             # step rowkey -> set of derived rowkeys

    # -- key helpers -----------------------------------------------------------

    def _jkey_rec(self, values):
        for i in self.on_rec:
            if values[i] is None:
                return None
        return tuple(vkey(values[i]) for i in self.on_rec)

    def _jkey_step(self, values):
        for i in self.on_step:
            if values[i] is None:
                return None
        return tuple(vkey(values[i]) for i in self.on_step)

    def _eval_derived(self, combined):
        return tuple(self._eval_expr(e, combined) for e in self.exprs)

    def _eval_expr(self, expr, values):
        tag = expr[0]
        if tag == "idx":
            return values[expr[1]]
        if tag == "lit":
            return expr[1]
        if tag in _ARITH_OPS:
            a = self._eval_expr(expr[1], values)
            b = self._eval_expr(expr[2], values)
            if a is None or b is None:
                return None
            if not (_num(a) and _num(b)):
                return None
            if tag == "add":
                return a + b
            if tag == "sub":
                return a - b
            if tag == "mul":
                return a * b
            if b == 0:
                return None
            return a / b
        if tag == "coalesce":
            for sub in expr[1:]:
                v = self._eval_expr(sub, values)
                if v is not None:
                    return v
            return None
        raise SchemaError("invalid expression operator %r" % (tag,))

    # -- R membership index ------------------------------------------------------

    def _index_add(self, rk, values):
        jk = self._jkey_rec(values)
        if jk is not None:
            self.r_by_on.setdefault(jk, set()).add(rk)

    def _index_remove(self, rk, values):
        jk = self._jkey_rec(values)
        if jk is not None:
            s = self.r_by_on.get(jk)
            if s is not None:
                s.discard(rk)
                if not s:
                    del self.r_by_on[jk]

    def _s_index_add(self, srk, values):
        jk = self._jkey_step(values)
        if jk is not None:
            self.s_by_on.setdefault(jk, set()).add(srk)

    def _s_index_remove(self, srk, values):
        jk = self._jkey_step(values)
        if jk is not None:
            s = self.s_by_on.get(jk)
            if s is not None:
                s.discard(srk)
                if not s:
                    del self.s_by_on[jk]

    # -- edge derivation ----------------------------------------------------------

    def _add_edge(self, rk, srk, out, worklist):
        """Record fact (rk, srk) and derive its projected row; return True if
        a new R row was produced."""
        ek = (rk, srk)
        if ek in self.deriv:
            return False
        r_vals = self.bag[rk][0]
        s_vals = self.s_vals[srk]
        f_vals = self._eval_derived(r_vals + s_vals)
        frk = tuple(vkey(v) for v in f_vals)
        self.deriv[ek] = frk
        self.preds.setdefault(frk, set()).add(ek)
        self.succR.setdefault(rk, set()).add(frk)
        self.succS.setdefault(srk, set()).add(frk)
        if frk not in self.bag:
            self.bag[frk] = [f_vals, 1]
            out[frk] = out.get(frk, 0) + 1
            self._index_add(frk, f_vals)
            worklist.append(frk)
            return True
        return False

    def _expand_rec(self, rk, out, worklist):
        """Create edges from R row ``rk`` against every matching step row."""
        values = self.bag[rk][0]
        jk = self._jkey_rec(values)
        if jk is None:
            return
        for srk in list(self.s_by_on.get(jk, ())):
            if srk in self.s_vals:
                self._add_edge(rk, srk, out, worklist)

    def _expand_step(self, srk, out, worklist):
        """Create edges from every R row matching new step row ``srk``."""
        values = self.s_vals[srk]
        jk = self._jkey_step(values)
        if jk is None:
            return
        for rk in list(self.r_by_on.get(jk, ())):
            if rk in self.bag:
                self._add_edge(rk, srk, out, worklist)

    # -- materialization ------------------------------------------------------------

    def materialize(self):
        base = self.base_node
        step = self.step_node
        out = {}
        worklist = []
        for rk, (values, count) in base.bag.items():
            self.base_cnt[rk] = count
            if rk not in self.bag:
                self.bag[rk] = [values, 1]
                self._index_add(rk, values)
                worklist.append(rk)
        for srk, (values, _count) in step.bag.items():
            self.s_vals[srk] = values
            self._s_index_add(srk, values)
        # semi-naive drain: base rows expand against the full step relation,
        # newly derived rows expand as they enter R.
        self._drain(out, worklist)
        self.delta_out = None

    def _drain(self, out, worklist):
        it = 0
        while worklist:
            rk = worklist.pop()
            self._expand_rec(rk, out, worklist)
            it += 1
            if it > self.max_iterations * max(1, len(self.bag)):
                # safety valve: finite relations always converge; this can only
                # trigger on inconsistent state.
                raise IVMError(
                    "recursive_union %r exceeded max_iterations" % self.name)

    # -- incremental update ---------------------------------------------------------

    def update(self, deltas):
        delta_base, delta_step = deltas[0], deltas[1]
        out = {}
        new_base = []    # base rowkeys whose fact newly appeared
        lost_base = []   # base rowkeys whose fact disappeared
        new_step = []
        lost_step = []

        # ---- 1. fact-store transitions ----
        for rk, w in delta_base.items():
            if w == 0:
                continue
            old = self.base_cnt.get(rk, 0)
            new = old + w
            if new > 0:
                self.base_cnt[rk] = new
                if old <= 0:
                    new_base.append(rk)
            else:
                if old > 0:
                    del self.base_cnt[rk]
                    lost_base.append(rk)
        src_step = self.step_node
        for srk, w in delta_step.items():
            if w == 0:
                continue
            if w > 0:
                if srk not in self.s_vals:
                    self.s_vals[srk] = unkey(srk)
                    self._s_index_add(srk, unkey(srk))
                    new_step.append(srk)
            else:
                if srk in self.s_vals:
                    values = self.s_vals.pop(srk)
                    self._s_index_remove(srk, values)
                    lost_step.append(srk)

        # ---- 2. DRed delete phase ----
        if lost_base or lost_step:
            self._dred_delete(lost_base, lost_step, out)

        # ---- 3. semi-naive insert phase ----
        worklist = []
        for rk in new_base:
            values = unkey(rk)
            if rk not in self.bag:
                # base case: row enters R
                self.bag[rk] = [values, 1]
                out[rk] = out.get(rk, 0) + 1
                self._index_add(rk, values)
            worklist.append(rk)
        for srk in new_step:
            self._expand_step(srk, out, worklist)
        self._drain(out, worklist)

        self.delta_out = {k: v for k, v in out.items() if v != 0}

    # -- DRed deletion -------------------------------------------------------------

    def _dred_delete(self, lost_base, lost_step, out):
        # candidate set: rows whose support could have been destroyed
        C = set()
        stack = []
        for rk in lost_base:
            if rk in self.bag:
                C.add(rk)
                stack.append(rk)
        for srk in lost_step:
            for f in self.succS.get(srk, ()):
                if f in self.bag and f not in C:
                    C.add(f)
                    stack.append(f)
        while stack:
            x = stack.pop()
            for f in self.succR.get(x, ()):
                if f in self.bag and f not in C:
                    C.add(f)
                    stack.append(f)
        if not C:
            for srk in lost_step:
                self._cleanup_step_row(srk)
            return

        # re-derive survivors over the candidate subgraph using remaining facts
        survivors = set()
        queue = []
        for rk in C:
            if self.base_cnt.get(rk, 0) > 0:
                survivors.add(rk)
                queue.append(rk)
        # rows f in C whose derivation has an always-valid rec endpoint
        # (endpoint outside C, still in R) are checked immediately
        for rk in C:
            if rk in survivors:
                continue
            for ek in self.preds.get(rk, ()):
                if ek[1] not in self.s_vals:
                    continue
                r = ek[0]
                if r in self.bag and r not in C:
                    survivors.add(rk)
                    queue.append(rk)
                    break

        def valid_rec(x):
            return x in survivors or (x in self.bag and x not in C)

        while queue:
            r = queue.pop()
            for f in self.succR.get(r, ()):
                if f in survivors or f not in C:
                    continue
                for ek in self.preds.get(f, ()):
                    if ek[1] not in self.s_vals:
                        continue
                    if valid_rec(ek[0]):
                        survivors.add(f)
                        queue.append(f)
                        break

        # remove non-survivors from R
        for rk in C:
            if rk in survivors:
                continue
            values = self.bag.pop(rk)[0]
            out[rk] = out.get(rk, 0) - 1
            self._cleanup_row(rk, values)

        for srk in lost_step:
            self._cleanup_step_row(srk)

    def _cleanup_row(self, rk, values):
        """Row permanently left R: drop its index entry and derivation edges."""
        self._index_remove(rk, values)
        # outgoing edges: (rk, srk) supports f in succR[rk]
        for f in self.succR.pop(rk, ()):
            pf = self.preds.get(f)
            if pf is not None:
                for ek in list(pf):
                    if ek[0] == rk:
                        pf.discard(ek)
                        self.deriv.pop(ek, None)
                        ss = self.succS.get(ek[1])
                        if ss is not None:
                            ss.discard(f)
                            if not ss:
                                self.succS.pop(ek[1], None)
                if not pf:
                    self.preds.pop(f, None)
        # incoming edges: preds[rk] = edges supporting rk
        for ek in self.preds.pop(rk, ()):
            self.deriv.pop(ek, None)
            ss = self.succS.get(ek[1])
            if ss is not None:
                ss.discard(rk)
                if not ss:
                    self.succS.pop(ek[1], None)
            sr = self.succR.get(ek[0])
            if sr is not None:
                sr.discard(rk)
                if not sr:
                    self.succR.pop(ek[0], None)

    def _cleanup_step_row(self, srk):
        for f in self.succS.pop(srk, ()):
            pf = self.preds.get(f)
            if pf is not None:
                for ek in list(pf):
                    if ek[1] == srk:
                        pf.discard(ek)
                        self.deriv.pop(ek, None)
                        # f may still be derived from ek[0] through another
                        # live edge; only drop the succR entry when no edge
                        # from ek[0] supports f anymore.
                        if not any(e2[0] == ek[0] for e2 in pf):
                            sr = self.succR.get(ek[0])
                            if sr is not None:
                                sr.discard(f)
                                if not sr:
                                    self.succR.pop(ek[0], None)
                if not pf:
                    self.preds.pop(f, None)


# --------------------------------------------------------------------------
# The engine
# --------------------------------------------------------------------------

class _Absent:
    __slots__ = ()

    def __repr__(self):  # pragma: no cover
        return "<absent>"


_ABSENT = _Absent()
_DELETED = _Absent()


def _veq_tuples(a, b):
    """Type-safe tuple equality (None-safe, bool-distinct)."""
    if a is None or b is None:
        return a is None and b is None
    if len(a) != len(b):
        return False
    for x, y in zip(a, b):
        if not veq(x, y):
            return False
    return True


class IVMEngine:
    """Incremental View Maintenance engine."""

    def __init__(self):
        self._nodes = {}          # name -> _Node
        self._topo_cache = None
        self._version = 0
        self._subscribers = {}    # sub_id -> (view_name, callback)
        self._sub_counter = itertools.count(1)

    # ------------------------------------------------------------------ names

    @staticmethod
    def _check_name(name):
        if not isinstance(name, str) or not name:
            raise SchemaError("name must be a non-empty string, got %r" % (name,))

    def _resolve(self, ref):
        if not isinstance(ref, str):
            raise SchemaError("source reference must be a string, got %r" % (ref,))
        node = self._nodes.get(ref)
        if node is None:
            raise SchemaError("unknown table or view %r" % (ref,))
        return node

    # ------------------------------------------------------------- tables

    def create_table(self, name, columns, primary_key):
        self._check_name(name)
        if name in self._nodes:
            raise SchemaError("a table or view named %r already exists" % name)
        if not isinstance(columns, (list, tuple)) or len(columns) == 0:
            raise SchemaError("columns must be a non-empty list")
        cols = list(columns)
        try:
            if len(set(cols)) != len(cols):
                raise SchemaError("duplicate column names in %r: %s" % (name, cols))
        except TypeError:
            raise SchemaError("column names must be hashable")
        if not isinstance(primary_key, str) or primary_key not in cols:
            raise SchemaError("primary_key %r not among columns" % (primary_key,))
        self._nodes[name] = _Table(self, name, cols, primary_key)
        self._topo_cache = None

    def table_columns(self, name):
        node = self._nodes.get(name) if isinstance(name, str) else None
        if node is None or node.kind != "table":
            raise SchemaError("unknown table %r" % (name,))
        return list(node.columns)

    def view_columns(self, name):
        node = self._nodes.get(name) if isinstance(name, str) else None
        if node is None or node.kind == "table":
            raise SchemaError("unknown view %r" % (name,))
        return list(node.columns)

    # -------------------------------------------------------------- views

    def create_view(self, name, spec):
        self._check_name(name)
        if name in self._nodes:
            raise SchemaError("a table or view named %r already exists" % name)
        if not isinstance(spec, dict):
            raise SchemaError("view spec must be a dict")
        op = spec.get("op")
        if not isinstance(op, str):
            raise SchemaError("view spec must contain an 'op' string")
        try:
            if op == "filter":
                node = self._make_filter(name, spec)
            elif op == "project":
                node = self._make_project(name, spec)
            elif op == "distinct":
                node = self._make_distinct(name, spec)
            elif op == "join":
                node = self._make_join(name, spec)
            elif op == "aggregate":
                node = self._make_aggregate(name, spec)
            elif op == "union_all":
                node = self._make_union_all(name, spec)
            elif op == "recursive_union":
                node = self._make_recursive_union(name, spec)
            elif op == "window":
                node = self._make_window(name, spec)
            elif op == "top_k":
                node = self._make_top_k(name, spec)
            else:
                raise SchemaError("unknown view operator %r" % (op,))
        except SchemaError:
            raise
        for src in node.sources:
            if node not in src.dependents:
                src.dependents.append(node)
        self._nodes[name] = node
        self._topo_cache = None
        try:
            node.materialize()
        except BaseException:
            del self._nodes[name]
            for src in node.sources:
                if node in src.dependents:
                    src.dependents.remove(node)
            self._topo_cache = None
            raise
        return None

    def _make_filter(self, name, spec):
        source = self._resolve(spec.get("source"))
        where = spec.get("where", [])
        if not isinstance(where, (list, tuple)):
            raise SchemaError("filter 'where' must be a list of predicates")
        preds = []
        for entry in where:
            if not isinstance(entry, (tuple, list)) or len(entry) != 3:
                raise SchemaError("filter 'where' entries must be (col, op, val)")
            col, pred_op, val = entry
            if col not in source._cidx:
                raise SchemaError("filter references unknown column %r" % (col,))
            pred_op = _norm_pred_op(pred_op)
            if pred_op == "IN" and (isinstance(val, (str, bytes))
                                    or not hasattr(val, "__iter__")):
                raise SchemaError("filter 'IN' requires an iterable value")
            preds.append((col, pred_op, val))
        return _FilterView(self, name, source, preds)

    def _make_project(self, name, spec):
        source = self._resolve(spec.get("source"))
        columns = spec.get("columns")
        if not isinstance(columns, dict) or len(columns) == 0:
            raise SchemaError("project 'columns' must be a non-empty dict")
        return _ProjectView(self, name, source, columns)

    def _make_distinct(self, name, spec):
        source = self._resolve(spec.get("source"))
        return _DistinctView(self, name, source)

    def _make_join(self, name, spec):
        left = self._resolve(spec.get("left"))
        right = self._resolve(spec.get("right"))
        on = spec.get("on", [])
        how = spec.get("how", "inner")
        if not isinstance(how, str):
            raise SchemaError("join 'how' must be a string")
        lp = spec.get("left_prefix", "")
        rp = spec.get("right_prefix", "")
        if not isinstance(lp, str) or not isinstance(rp, str):
            raise SchemaError("join prefixes must be strings")
        return _JoinView(self, name, left, right, on, how, lp, rp)

    def _make_aggregate(self, name, spec):
        source = self._resolve(spec.get("source"))
        group_by = spec.get("group_by", [])
        if not isinstance(group_by, (list, tuple)):
            raise SchemaError("aggregate 'group_by' must be a list")
        aggs = spec.get("aggs")
        having = spec.get("having", None)
        return _AggregateView(self, name, source, list(group_by), aggs, having)

    def _make_union_all(self, name, spec):
        sources = spec.get("sources")
        if not isinstance(sources, (list, tuple)) or len(sources) < 2:
            raise SchemaError("union_all 'sources' must be a list of >= 2 sources")
        nodes = [self._resolve(s) for s in sources]
        return _UnionAllView(self, name, nodes)

    def _make_recursive_union(self, name, spec):
        base = self._resolve(spec.get("base"))
        step = self._resolve(spec.get("step_right"))
        on = spec.get("on", [])
        project = spec.get("project")
        rec_prefix = spec.get("rec_prefix", "rec_")
        step_prefix = spec.get("step_prefix", "step_")
        max_iterations = spec.get("max_iterations", 1000)
        if (isinstance(max_iterations, bool) or not isinstance(max_iterations, int)
                or max_iterations < 1):
            raise SchemaError("'max_iterations' must be an int >= 1")
        if not isinstance(rec_prefix, str) or not isinstance(step_prefix, str):
            raise SchemaError("recursive_union prefixes must be strings")
        return _RecView(self, name, base, step, on, project, rec_prefix,
                        step_prefix, max_iterations)

    def _make_window(self, name, spec):
        source = self._resolve(spec.get("source"))
        partition_by = spec.get("partition_by", [])
        order_by = spec.get("order_by")
        windows = spec.get("windows")
        return _WindowView(self, name, source, partition_by, order_by, windows)

    def _make_top_k(self, name, spec):
        source = self._resolve(spec.get("source"))
        partition_by = spec.get("partition_by", [])
        order_by = spec.get("order_by")
        k = spec.get("k")
        return _TopKView(self, name, source, partition_by, order_by, k)

    def drop_view(self, name):
        node = self._nodes.get(name) if isinstance(name, str) else None
        if node is None or node.kind == "table":
            raise SchemaError("unknown view %r" % (name,))
        if node.dependents:
            raise DependencyError(
                "cannot drop view %r: depended on by %s"
                % (name, [d.name for d in node.dependents]))
        for src in node.sources:
            while node in src.dependents:
                src.dependents.remove(node)
        del self._nodes[name]
        # detach any subscriptions attached to the dropped view
        for sub_id in [sid for sid, (vn, _cb) in self._subscribers.items()
                       if vn == name]:
            del self._subscribers[sub_id]
        self._topo_cache = None

    # ------------------------------------------------------------- querying

    def query_view(self, name, order_by=None, limit=None):
        node = self._nodes.get(name) if isinstance(name, str) else None
        if node is None or node.kind == "table":
            raise SchemaError("unknown view %r" % (name,))
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise SchemaError("'limit' must be an int >= 0, got %r" % (limit,))
        if order_by is not None:
            order_by = _norm_order_by(order_by, node.columns, node._cidx,
                                      "query_view")
            rows = sort_rows(node.row_dicts(), node.columns, order_by)
        else:
            rows = node.row_dicts()
        if limit is not None:
            rows = rows[:limit]
        return rows

    # --------------------------------------------------------- subscriptions

    def subscribe(self, view_name, callback):
        node = self._nodes.get(view_name) if isinstance(view_name, str) else None
        if node is None or node.kind == "table":
            raise SchemaError("unknown view %r" % (view_name,))
        if not callable(callback):
            raise SchemaError("callback must be callable")
        sub_id = next(self._sub_counter)
        self._subscribers[sub_id] = (view_name, callback)
        return sub_id

    def unsubscribe(self, sub_id):
        if sub_id not in self._subscribers:
            raise KeyError(sub_id)
        del self._subscribers[sub_id]

    # ------------------------------------------------------------- topology

    def _topo_order(self):
        if self._topo_cache is not None:
            return self._topo_cache
        views = [n for n in self._nodes.values() if n.kind != "table"]
        indeg = {}
        for n in views:
            indeg[n] = len({id(s) for s in n.sources if s.kind != "table"})
        queue = [n for n in views if indeg[n] == 0]
        order = []
        while queue:
            n = queue.pop()
            order.append(n)
            for d in n.dependents:
                indeg[d] -= 1
                if indeg[d] == 0:
                    queue.append(d)
        if len(order) != len(views):
            raise IVMError("view dependency cycle detected (should be impossible)")
        self._topo_cache = order
        return order

    # ---------------------------------------------------------------- batch

    def apply_batch(self, ops):
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be a list of operations")
        ops = list(ops)

        # ================= phase A: validate + plan (no mutation) ==========
        orig = {}    # table name -> {pk_key: values_at_batch_start or None}
        final = {}   # table name -> {pk_key: values or _DELETED}
        for op in ops:
            if not isinstance(op, (tuple, list)) or len(op) not in (3, 4):
                raise SchemaError("invalid operation %r" % (op,))
            tag = op[0]
            if not isinstance(tag, str):
                raise SchemaError("invalid operation tag %r" % (tag,))
            table_name = op[1]
            node = self._nodes.get(table_name) if isinstance(table_name, str) else None
            if node is None or node.kind != "table":
                raise SchemaError("unknown table %r" % (table_name,))
            o = orig.setdefault(table_name, {})
            f = final.setdefault(table_name, {})

            def current(pk_key, _node=node, _f=f):
                """(exists, values) considering intra-batch scratch state."""
                if pk_key in _f:
                    cur = _f[pk_key]
                    return (cur is not _DELETED,
                            None if cur is _DELETED else cur)
                if pk_key in _node.by_pk:
                    return True, _node.bag[_node.by_pk[pk_key]][0]
                return False, None

            if tag == "insert":
                if len(op) != 3:
                    raise SchemaError("insert takes (tag, table, row)")
                row = op[2]
                if not isinstance(row, dict):
                    raise SchemaError("insert row must be a dict")
                unknown = set(row) - set(node.columns)
                if unknown:
                    raise SchemaError(
                        "insert references unknown column(s) %s"
                        % sorted(repr(c) for c in unknown))
                pk = row.get(node.primary_key)
                if pk is None:
                    raise ConstraintError(
                        "insert into %r requires a non-None primary key"
                        % table_name)
                pk_key = vkey(pk)
                exists, _cur = current(pk_key)
                if exists:
                    raise ConstraintError(
                        "duplicate primary key %r in table %r" % (pk, table_name))
                if pk_key not in o:
                    o[pk_key] = node.get_by_pk(pk_key)
                values = tuple(row.get(c) for c in node.columns)
                f[pk_key] = values

            elif tag == "update":
                if len(op) != 4:
                    raise SchemaError("update takes (tag, table, pk, updates)")
                pk = op[2]
                updates = op[3]
                if not isinstance(updates, dict):
                    raise SchemaError("update 'updates' must be a dict")
                unknown = set(updates) - set(node.columns)
                if unknown:
                    raise SchemaError(
                        "update references unknown column(s) %s"
                        % sorted(repr(c) for c in unknown))
                pk_key = vkey(pk)
                exists, cur_vals = current(pk_key)
                if not exists:
                    raise ConstraintError(
                        "update: no row with primary key %r in table %r"
                        % (pk, table_name))
                if node.primary_key in updates and \
                        not veq(updates[node.primary_key], pk):
                    raise ConstraintError(
                        "cannot modify primary key column %r of table %r"
                        % (node.primary_key, table_name))
                if pk_key not in o:
                    o[pk_key] = node.get_by_pk(pk_key)
                vals = list(cur_vals)
                for c, v in updates.items():
                    vals[node._cidx[c]] = v
                f[pk_key] = tuple(vals)

            elif tag == "delete":
                if len(op) != 3:
                    raise SchemaError("delete takes (tag, table, pk)")
                pk = op[2]
                pk_key = vkey(pk)
                exists, _cur = current(pk_key)
                if not exists:
                    raise ConstraintError(
                        "delete: no row with primary key %r in table %r"
                        % (pk, table_name))
                if pk_key not in o:
                    o[pk_key] = node.get_by_pk(pk_key)
                f[pk_key] = _DELETED

            else:
                raise SchemaError("unknown operation tag %r" % (tag,))

        # ================= phase B: apply to base tables ===================
        table_changes = {}   # node -> list of (pk_key, old_or_None, new_or_None)
        for tname, o in orig.items():
            node = self._nodes[tname]
            f = final[tname]
            changes = []
            for pk_key, old_vals in o.items():
                entry = f.get(pk_key, _ABSENT)
                new_vals = None
                if entry is not _ABSENT and entry is not _DELETED:
                    new_vals = entry
                if _veq_tuples(old_vals, new_vals):
                    continue
                changes.append((pk_key, old_vals, new_vals))
            if changes:
                for pk_key, old_vals, new_vals in changes:
                    if old_vals is None:
                        node.insert_row(new_vals)
                    elif new_vals is None:
                        node.remove_row(pk_key)
                    else:
                        node.set_row(pk_key, new_vals)
                table_changes[node] = changes

        # net row deltas per touched table
        for node, changes in table_changes.items():
            delta = {}
            for _pk, old_vals, new_vals in changes:
                if old_vals is not None:
                    okr = node.make_rowkey(old_vals)
                    delta[okr] = delta.get(okr, 0) - 1
                if new_vals is not None:
                    nkr = node.make_rowkey(new_vals)
                    delta[nkr] = delta.get(nkr, 0) + 1
            node.delta_out = {k: v for k, v in delta.items() if v != 0}

        # ================= phase C: propagate through the view DAG ==========
        changed = {node: node.delta_out for node in table_changes}
        for node in self._nodes.values():
            if node.kind != "table":
                node.delta_out = {}
        for view in self._topo_order():
            deltas = [changed.get(src) or {} for src in view.sources]
            if not any(deltas):
                view.delta_out = {}
                continue
            view.update(deltas)
            changed[view] = view.delta_out

        # ================= phase D: commit + notify =========================
        self._version += 1
        order = self._topo_order()
        for view in order:
            d = changed.get(view)
            if not d:
                continue
            targets = [(vn, cb) for sid, (vn, cb)
                       in self._subscribers.items() if vn == view.name]
            if not targets:
                continue
            # build one fresh payload per subscriber so mutations by one
            # callback can never affect another subscriber or internal state
            for _vn, cb in targets:
                rows = []
                for rk, w in d.items():
                    if w == 0:
                        continue
                    ent = view.bag.get(rk)
                    values = ent[0] if ent is not None else unkey(rk)
                    rows.append((w, dict(zip(view.columns, values))))
                if rows:
                    cb(view.name, rows)
        return self._version
