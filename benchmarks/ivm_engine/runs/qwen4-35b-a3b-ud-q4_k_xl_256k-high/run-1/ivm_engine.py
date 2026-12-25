"""Incremental View Maintenance (IVM) Engine.

Maintains arbitrary DAGs of relational materialized views incrementally so
that each committed batch costs O(delta) work per affected view instead of
recomputing views from scratch.

Public API
----------
IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError

Design
------
* Values are stored in *canonical* form: ``bool`` values are wrapped in a
  ``_Bool`` marker so ``True != 1`` / ``False != 0`` while ``int`` and
  ``float`` still compare numerically (``1 == 1.0``).  Canonical hash/eq are
  consistent, so canonical row tuples work directly as dict keys.
* A view's materialized state is ``rows: dict[key -> [mult, raw]]`` where
  ``key`` is the canonical tuple and ``raw`` the tuple of original values.
* Base tables record the *net* per-key delta of a batch (insert/delete/update
  coalesce into net +1/-1 entries).  Views are then processed once per batch
  in topological order; each view converts its incoming delta (a list of
  ``(weight, key, raw)`` entries per upstream) into an outgoing delta with
  operator-specific incremental logic:
    - filter / project / distinct / union_all: row-level, O(delta)
    - join: per-side join-key indexes + per-left-row match counts
    - aggregate: per-group statistics; lazy-deletion heaps for MIN/MAX
    - window / top_k: per-partition ordered structures (bisect-based);
      only touched partitions are ever recomputed
    - recursive_union: DRed -- over-derive the affected subgraph on deletion,
      then re-derive on a worklist; insertions forward-chain to the fixed point
* Atomicity: every op is first validated against a per-table overlay that
  layers intra-batch state; only when all ops validate are base tables
  mutated and views cascaded.  A failure therefore leaves zero partial state
  and zero notifications.
"""

from __future__ import annotations

import bisect
import heapq
from collections import deque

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
    """Invalid schema, names, operators, expressions, predicates or limits."""


class ConstraintError(IVMError):
    """Primary-key / row-existence constraint violation."""


class DependencyError(IVMError):
    """Dropping a view that other views still depends on."""


# --------------------------------------------------------------------------
# Type-safe canonical values
# --------------------------------------------------------------------------

class _Bool:
    """Canonical wrapper for bools so True/False never equal 1/0."""

    __slots__ = ("v",)

    def __init__(self, v):
        self.v = v

    def __eq__(self, other):
        if isinstance(other, _Bool):
            return self.v == other.v
        return False

    def __ne__(self, other):
        return not self.__eq__(other)

    def __hash__(self):
        return hash(("@ivm_bool", self.v))

    def __lt__(self, other):
        if isinstance(other, _Bool):
            return self.v < other.v
        return NotImplemented

    def __le__(self, other):
        if isinstance(other, _Bool):
            return self.v <= other.v
        return NotImplemented

    def __gt__(self, other):
        if isinstance(other, _Bool):
            return self.v > other.v
        return NotImplemented

    def __ge__(self, other):
        if isinstance(other, _Bool):
            return self.v >= other.v
        return NotImplemented

    def __repr__(self):  # pragma: no cover
        return f"_Bool({self.v})"


def canon(v):
    """Canonical, hashable, type-safe-equality form of a value."""
    if isinstance(v, bool):
        return _Bool(v)
    return v


def dec(e):
    """Decode a canonical value back to its original Python value."""
    if isinstance(e, _Bool):
        return e.v
    return e


def ceq(a, b):
    """Type-safe equality on canonical values (bool distinct from numbers)."""
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, _Bool) or isinstance(b, _Bool):
        return isinstance(a, _Bool) and isinstance(b, _Bool) and a.v == b.v
    return bool(a == b)


def _rank(v):
    if v is None:
        return 0
    if isinstance(v, _Bool):
        return 1
    if isinstance(v, (int, float)):
        return 2
    if isinstance(v, str):
        return 3
    if isinstance(v, bytes):
        return 4
    return 5


def vless(a, b):
    """Deterministic less-than on canonical values (None never passed in)."""
    ra, rb = _rank(a), _rank(b)
    if ra != rb:
        return ra < rb
    if ra == 1:
        return a.v < b.v
    try:
        return bool(a < b)
    except TypeError:
        return repr(a) < repr(b)


class OrdV:
    """Sortable/heapable wrapper around a canonical value (min or max mode)."""

    __slots__ = ("v", "rev")

    def __init__(self, v, rev=False):
        self.v = v
        self.rev = rev

    def __lt__(self, other):
        return vless(other.v, self.v) if self.rev else vless(self.v, other.v)

    def __gt__(self, other):
        return vless(self.v, other.v) if self.rev else vless(other.v, self.v)

    def __le__(self, other):
        return not self.__gt__(other)

    def __ge__(self, other):
        return not self.__lt__(other)

    def __eq__(self, other):
        if isinstance(other, OrdV):
            return ceq(self.v, other.v)
        return NotImplemented

    def __hash__(self):
        return hash(("@ivm_ordv", self.v))


class _KV:
    """Sort-key element implementing the ASC/DESC + None-placement rules."""

    __slots__ = ("v", "desc")

    def __init__(self, v, desc):
        self.v = v
        self.desc = desc

    def __eq__(self, other):
        if not isinstance(other, _KV):
            return NotImplemented
        return ceq(self.v, other.v)

    def __lt__(self, other):
        a, b = self.v, other.v
        an, bn = a is None, b is None
        if an or bn:
            if an and bn:
                return False
            # None sorts LAST in ASC and FIRST in DESC.
            return self.desc if an else not self.desc
        if self.desc:
            return vless(b, a)
        return vless(a, b)


def make_sort_key(raw, order_by, all_cols, col_idx):
    """Fully deterministic sort key for a raw row tuple.

    ``order_by`` columns come first (with direction); every remaining column
    follows in schema order ascending (None last).
    """
    key = [_KV(canon(raw[col_idx[c]]), d == "DESC") for c, d in order_by]
    ordered = {c for c, _ in order_by}
    for c in all_cols:
        if c not in ordered:
            key.append(_KV(canon(raw[col_idx[c]]), False))
    return tuple(key)


# --------------------------------------------------------------------------
# Predicates & expressions
# --------------------------------------------------------------------------

_PRED_OPS = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}


def _normalize_pred_op(op):
    if not isinstance(op, str):
        raise SchemaError(f"invalid predicate operator: {op!r}")
    u = " ".join(op.strip().upper().split())
    if u not in _PRED_OPS:
        raise SchemaError(f"invalid predicate operator: {op!r}")
    return u


def eval_pred(colval, op, val):
    """SQL-NULL-aware predicate on canonical values."""
    if op == "IS NULL":
        return colval is None
    if op == "IS NOT NULL":
        return colval is not None
    if colval is None or val is None:
        return False
    if op == "=":
        return ceq(colval, val)
    if op == "!=":
        return not ceq(colval, val)
    if op == "IN":
        for item in val:
            if ceq(colval, item):
                return True
        return False
    try:
        if op == "<":
            return bool(colval < val)
        if op == "<=":
            return bool(colval <= val)
        if op == ">":
            return bool(colval > val)
        return bool(colval >= val)
    except TypeError:
        return False


class _Expr:
    """Compiled projection expression."""

    __slots__ = ("kind", "a", "b", "name")

    def __init__(self, kind, a=None, b=None, name=None):
        self.kind = kind
        self.a = a
        self.b = b
        self.name = name

    def eval(self, env):
        k = self.kind
        if k == "col":
            return env[self.name]
        if k == "lit":
            return self.a
        if k == "coalesce":
            for sub in self.a:
                v = sub.eval(env)
                if v is not None:
                    return v
            return None
        a = self.a.eval(env)
        b = self.b.eval(env)
        if a is None or b is None:
            return None
        try:
            if k == "add":
                return a + b
            if k == "sub":
                return a - b
            if k == "mul":
                return a * b
            # div
            if isinstance(b, _Bool):
                return float(a) / 1.0 if b.v else None
            if b == 0:
                return None
            return a / b
        except (TypeError, ZeroDivisionError):
            return None


def compile_expr(e, col_set, where):
    """Validate + compile a projection expression."""
    if isinstance(e, str):
        if e not in col_set:
            raise SchemaError(f"unknown column {e!r} in {where}")
        return _Expr("col", name=e)
    if not isinstance(e, tuple) or not e:
        raise SchemaError(f"invalid expression {e!r} in {where}")
    tag = e[0]
    if not isinstance(tag, str):
        raise SchemaError(f"invalid expression {e!r} in {where}")
    if tag == "col":
        if len(e) != 2 or not isinstance(e[1], str):
            raise SchemaError(f"invalid expression {e!r} in {where}")
        if e[1] not in col_set:
            raise SchemaError(f"unknown column {e[1]!r} in {where}")
        return _Expr("col", name=e[1])
    if tag == "lit":
        if len(e) != 2:
            raise SchemaError(f"invalid expression {e!r} in {where}")
        return _Expr("lit", a=e[1])
    if tag in ("add", "sub", "mul", "div"):
        if len(e) != 3:
            raise SchemaError(f"invalid expression {e!r} in {where}")
        return _Expr(tag,
                     a=compile_expr(e[1], col_set, where),
                     b=compile_expr(e[2], col_set, where))
    if tag == "coalesce":
        if len(e) < 2:
            raise SchemaError(f"coalesce needs >= 1 argument in {where}")
        return _Expr("coalesce",
                     a=tuple(compile_expr(x, col_set, where) for x in e[1:]))
    raise SchemaError(f"unknown expression operator {tag!r} in {where}")


def _norm_dir(d):
    if not isinstance(d, str):
        raise SchemaError(f"invalid sort direction: {d!r}")
    u = d.strip().upper()
    if u not in ("ASC", "DESC"):
        raise SchemaError(f"invalid sort direction: {d!r}")
    return u


def _validate_order_by(order_by, columns, where):
    if not isinstance(order_by, (list, tuple)) or len(order_by) == 0:
        raise SchemaError(f"{where}: order_by must be a non-empty list")
    norm = []
    seen = set()
    for item in order_by:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            raise SchemaError(f"{where}: invalid order_by item: {item!r}")
        col, direction = item
        if col not in columns:
            raise SchemaError(f"{where}: unknown column {col!r} in order_by")
        if col in seen:
            raise SchemaError(f"{where}: duplicate column {col!r} in order_by")
        seen.add(col)
        norm.append((col, _norm_dir(direction)))
    return norm


def _hashable_check(v, where):
    try:
        hash(canon(v))
    except TypeError:
        raise SchemaError(f"unhashable value in {where}: {v!r}")


# --------------------------------------------------------------------------
# Missing sentinel
# --------------------------------------------------------------------------

class _MISSING:
    __slots__ = ()

    def __repr__(self):  # pragma: no cover
        return "<missing>"


_MISSING = _MISSING()


# --------------------------------------------------------------------------
# Node base
# --------------------------------------------------------------------------

class _Node:
    """Common state for tables and views."""

    def __init__(self, name, columns):
        self.name = name
        self.columns = list(columns)
        self.col_idx = {c: i for i, c in enumerate(self.columns)}
        self.rows = {}            # key -> [mult, raw]
        self.upstream = []        # upstream nodes (duplicates allowed)
        self.downstream = []      # dependent views (deduplicated)
        self.upstream_names = []
        self._up_nodes = []

    def _emit(self, delta, key, raw, w):
        if w == 0:
            return
        entry = self.rows.get(key)
        if entry is None:
            self.rows[key] = [w, raw]
        else:
            entry[0] += w
            if entry[0] == 0:
                del self.rows[key]
        delta.append((w, key, raw))

    def _set_mult(self, key, raw, w):
        entry = self.rows.get(key)
        if entry is None:
            if w != 0:
                self.rows[key] = [w, raw]
        else:
            entry[0] += w
            if entry[0] == 0:
                del self.rows[key]

    def on_delta(self, inputs):
        raise NotImplementedError

    def full_recompute(self):
        raise NotImplementedError


# --------------------------------------------------------------------------
# Base table
# --------------------------------------------------------------------------

class _Table(_Node):
    def __init__(self, name, columns, primary_key):
        super().__init__(name, columns)
        self.primary_key = primary_key
        self.pk_index = {}     # canon(pk) -> row key
        self.row_by_pk = {}    # canon(pk) -> raw tuple

    def insert(self, row):
        pk_val = row.get(self.primary_key, _MISSING)
        if pk_val is _MISSING or pk_val is None:
            raise ConstraintError(
                f"insert into {self.name}: missing or None primary key value")
        cpk = canon(pk_val)
        if cpk in self.pk_index:
            raise ConstraintError(
                f"duplicate primary key {pk_val!r} in table {self.name}")
        raw = tuple(row.get(c) for c in self.columns)
        key = tuple(canon(v) for v in raw)
        self.pk_index[cpk] = key
        self.row_by_pk[cpk] = raw
        self.rows[key] = [1, raw]
        return key, raw

    def update(self, pk, updates):
        cpk = canon(pk)
        if cpk not in self.pk_index:
            raise ConstraintError(
                f"update on {self.name}: unknown primary key {pk!r}")
        old_key = self.pk_index[cpk]
        old_raw = self.row_by_pk[cpk]
        new_raw = list(old_raw)
        for c, v in updates.items():
            new_raw[self.col_idx[c]] = v
        new_raw = tuple(new_raw)
        new_key = tuple(canon(v) for v in new_raw)
        if new_key == old_key:
            return None
        del self.rows[old_key]
        self.pk_index[cpk] = new_key
        self.row_by_pk[cpk] = new_raw
        self.rows[new_key] = [1, new_raw]
        return old_key, old_raw, new_key, new_raw

    def delete(self, pk):
        cpk = canon(pk)
        if cpk not in self.pk_index:
            raise ConstraintError(
                f"delete on {self.name}: unknown primary key {pk!r}")
        key = self.pk_index.pop(cpk)
        raw = self.row_by_pk.pop(cpk)
        del self.rows[key]
        return key, raw


# --------------------------------------------------------------------------
# filter
# --------------------------------------------------------------------------

class _FilterView(_Node):
    def __init__(self, name, source, preds):
        super().__init__(name, source.columns)
        self.source_name = source.name
        self.preds = preds  # [(col_index, op, canon val)]

    def on_delta(self, inputs):
        out = []
        for _node, delta in inputs:
            for w, key, raw in delta:
                ok = True
                for ci, op, val in self.preds:
                    if not eval_pred(key[ci], op, val):
                        ok = False
                        break
                if ok:
                    self._emit(out, key, raw, w)
        return out

    def full_recompute(self):
        src = self._up_nodes[0]
        out = []
        for key, (mult, raw) in src.rows.items():
            ok = True
            for ci, op, val in self.preds:
                if not eval_pred(key[ci], op, val):
                    ok = False
                    break
            if ok:
                self._set_mult(key, raw, mult)
                out.append((mult, key, raw))
        return out


# --------------------------------------------------------------------------
# project
# --------------------------------------------------------------------------

class _ProjectView(_Node):
    def __init__(self, name, source, out_cols, compiled):
        super().__init__(name, out_cols)
        self.source_name = source.name
        self.compiled = compiled
        self._src_cols = source.columns
        self._src_idx = source.col_idx

    def _project_row(self, raw):
        env = dict(zip(self._src_cols, raw))
        return tuple(e.eval(env) for e in self.compiled)

    def on_delta(self, inputs):
        out = []
        for _node, delta in inputs:
            for w, _key, raw in delta:
                new_raw = self._project_row(raw)
                new_key = tuple(canon(v) for v in new_raw)
                self._emit(out, new_key, new_raw, w)
        return out

    def full_recompute(self):
        src = self._up_nodes[0]
        out = []
        for _key, (mult, raw) in src.rows.items():
            new_raw = self._project_row(raw)
            new_key = tuple(canon(v) for v in new_raw)
            self._set_mult(new_key, new_raw, mult)
            out.append((mult, new_key, new_raw))
        return out


# --------------------------------------------------------------------------
# distinct
# --------------------------------------------------------------------------

class _DistinctView(_Node):
    def __init__(self, name, source):
        super().__init__(name, source.columns)
        self.source_name = source.name
        self.src_counts = {}  # key -> source multiplicity

    def on_delta(self, inputs):
        out = []
        for _node, delta in inputs:
            for w, key, raw in delta:
                old = self.src_counts.get(key, 0)
                new = old + w
                if new > 0:
                    self.src_counts[key] = new
                else:
                    self.src_counts.pop(key, None)
                d = (1 if new > 0 else 0) - (1 if old > 0 else 0)
                if d != 0:
                    self._emit(out, key, raw, d)
        return out

    def full_recompute(self):
        src = self._up_nodes[0]
        out = []
        for key, (mult, raw) in src.rows.items():
            self.src_counts[key] = mult
            self._set_mult(key, raw, 1)
            out.append((1, key, raw))
        return out


# --------------------------------------------------------------------------
# union_all
# --------------------------------------------------------------------------

class _UnionView(_Node):
    def __init__(self, name, sources):
        super().__init__(name, sources[0].columns)
        self.source_names = [s.name for s in sources]

    def on_delta(self, inputs):
        out = []
        for _node, delta in inputs:
            for w, key, raw in delta:
                self._emit(out, key, raw, w)
        return out

    def full_recompute(self):
        out = []
        for src in self._up_nodes:
            for key, (mult, raw) in src.rows.items():
                self._set_mult(key, raw, mult)
                out.append((mult, key, raw))
        return out


# --------------------------------------------------------------------------
# join
# --------------------------------------------------------------------------

class _JoinView(_Node):
    def __init__(self, name, left, right, on, how, lp, rp):
        if how in ("inner", "left"):
            cols = [lp + c for c in left.columns] + [rp + c for c in right.columns]
            if len(set(cols)) != len(cols):
                raise SchemaError(f"join {name}: output column collision")
        else:  # semi / anti
            cols = [lp + c for c in left.columns]
        super().__init__(name, cols)
        self.left_name = left.name
        self.right_name = right.name
        self.how = how
        self.on = list(on)
        self.lp = lp
        self.rp = rp
        self.nR = len(right.columns)
        self._left_node = left
        self._right_node = right
        self._self = left is right
        self._li = [left.col_idx[c] for c, _ in on]
        self._ri = [right.col_idx[c] for _, c in on]
        # side mirrors
        self.L = {}      # lkey -> [mult, raw]
        self.R = {}      # rkey -> [mult, raw]
        self.Lbyk = {}   # join key -> set of lkeys (None-key rows excluded)
        self.Rbyk = {}
        self.lmatch = {}  # lkey -> total matching right multiplicity

    # -- mirror maintenance --------------------------------------------------
    def _add_side(self, side, key, raw, w):
        mirror = self.L if side == "l" else self.R
        byk = self.Lbyk if side == "l" else self.Rbyk
        idxs = self._li if side == "l" else self._ri
        jk = tuple(key[i] for i in idxs)
        has_none = any(v is None for v in jk)
        entry = mirror.get(key)
        if w > 0:
            if entry is None:
                mirror[key] = [w, raw]
            else:
                entry[0] += w
            if not has_none:
                byk.setdefault(jk, set()).add(key)
        else:
            if entry is not None:
                entry[0] += w
                if entry[0] == 0:
                    del mirror[key]
            if not has_none and jk in byk:
                byk[jk].discard(key)
                if not byk[jk]:
                    del byk[jk]

    # -- delta ---------------------------------------------------------------
    def on_delta(self, inputs):
        out = []
        if self._self:
            d = inputs[0][1]
            for w, key, raw in d:
                self._apply_left(w, key, raw, out)
            for w, key, raw in d:
                self._apply_right(w, key, raw, out)
        else:
            for node, d in inputs:
                if node is self._left_node:
                    for w, key, raw in d:
                        self._apply_left(w, key, raw, out)
                else:
                    for w, key, raw in d:
                        self._apply_right(w, key, raw, out)
        return out

    def _apply_left(self, w, key, raw, out):
        jk = tuple(key[i] for i in self._li)
        has_none = any(v is None for v in jk)
        how = self.how
        matches = None
        total = 0
        if not has_none:
            matches = self.Rbyk.get(jk)
            if matches:
                for rk in matches:
                    total += self.R[rk][0]
        if how == "inner":
            if matches:
                for rk in matches:
                    self._emit(out, key + (rk,), raw + self.R[rk][1],
                               w * self.R[rk][0])
        elif how == "left":
            if matches:
                for rk in matches:
                    self._emit(out, key + (rk,), raw + self.R[rk][1],
                               w * self.R[rk][0])
            if total == 0:
                self._emit(out, key + (None,) * self.nR,
                           raw + (None,) * self.nR, w)
        elif how == "semi":
            if total > 0:
                self._emit(out, key, raw, w)
        else:  # anti
            if total == 0:
                self._emit(out, key, raw, w)
        self._add_side("l", key, raw, w)
        if how != "inner" and not has_none:
            if w > 0:
                self.lmatch[key] = total
            else:
                ent = self.L.get(key)
                if ent is None or ent[0] == 0:
                    self.lmatch.pop(key, None)

    def _apply_right(self, w, key, raw, out):
        jk = tuple(key[i] for i in self._ri)
        has_none = any(v is None for v in jk)
        how = self.how
        matches = None
        if not has_none:
            matches = self.Lbyk.get(jk)
        if how == "inner":
            if matches:
                for lk in matches:
                    self._emit(out, lk + (key,), self.L[lk][1] + raw,
                               w * self.L[lk][0])
        elif how == "left":
            if matches:
                for lk in matches:
                    self._emit(out, lk + (key,), self.L[lk][1] + raw,
                               w * self.L[lk][0])
                for lk in matches:
                    m = self.L[lk][0]
                    old = self.lmatch.get(lk, 0)
                    new = old + w
                    if old == 0 and new > 0:
                        self._emit(out, lk + (None,) * self.nR,
                                   self.L[lk][1] + (None,) * self.nR, -m)
                    elif old > 0 and new == 0:
                        self._emit(out, lk + (None,) * self.nR,
                                   self.L[lk][1] + (None,) * self.nR, m)
                    if new > 0:
                        self.lmatch[lk] = new
                    else:
                        self.lmatch.pop(lk, None)
        elif how == "semi":
            if matches:
                for lk in matches:
                    m = self.L[lk][0]
                    old = self.lmatch.get(lk, 0)
                    new = old + w
                    if old == 0 and new > 0:
                        self._emit(out, lk, self.L[lk][1], m)
                    elif old > 0 and new == 0:
                        self._emit(out, lk, self.L[lk][1], -m)
                    if new > 0:
                        self.lmatch[lk] = new
                    else:
                        self.lmatch.pop(lk, None)
        else:  # anti
            if matches:
                for lk in matches:
                    m = self.L[lk][0]
                    old = self.lmatch.get(lk, 0)
                    new = old + w
                    if old == 0 and new > 0:
                        self._emit(out, lk, self.L[lk][1], -m)
                    elif old > 0 and new == 0:
                        self._emit(out, lk, self.L[lk][1], m)
                    if new > 0:
                        self.lmatch[lk] = new
                    else:
                        self.lmatch.pop(lk, None)
        self._add_side("r", key, raw, w)

    # -- full recompute ------------------------------------------------------
    def full_recompute(self):
        left = self._up_nodes[0]
        right = self._up_nodes[1]
        for key, (mult, raw) in left.rows.items():
            self._add_side("l", key, raw, mult)
        for key, (mult, raw) in right.rows.items():
            self._add_side("r", key, raw, mult)
        for jk, lkeys in self.Lbyk.items():
            rkeys = self.Rbyk.get(jk)
            if rkeys:
                total = sum(self.R[rk][0] for rk in rkeys)
                if total > 0:
                    for lk in lkeys:
                        self.lmatch[lk] = total
        out = []
        how = self.how
        if how in ("inner", "left"):
            for lk, (lm, lraw) in self.L.items():
                jk = tuple(lk[i] for i in self._li)
                has_none = any(v is None for v in jk)
                matches = self.Rbyk.get(jk) if not has_none else None
                if matches:
                    for rk in matches:
                        rm = self.R[rk][0]
                        k2 = lk + (rk,)
                        r2 = lraw + self.R[rk][1]
                        self._set_mult(k2, r2, lm * rm)
                        out.append((lm * rm, k2, r2))
                if how == "left" and not matches:
                    pad_key = lk + (None,) * self.nR
                    pad_raw = lraw + (None,) * self.nR
                    self._set_mult(pad_key, pad_raw, lm)
                    out.append((lm, pad_key, pad_raw))
        elif how == "semi":
            for lk, (lm, lraw) in self.L.items():
                if self.lmatch.get(lk, 0) > 0:
                    self._set_mult(lk, lraw, lm)
                    out.append((lm, lk, lraw))
        else:
            for lk, (lm, lraw) in self.L.items():
                if self.lmatch.get(lk, 0) == 0:
                    self._set_mult(lk, lraw, lm)
                    out.append((lm, lk, lraw))
        return out


# --------------------------------------------------------------------------
# aggregate
# --------------------------------------------------------------------------

class _AggGroup:
    __slots__ = ("count", "cstats", "minh", "maxh")

    def __init__(self):
        self.count = 0
        self.cstats = {}   # col index -> [nonnull_count, sum]
        self.minh = {}     # col index -> (heap, counts)
        self.maxh = {}

class _AggregateView(_Node):
    def __init__(self, name, source, group_by, aggs, having):
        out_cols = list(group_by) + list(aggs.keys())
        if len(set(out_cols)) != len(out_cols):
            raise SchemaError(f"aggregate {name}: duplicate output column names")
        if not isinstance(aggs, dict) or not aggs:
            raise SchemaError(f"aggregate {name}: aggs must be non-empty")
        super().__init__(name, out_cols)
        self.source_name = source.name
        self.group_by = list(group_by)
        self.aggs = dict(aggs)
        self._gcols = [source.col_idx[c] for c in self.group_by]
        self.agg_specs = []  # (func, source col index or None, out_col)
        for oc, spec in aggs.items():
            if not isinstance(spec, (list, tuple)) or len(spec) != 2:
                raise SchemaError(f"aggregate {name}: invalid agg spec {spec!r}")
            func, col = spec
            if not isinstance(func, str):
                raise SchemaError(f"aggregate {name}: invalid aggregate function")
            f = func.strip().upper()
            if f not in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
                raise SchemaError(f"aggregate {name}: unknown function {func!r}")
            if col == "*":
                if f != "COUNT":
                    raise SchemaError(f"aggregate {name}: {f} does not accept '*'")
                self.agg_specs.append((f, None, oc))
            else:
                if col not in source.col_idx:
                    raise SchemaError(f"aggregate {name}: unknown column {col!r}")
                self.agg_specs.append((f, source.col_idx[col], oc))
        self.having_specs = None
        if having is not None:
            self.having_specs = []
            for item in having:
                if not isinstance(item, (list, tuple)) or len(item) not in (2, 3):
                    raise SchemaError(f"aggregate {name}: invalid having item")
                oc, op = item[0], item[1]
                val = item[2] if len(item) == 3 else None
                if oc not in self.col_idx:
                    raise SchemaError(f"aggregate {name}: unknown having column {oc!r}")
                self.having_specs.append(
                    (self.col_idx[oc], _normalize_pred_op(op), canon(val)))
        self.groups = {}      # gkey -> _AggGroup
        self._out_state = {}  # gkey -> (out_key, out_raw) currently emitted
        # unique source columns needing [nonnull_count, sum] statistics
        self._stat_cols = sorted({ci for _f, ci, _o in self.agg_specs
                                  if ci is not None})

    # -- group state ---------------------------------------------------------
    def _add_row(self, g, raw, w):
        g.count += w
        for ci in self._stat_cols:
            val = raw[ci]
            if val is None:
                continue
            st = g.cstats.get(ci)
            if st is None:
                st = [0, 0]
                g.cstats[ci] = st
            st[0] += w
            st[1] += w * val
        for func, ci, _oc in self.agg_specs:
            if func not in ("MIN", "MAX") or ci is None:
                continue
            val = raw[ci]
            if val is None:
                continue
            rev = func == "MAX"
            d = g.maxh if rev else g.minh
            hm = d.get(ci)
            if hm is None:
                hm = ([], {})
                d[ci] = hm
            heap, cnts = hm
            ov = OrdV(canon(val), rev)
            cnts[ov] = cnts.get(ov, 0) + w
            if w > 0:
                heapq.heappush(heap, ov)

    def _minmax_val(self, g, ci, rev):
        d = g.maxh if rev else g.minh
        hm = d.get(ci)
        if hm is None:
            return None
        heap, cnts = hm
        while heap:
            top = heap[0]
            if cnts.get(top, 0) > 0:
                return dec(top.v)
            heapq.heappop(heap)
        return None

    def _agg_value(self, g, func, ci):
        if func == "COUNT":
            if ci is None:
                return g.count
            st = g.cstats.get(ci)
            return st[0] if st else 0
        if ci is None:
            return None
        st = g.cstats.get(ci)
        cnt = st[0] if st else 0
        if func == "SUM":
            return st[1] if cnt > 0 else None
        if func == "AVG":
            return st[1] / cnt if cnt > 0 else None
        return self._minmax_val(g, ci, func == "MAX")

    def _out_row(self, gkey, g):
        vals = [dec(x) for x in gkey]
        for func, ci, _oc in self.agg_specs:
            vals.append(self._agg_value(g, func, ci))
        return tuple(vals)

    def _passes_having(self, out_raw):
        if self.having_specs is None:
            return True
        for ci, op, val in self.having_specs:
            if not eval_pred(canon(out_raw[ci]), op, val):
                return False
        return True

    # -- delta ---------------------------------------------------------------
    def on_delta(self, inputs):
        out = []
        for _node, delta in inputs:
            for w, key, raw in delta:
                gkey = tuple(key[i] for i in self._gcols) if self._gcols else ()
                g = self.groups.get(gkey)
                if g is None:
                    g = _AggGroup()
                    self.groups[gkey] = g
                self._add_row(g, raw, w)
                was = self._out_state.get(gkey)
                if g.count == 0 and self.group_by:
                    if was is not None:
                        self._emit(out, was[0], was[1], -1)
                        del self._out_state[gkey]
                    self.groups.pop(gkey, None)
                    continue
                new_out = self._out_row(gkey, g)
                if self._passes_having(new_out):
                    new_key = tuple(canon(v) for v in new_out)
                    if was is None:
                        self._out_state[gkey] = (new_key, new_out)
                        self._emit(out, new_key, new_out, 1)
                    elif was[0] != new_key:
                        self._emit(out, was[0], was[1], -1)
                        self._emit(out, new_key, new_out, 1)
                        self._out_state[gkey] = (new_key, new_out)
                else:
                    if was is not None:
                        self._emit(out, was[0], was[1], -1)
                        del self._out_state[gkey]
        return out

    # -- full recompute -------------------------------------------------------
    def full_recompute(self):
        src = self._up_nodes[0]
        grouped = {}
        for key, (mult, raw) in src.rows.items():
            gkey = tuple(key[i] for i in self._gcols) if self._gcols else ()
            g = grouped.get(gkey)
            if g is None:
                g = _AggGroup()
                grouped[gkey] = g
            self._add_row(g, raw, mult)
        self.groups = grouped
        self._out_state = {}
        out = []
        if not self.group_by:
            g = grouped.get(())
            if g is None:
                g = _AggGroup()
                grouped[()] = g
                self.groups[()] = g
            self._emit_full((), g, out)
        else:
            for gkey, g in grouped.items():
                if g.count > 0:
                    self._emit_full(gkey, g, out)
        return out

    def _emit_full(self, gkey, g, out):
        out_raw = self._out_row(gkey, g)
        if self._passes_having(out_raw):
            out_key = tuple(canon(v) for v in out_raw)
            self._out_state[gkey] = (out_key, out_raw)
            self._set_mult(out_key, out_raw, 1)
            out.append((1, out_key, out_raw))


# --------------------------------------------------------------------------
# window
# --------------------------------------------------------------------------

_WIN_FUNCS = {"ROW_NUMBER", "RANK", "DENSE_RANK", "RUNNING_SUM", "LAG", "LEAD"}


class _WindowView(_Node):
    def __init__(self, name, source, partition_by, order_by, windows):
        out_cols = list(source.columns) + list(windows.keys())
        if len(set(out_cols)) != len(out_cols):
            raise SchemaError(f"window {name}: duplicate output column names")
        if not isinstance(windows, dict) or not windows:
            raise SchemaError(f"window {name}: windows must be non-empty dict")
        super().__init__(name, out_cols)
        self.source_name = source.name
        self.partition_by = list(partition_by)
        self.order_by = _validate_order_by(order_by, source.columns,
                                           f"window {name}")
        self._src_cols = source.columns
        self._src_idx = source.col_idx
        self.win_specs = []
        for oc, spec in windows.items():
            if not isinstance(spec, (list, tuple)) or len(spec) != 2:
                raise SchemaError(f"window {name}: invalid window spec {spec!r}")
            func, col = spec
            if not isinstance(func, str):
                raise SchemaError(f"window {name}: invalid window function")
            f = func.strip().upper()
            if f not in _WIN_FUNCS:
                raise SchemaError(f"window {name}: unknown function {func!r}")
            if f in ("RUNNING_SUM", "LAG", "LEAD"):
                if col not in source.col_idx:
                    raise SchemaError(f"window {name}: unknown column {col!r}")
                self.win_specs.append((f, source.col_idx[col]))
            else:
                if col is not None:
                    raise SchemaError(f"window {name}: {f} takes no column")
                self.win_specs.append((f, None))
        self._pcols = [source.col_idx[c] for c in self.partition_by]
        self._ocols = [source.col_idx[c] for c, _ in self.order_by]
        self.nob = len(self.order_by)
        # partition state: pkey -> list of entries [sk, counter, key, raw,
        #                                              extra, outkey]
        self.parts = {}
        self._counter = 0

    def _pkey_of(self, key):
        if not self._pcols:
            return ()
        return tuple(key[i] for i in self._pcols)

    def _new_entry(self, key, raw):
        sk = make_sort_key(raw, self.order_by, self._src_cols, self._src_idx)
        self._counter += 1
        return [sk, self._counter, key, raw, None, None]

    def _compute_extras(self, items):
        n = len(items)
        ncols = self.nob
        extras = [None] * n
        ranks = [0] * n
        dense = [0] * n
        run = {}
        specs = self.win_specs
        for i in range(n):
            sk = items[i][0]
            if i == 0:
                ranks[0] = 1
                dense[0] = 1
            else:
                prev = items[i - 1][0]
                same = True
                for j in range(ncols):
                    if not (sk[j] == prev[j]):
                        same = False
                        break
                ranks[i] = ranks[i - 1] if same else i + 1
                dense[i] = dense[i - 1] + (0 if same else 1)
            raw = items[i][3]
            extra = []
            for f, ci in specs:
                if f == "ROW_NUMBER":
                    extra.append(i + 1)
                elif f == "RANK":
                    extra.append(ranks[i])
                elif f == "DENSE_RANK":
                    extra.append(dense[i])
                elif f == "RUNNING_SUM":
                    v = raw[ci]
                    if v is not None:
                        try:
                            run[ci] = run.get(ci, 0) + v
                        except TypeError:
                            pass  # non-numeric value: running sum unchanged
                    extra.append(run.get(ci))
                elif f == "LAG":
                    extra.append(items[i - 1][3][ci] if i > 0 else None)
                else:  # LEAD
                    extra.append(items[i + 1][3][ci] if i < n - 1 else None)
            extras[i] = tuple(extra)
        return extras

    def _insert_entry(self, items, key, raw):
        ent = self._new_entry(key, raw)
        sk, ctr = ent[0], ent[1]
        lo, hi = 0, len(items)
        while lo < hi:
            mid = (lo + hi) // 2
            m = items[mid]
            if m[0] < sk or (m[0] == sk and m[1] < ctr):
                lo = mid + 1
            else:
                hi = mid
        items.insert(lo, ent)

    def _remove_entry(self, items, key):
        for i, ent in enumerate(items):
            if ent[2] == key:
                items.pop(i)
                return True
        return False

    def _update_partition(self, pk, entries, out):
        part = self.parts.get(pk)
        if part is None:
            part = []
            self.parts[pk] = part
        # old output map: outkey -> [mult, raw]
        old_map = {}
        for ent in part:
            ok = ent[5]
            e = old_map.get(ok)
            if e is None:
                old_map[ok] = [1, ent[3] + ent[4]]
            else:
                e[0] += 1
        for w, key, raw in entries:
            if w < 0:
                for _ in range(-w):
                    self._remove_entry(part, key)
        for w, key, raw in entries:
            if w > 0:
                for _ in range(w):
                    self._insert_entry(part, key, raw)
        extras = self._compute_extras(part)
        for ent, ex in zip(part, extras):
            ent[4] = ex
            ent[5] = ent[2] + tuple(canon(v) for v in ex)
        new_map = {}
        for ent in part:
            ok = ent[5]
            e = new_map.get(ok)
            if e is None:
                new_map[ok] = [1, ent[3] + ent[4]]
            else:
                e[0] += 1
        for ok, (m, raw) in new_map.items():
            om = old_map.get(ok)
            d = m - (om[0] if om else 0)
            if d != 0:
                self._emit(out, ok, raw, d)
        for ok, (m, raw) in old_map.items():
            if ok not in new_map:
                self._emit(out, ok, raw, -m)
        if not part:
            del self.parts[pk]

    def on_delta(self, inputs):
        out = []
        delta = inputs[0][1]
        # Net the delta per source-row key first: upstream views may emit
        # intermediate states (e.g. -(k0) +(k1) -(k1) +(k2) when a COUNT and
        # a MIN change in the same batch).  Partition state depends only on
        # the net multiset change, and netting keeps delete-before-insert
        # orderings from corrupting it.
        net = {}
        for w, key, raw in delta:
            e = net.get(key)
            if e is None:
                net[key] = [w, raw]
            else:
                e[0] += w
        affected = {}
        for key, (w, raw) in net.items():
            if w:
                affected.setdefault(self._pkey_of(key), []).append((w, key, raw))
        for pk, entries in affected.items():
            self._update_partition(pk, entries, out)
        return out

    def full_recompute(self):
        src = self._up_nodes[0]
        grouped = {}
        for key, (mult, raw) in src.rows.items():
            grouped.setdefault(self._pkey_of(key), []).append((mult, key, raw))
        self.parts = {}
        for pk, entries in grouped.items():
            part = []
            self.parts[pk] = part
            for mult, key, raw in entries:
                for _ in range(mult):
                    self._insert_entry(part, key, raw)
            extras = self._compute_extras(part)
            for ent, ex in zip(part, extras):
                ent[4] = ex
                ent[5] = ent[2] + tuple(canon(v) for v in ex)
        out = []
        for part in self.parts.values():
            for ent in part:
                raw = ent[3] + ent[4]
                self._set_mult(ent[5], raw, 1)
                out.append((1, ent[5], raw))
        return out


# --------------------------------------------------------------------------
# top_k
# --------------------------------------------------------------------------

class _TopKView(_Node):
    def __init__(self, name, source, partition_by, order_by, k):
        super().__init__(name, source.columns)
        if isinstance(k, bool) or not isinstance(k, int):
            raise SchemaError(f"top_k {name}: k must be an int >= 0")
        if k < 0:
            raise SchemaError(f"top_k {name}: k must be >= 0")
        self.source_name = source.name
        self.partition_by = list(partition_by)
        self.order_by = _validate_order_by(order_by, source.columns,
                                           f"top_k {name}")
        self.k = k
        self._src_cols = source.columns
        self._src_idx = source.col_idx
        self._pcols = [source.col_idx[c] for c in self.partition_by]
        # pkey -> {"items": [[sk, counter, key, raw], ...], "out": {key: [mult, raw]}}
        self.parts = {}
        self._counter = 0

    def _pkey_of(self, key):
        if not self._pcols:
            return ()
        return tuple(key[i] for i in self._pcols)

    def _insert_item(self, items, key, raw):
        sk = make_sort_key(raw, self.order_by, self._src_cols, self._src_idx)
        self._counter += 1
        ent = [sk, self._counter, key, raw]
        lo, hi = 0, len(items)
        while lo < hi:
            mid = (lo + hi) // 2
            m = items[mid]
            if m[0] < sk or (m[0] == sk and m[1] < self._counter):
                lo = mid + 1
            else:
                hi = mid
        items.insert(lo, ent)

    def _remove_item(self, items, key):
        for i, ent in enumerate(items):
            if ent[2] == key:
                items.pop(i)
                return

    def _update_partition(self, pk, entries, out):
        part = self.parts.get(pk)
        if part is None:
            part = {"items": [], "out": {}}
            self.parts[pk] = part
        items = part["items"]
        outmap = part["out"]
        for w, key, raw in entries:
            if w > 0:
                for _ in range(w):
                    self._insert_item(items, key, raw)
            else:
                for _ in range(-w):
                    self._remove_item(items, key)
        new_out = {}
        for ent in items[:self.k]:
            e = new_out.get(ent[2])
            if e is None:
                new_out[ent[2]] = [1, ent[3]]
            else:
                e[0] += 1
        for ok, (m, raw) in new_out.items():
            om = outmap.get(ok)
            d = m - (om[0] if om else 0)
            if d != 0:
                self._emit(out, ok, raw, d)
        for ok, (m, raw) in outmap.items():
            if ok not in new_out:
                self._emit(out, ok, raw, -m)
        part["out"] = new_out
        if not items:
            del self.parts[pk]

    def on_delta(self, inputs):
        out = []
        delta = inputs[0][1]
        # net per key (see _WindowView.on_delta for rationale)
        net = {}
        for w, key, raw in delta:
            e = net.get(key)
            if e is None:
                net[key] = [w, raw]
            else:
                e[0] += w
        affected = {}
        for key, (w, raw) in net.items():
            if w:
                affected.setdefault(self._pkey_of(key), []).append((w, key, raw))
        for pk, entries in affected.items():
            self._update_partition(pk, entries, out)
        return out

    def full_recompute(self):
        src = self._up_nodes[0]
        grouped = {}
        for key, (mult, raw) in src.rows.items():
            grouped.setdefault(self._pkey_of(key), []).append((mult, key, raw))
        self.parts = {}
        out = []
        for pk, entries in grouped.items():
            items = []
            for mult, key, raw in entries:
                for _ in range(mult):
                    self._insert_item(items, key, raw)
            outmap = {}
            for ent in items[:self.k]:
                e = outmap.get(ent[2])
                if e is None:
                    outmap[ent[2]] = [1, ent[3]]
                    self._set_mult(ent[2], ent[3], 1)
                    out.append((1, ent[2], ent[3]))
                else:
                    e[0] += 1
            self.parts[pk] = {"items": items, "out": outmap}
        return out


# --------------------------------------------------------------------------
# recursive_union (DRed)
# --------------------------------------------------------------------------

class _RecursiveView(_Node):
    def __init__(self, name, base, step, on, project, rec_prefix,
                 step_prefix, max_iterations):
        base_cols = base.columns
        step_cols = step.columns
        rc = {rec_prefix + c for c in base_cols}
        sc = {step_prefix + c for c in step_cols}
        if rc & sc:
            raise SchemaError(
                f"recursive_union {name}: rec/step column namespace collision")
        on_pairs = []
        seen = set()
        if not isinstance(on, (list, tuple)) or not on:
            raise SchemaError(f"recursive_union {name}: on must be non-empty")
        for item in on:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                raise SchemaError(f"recursive_union {name}: invalid on pair")
            rc_, sc_ = item
            if rc_ not in base.col_idx:
                raise SchemaError(
                    f"recursive_union {name}: unknown rec column {rc_!r}")
            if sc_ not in step.col_idx:
                raise SchemaError(
                    f"recursive_union {name}: unknown step column {sc_!r}")
            if (rc_, sc_) in seen:
                raise SchemaError(f"recursive_union {name}: duplicate on pair")
            seen.add((rc_, sc_))
            on_pairs.append((base.col_idx[rc_], step.col_idx[sc_]))
        if not isinstance(project, dict) or not project:
            raise SchemaError(f"recursive_union {name}: project required")
        if list(project.keys()) != base_cols:
            raise SchemaError(
                f"recursive_union {name}: project columns must equal base columns")
        combined = rc | sc
        compiled = [compile_expr(project[oc], combined,
                                 f"recursive_union {name}")
                    for oc in project.keys()]
        super().__init__(name, base_cols)
        self.base_name = base.name
        self.step_name = step.name
        self.on_pairs = on_pairs
        self.rec_prefix = rec_prefix
        self.step_prefix = step_prefix
        self.max_iterations = max_iterations
        self.compiled = compiled
        self._step_cols = step.columns
        self._rec_col_idx = [i for i, _ in on_pairs]
        self._step_col_idx = [j for _, j in on_pairs]
        # DRed state
        self.R = set()             # fixed-point row keys (set semantics)
        self.base_mult = {}        # base key -> multiplicity (>0 = present)
        self.base_keys = set()     # base keys currently present
        self.S = {}                # step key -> multiplicity (>0 = live edge)
        self._S_raw_map = {}       # step key -> raw
        self.rec_index = {}        # rec on-key -> set of R keys
        self.step_index = {}       # step on-key -> set of live step keys
        self.derivations = {}      # dkey -> list of (rkey, skey)
        self.rec_derivors = {}     # rkey -> set of dkeys derived from rkey
        self.edge_derivors = {}    # skey -> set of dkeys derived via skey

    # -- helpers -------------------------------------------------------------
    def _rec_onkey(self, key):
        jk = tuple(key[i] for i in self._rec_col_idx)
        return None if any(v is None for v in jk) else jk

    def _step_onkey(self, key):
        jk = tuple(key[i] for i in self._step_col_idx)
        return None if any(v is None for v in jk) else jk

    def _project_row(self, rraw, sraw):
        env = {}
        rp, sp = self.rec_prefix, self.step_prefix
        for c, v in zip(self.columns, rraw):
            env[rp + c] = v
        for c, v in zip(self._step_cols, sraw):
            env[sp + c] = v
        return tuple(e.eval(env) for e in self.compiled)

    def _add_to_R(self, key, raw, out):
        self.R.add(key)
        jk = self._rec_onkey(key)
        if jk is not None:
            self.rec_index.setdefault(jk, set()).add(key)
        self._set_mult(key, raw, 1)
        out.append((1, key, raw))

    def _derive(self, rk, sk, out, queue):
        rraw = self.rows[rk][1]
        sraw = self._S_raw_map[sk]
        d_raw = self._project_row(rraw, sraw)
        dkey = tuple(canon(v) for v in d_raw)
        self.rec_derivors.setdefault(rk, set()).add(dkey)
        self.edge_derivors.setdefault(sk, set()).add(dkey)
        if dkey in self.R:
            self.derivations.setdefault(dkey, []).append((rk, sk))
            return
        self.derivations[dkey] = [(rk, sk)]
        self._add_to_R(dkey, d_raw, out)
        queue.append(dkey)

    def _drain(self, queue, out):
        while queue:
            rk = queue.popleft()
            jk = self._rec_onkey(rk)
            if jk is None:
                continue
            for sk in list(self.step_index.get(jk, ())):
                self._derive(rk, sk, out, queue)

    # -- fact insertion / deletion -------------------------------------------
    def _add_base(self, key, raw, w, out, queue):
        self.base_mult[key] = self.base_mult.get(key, 0) + w
        if key in self.base_keys:
            return
        self.base_keys.add(key)
        if key not in self.R:
            self._add_to_R(key, raw, out)
            queue.append(key)

    def _remove_base(self, key, n, out):
        m = self.base_mult.get(key, 0)
        if m > n:
            self.base_mult[key] = m - n
            return
        self.base_mult.pop(key, None)
        if key not in self.base_keys:
            return
        self.base_keys.discard(key)
        if key in self.R:
            out_set = self._over_derive({key})
            self._finalize_delete(out_set, out)

    def _add_edge(self, key, raw, w, out, queue):
        old = self.S.get(key, 0)
        self.S[key] = old + w
        self._S_raw_map[key] = raw
        if old > 0:
            return  # edge already live; derivations already recorded
        jk = self._step_onkey(key)
        if jk is not None:
            self.step_index.setdefault(jk, set()).add(key)
            for rk in list(self.rec_index.get(jk, ())):
                self._derive(rk, key, out, queue)

    def _remove_edge(self, key, n, out):
        old = self.S.get(key, 0)
        if old <= 0:
            return
        if old > n:
            self.S[key] = old - n
            return
        del self.S[key]
        self._S_raw_map.pop(key, None)
        jk = self._step_onkey(key)
        if jk is not None and jk in self.step_index:
            self.step_index[jk].discard(key)
            if not self.step_index[jk]:
                del self.step_index[jk]
        seeds = {dk for dk in self.edge_derivors.get(key, ()) if dk in self.R}
        if seeds:
            out_set = self._over_derive(seeds)
            self._finalize_delete(out_set, out)

    # -- DRed ----------------------------------------------------------------
    def _over_derive(self, seeds):
        out_set = set(seeds)
        dq = deque(seeds)
        while dq:
            d = dq.popleft()
            for d2 in self.rec_derivors.get(d, ()):
                if d2 in self.R and d2 not in out_set:
                    out_set.add(d2)
                    dq.append(d2)
        return out_set

    def _derivable(self, d, out_set, kept):
        if d in self.base_keys:
            return True
        for rk, sk in self.derivations.get(d, ()):
            if sk not in self.S:
                continue
            if rk in self.R and (rk not in out_set or rk in kept):
                return True
        return False

    def _finalize_delete(self, out_set, out):
        kept = set()
        pending = list(out_set)
        while pending:
            progressed = False
            nxt = []
            for d in pending:
                if self._derivable(d, out_set, kept):
                    kept.add(d)
                    progressed = True
                else:
                    nxt.append(d)
            pending = nxt
            if not progressed:
                break
        truly_deleted = out_set - kept
        for d in truly_deleted:
            self.R.discard(d)
            jk = self._rec_onkey(d)
            if jk is not None and jk in self.rec_index:
                self.rec_index[jk].discard(d)
                if not self.rec_index[jk]:
                    del self.rec_index[jk]
            self.rec_derivors.pop(d, None)
            for rk, sk in self.derivations.pop(d, ()):
                ed = self.edge_derivors.get(sk)
                if ed is not None:
                    ed.discard(d)
                rd = self.rec_derivors.get(rk)
                if rd is not None:
                    rd.discard(d)
            ent = self.rows.get(d)
            if ent is not None:
                self._emit(out, d, ent[1], -1)

    # -- delta -----------------------------------------------------------------
    def on_delta(self, inputs):
        out = []
        queue = deque()
        base_delta = inputs[0][1]
        step_delta = inputs[1][1] if len(inputs) > 1 else []
        # deletions first, then insertions: keeps the invariant
        # "state == least fixed point of current facts" after every step.
        for w, key, raw in base_delta:
            if w < 0:
                self._remove_base(key, -w, out)
        for w, key, raw in step_delta:
            if w < 0:
                self._remove_edge(key, -w, out)
        for w, key, raw in base_delta:
            if w > 0:
                self._add_base(key, raw, w, out, queue)
        for w, key, raw in step_delta:
            if w > 0:
                self._add_edge(key, raw, w, out, queue)
        self._drain(queue, out)
        return out

    def full_recompute(self):
        base = self._up_nodes[0]
        step = self._up_nodes[1]
        out = []
        queue = deque()
        for key, (mult, raw) in step.rows.items():
            self._S_raw_map[key] = raw
            self.S[key] = mult
            jk = self._step_onkey(key)
            if jk is not None:
                self.step_index.setdefault(jk, set()).add(key)
        for key, (mult, raw) in base.rows.items():
            self.base_mult[key] = mult
            self.base_keys.add(key)
            if key not in self.R:
                self._add_to_R(key, raw, out)
                queue.append(key)
        self._drain(queue, out)
        return out


# --------------------------------------------------------------------------
# Engine
# --------------------------------------------------------------------------

class IVMEngine:
    def __init__(self):
        self._tables = {}
        self._views = {}
        self._topo = []
        self._version = 0
        self._subs = {}
        self._next_sub = 1

    # ------------------------------------------------------------------ tables
    def create_table(self, name, columns, primary_key):
        if not isinstance(name, str) or not name:
            raise SchemaError("table name must be a non-empty string")
        if name in self._tables or name in self._views:
            raise SchemaError(f"table or view {name!r} already exists")
        if not isinstance(columns, (list, tuple)) or not columns:
            raise SchemaError("columns must be a non-empty list")
        for c in columns:
            if not isinstance(c, str) or not c:
                raise SchemaError(f"invalid column name: {c!r}")
        if len(set(columns)) != len(columns):
            raise SchemaError("duplicate column names")
        if primary_key not in columns:
            raise SchemaError("primary_key must be one of columns")
        self._tables[name] = _Table(name, columns, primary_key)

    def table_columns(self, name):
        t = self._tables.get(name)
        if t is None:
            raise SchemaError(f"unknown table {name!r}")
        return list(t.columns)

    def view_columns(self, name):
        v = self._views.get(name)
        if v is None:
            raise SchemaError(f"unknown view {name!r}")
        return list(v.columns)

    # ------------------------------------------------------------------- views
    def create_view(self, name, spec):
        if not isinstance(name, str) or not name:
            raise SchemaError("view name must be a non-empty string")
        if name in self._tables or name in self._views:
            raise SchemaError(f"table or view {name!r} already exists")
        if not isinstance(spec, dict) or "op" not in spec:
            raise SchemaError("view spec must be a dict with 'op'")
        node = self._build_view(name, spec)
        # wire DAG
        for i, un in enumerate(node.upstream_names):
            up = node._up_nodes[i]
            node.upstream.append(up)
            if node not in up.downstream:
                up.downstream.append(node)
        out = node.full_recompute()
        self._views[name] = node
        # topological position: after every upstream view
        pos = len(self._topo)
        for un in node.upstream_names:
            if un in self._views and un != name:
                pos = max(pos, self._topo.index(un) + 1)
        self._topo.insert(pos, name)
        return None

    def _build_view(self, name, spec):
        op = spec["op"]
        if not isinstance(op, str):
            raise SchemaError("invalid view op")
        if op == "filter":
            src = self._get_source(name, "filter", spec.get("source"))
            where = spec.get("where")
            if not isinstance(where, (list, tuple)):
                raise SchemaError(f"filter {name}: where must be a list")
            preds = []
            for item in where:
                if not isinstance(item, (list, tuple)) or len(item) not in (2, 3):
                    raise SchemaError(f"filter {name}: invalid predicate {item!r}")
                col, pred_op = item[0], item[1]
                val = item[2] if len(item) == 3 else None
                if col not in src.col_idx:
                    raise SchemaError(f"filter {name}: unknown column {col!r}")
                op_n = _normalize_pred_op(pred_op)
                if op_n == "IN":
                    if isinstance(val, (str, bytes)) or not hasattr(val, "__iter__"):
                        raise SchemaError(f"filter {name}: IN needs an iterable val")
                    val = tuple(canon(v) for v in val)
                elif op_n in ("IS NULL", "IS NOT NULL"):
                    val = None
                else:
                    val = canon(val)
                preds.append((src.col_idx[col], op_n, val))
            v = _FilterView(name, src, preds)
            v.upstream_names = [src.name]
            v._up_nodes = [src]
            return v
        if op == "project":
            src = self._get_source(name, "project", spec.get("source"))
            columns = spec.get("columns")
            if not isinstance(columns, dict) or not columns:
                raise SchemaError(f"project {name}: columns must be a non-empty dict")
            compiled = [compile_expr(e, set(src.columns), f"project {name}")
                        for e in columns.values()]
            v = _ProjectView(name, src, list(columns.keys()), compiled)
            v.upstream_names = [src.name]
            v._up_nodes = [src]
            return v
        if op == "distinct":
            src = self._get_source(name, "distinct", spec.get("source"))
            v = _DistinctView(name, src)
            v.upstream_names = [src.name]
            v._up_nodes = [src]
            return v
        if op == "join":
            left_name = spec.get("left")
            right_name = spec.get("right")
            ln = self._tables.get(left_name) or self._views.get(left_name)
            rn = self._tables.get(right_name) or self._views.get(right_name)
            if ln is None:
                raise SchemaError(f"join {name}: unknown left source {left_name!r}")
            if rn is None:
                raise SchemaError(f"join {name}: unknown right source {right_name!r}")
            on = spec.get("on")
            if not isinstance(on, (list, tuple)) or not on:
                raise SchemaError(f"join {name}: on must be a non-empty list")
            on_pairs = []
            for item in on:
                if not isinstance(item, (list, tuple)) or len(item) != 2:
                    raise SchemaError(f"join {name}: invalid on pair {item!r}")
                lc, rc = item
                if lc not in ln.col_idx:
                    raise SchemaError(f"join {name}: unknown left column {lc!r}")
                if rc not in rn.col_idx:
                    raise SchemaError(f"join {name}: unknown right column {rc!r}")
                on_pairs.append((lc, rc))
            how = spec.get("how", "inner")
            if not isinstance(how, str) or how.lower() not in ("inner", "left", "semi", "anti"):
                raise SchemaError(f"join {name}: invalid how {how!r}")
            lp = spec.get("left_prefix", "")
            rp = spec.get("right_prefix", "")
            if not isinstance(lp, str) or not isinstance(rp, str):
                raise SchemaError(f"join {name}: prefixes must be strings")
            v = _JoinView(name, ln, rn, on_pairs, how.lower(), lp, rp)
            v.upstream_names = [left_name, right_name]
            v._up_nodes = [ln, rn]
            return v
        if op == "aggregate":
            src = self._get_source(name, "aggregate", spec.get("source"))
            group_by = spec.get("group_by", [])
            if not isinstance(group_by, (list, tuple)):
                raise SchemaError(f"aggregate {name}: group_by must be a list")
            for c in group_by:
                if c not in src.col_idx:
                    raise SchemaError(f"aggregate {name}: unknown column {c!r}")
            aggs = spec.get("aggs")
            having = spec.get("having")
            v = _AggregateView(name, src, list(group_by), aggs, having)
            v.upstream_names = [src.name]
            v._up_nodes = [src]
            return v
        if op == "union_all":
            sources = spec.get("sources")
            if not isinstance(sources, (list, tuple)) or len(sources) < 2:
                raise SchemaError(f"union_all {name}: need >= 2 sources")
            nodes = []
            ref_cols = None
            for s in sources:
                nd = self._tables.get(s) or self._views.get(s)
                if nd is None:
                    raise SchemaError(f"union_all {name}: unknown source {s!r}")
                if ref_cols is None:
                    ref_cols = nd.columns
                elif list(nd.columns) != list(ref_cols):
                    raise SchemaError(
                        f"union_all {name}: sources have differing columns")
                nodes.append(nd)
            v = _UnionView(name, nodes)
            v.upstream_names = list(sources)
            v._up_nodes = nodes
            return v
        if op == "recursive_union":
            base_name = spec.get("base")
            step_name = spec.get("step_right")
            bn = self._tables.get(base_name) or self._views.get(base_name)
            sn = self._tables.get(step_name) or self._views.get(step_name)
            if bn is None:
                raise SchemaError(f"recursive_union {name}: unknown base {base_name!r}")
            if sn is None:
                raise SchemaError(f"recursive_union {name}: unknown step_right {step_name!r}")
            v = _RecursiveView(name, bn, sn, spec.get("on"), spec.get("project"),
                               spec.get("rec_prefix", "rec_"),
                               spec.get("step_prefix", "step_"),
                               spec.get("max_iterations", 1000))
            v.upstream_names = [base_name, step_name]
            v._up_nodes = [bn, sn]
            return v
        if op == "window":
            src = self._get_source(name, "window", spec.get("source"))
            partition_by = spec.get("partition_by", [])
            if not isinstance(partition_by, (list, tuple)):
                raise SchemaError(f"window {name}: partition_by must be a list")
            for c in partition_by:
                if c not in src.col_idx:
                    raise SchemaError(f"window {name}: unknown column {c!r}")
            v = _WindowView(name, src, list(partition_by), spec.get("order_by"),
                            spec.get("windows"))
            v.upstream_names = [src.name]
            v._up_nodes = [src]
            return v
        if op == "top_k":
            src = self._get_source(name, "top_k", spec.get("source"))
            partition_by = spec.get("partition_by", [])
            if not isinstance(partition_by, (list, tuple)):
                raise SchemaError(f"top_k {name}: partition_by must be a list")
            for c in partition_by:
                if c not in src.col_idx:
                    raise SchemaError(f"top_k {name}: unknown column {c!r}")
            v = _TopKView(name, src, list(partition_by), spec.get("order_by"),
                          spec.get("k"))
            v.upstream_names = [src.name]
            v._up_nodes = [src]
            return v
        raise SchemaError(f"unknown view op {op!r}")

    def _get_source(self, name, op, source_name):
        nd = self._tables.get(source_name) or self._views.get(source_name)
        if nd is None:
            raise SchemaError(f"{op} {name}: unknown source {source_name!r}")
        return nd

    def drop_view(self, name):
        v = self._views.get(name)
        if v is None:
            raise SchemaError(f"unknown view {name!r}")
        if v.downstream:
            raise DependencyError(
                f"cannot drop view {name!r}: view {v.downstream[0].name!r} "
                f"depends on it")
        for up in v.upstream:
            try:
                up.downstream.remove(v)
            except ValueError:
                pass
        for sid in [s for s, (vn, _cb) in self._subs.items() if vn == name]:
            del self._subs[sid]
        self._topo.remove(name)
        del self._views[name]

    # ------------------------------------------------------------------ batches
    def apply_batch(self, ops):
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("ops must be a list")
        ops = list(ops)
        # ---- phase 1: validate all ops against an intra-batch overlay ------
        overlay = {}  # table name -> {canon pk -> bool exists}
        for op in ops:
            self._validate_op(op, overlay)
        # ---- phase 2: apply to base tables, collecting net deltas ----------
        base_deltas = {}  # table name -> {key: [w, raw]}
        for op in ops:
            tag = op[0]
            t = self._tables[op[1]]
            if tag == "insert":
                key, raw = t.insert(dict(op[2]))
                d = base_deltas.setdefault(t.name, {})
                e = d.get(key)
                if e is None:
                    d[key] = [1, raw]
                else:
                    e[0] += 1
            elif tag == "update":
                res = t.update(op[2], op[3])
                if res is None:
                    continue
                old_key, old_raw, new_key, new_raw = res
                d = base_deltas.setdefault(t.name, {})
                e = d.get(old_key)
                if e is None:
                    d[old_key] = [-1, old_raw]
                else:
                    e[0] -= 1
                e = d.get(new_key)
                if e is None:
                    d[new_key] = [1, new_raw]
                else:
                    e[0] += 1
            else:  # delete
                key, raw = t.delete(op[2])
                d = base_deltas.setdefault(t.name, {})
                e = d.get(key)
                if e is None:
                    d[key] = [-1, raw]
                else:
                    e[0] -= 1
        # ---- phase 3: cascade views in topological order -------------------
        view_deltas = {}
        for vname in self._topo:
            node = self._views[vname]
            inputs = []
            has_any = False
            for up in node.upstream:
                if isinstance(up, _Table):
                    dmap = base_deltas.get(up.name)
                    if dmap:
                        d = [(w, key, raw) for key, (w, raw) in dmap.items()
                             if w != 0]
                    else:
                        d = []
                else:
                    d = view_deltas.get(up.name) or []
                if d:
                    has_any = True
                inputs.append((up, d))
            if not has_any:
                continue
            view_deltas[vname] = node.on_delta(inputs)
        # ---- phase 4: commit version, notify subscribers -------------------
        self._version += 1
        for vname in self._topo:
            delta = view_deltas.get(vname)
            if not delta:
                continue
            node = self._views[vname]
            coalesced = {}
            order = []
            for w, key, raw in delta:
                if key in coalesced:
                    coalesced[key][0] += w
                else:
                    coalesced[key] = [w, raw]
                    order.append(key)
            final = [(w, key, raw) for key in order
                     for w, raw in [coalesced[key]] if w != 0]
            if not final:
                continue
            for svn, cb in [self._subs[s] for s in self._subs
                            if self._subs[s][0] == vname]:
                rows = [(w, {c: dec(v) for c, v in zip(node.columns, raw)})
                        for w, key, raw in final]
                cb(vname, rows)
        return self._version

    def _validate_op(self, op, overlay):
        if not isinstance(op, (list, tuple)) or not op:
            raise SchemaError(f"invalid operation: {op!r}")
        tag = op[0]
        if tag == "insert":
            if len(op) != 3:
                raise SchemaError(f"invalid insert op: {op!r}")
            _, tname, row = op
            t = self._tables.get(tname)
            if t is None:
                raise SchemaError(f"unknown table {tname!r}")
            if not isinstance(row, dict):
                raise SchemaError("insert row must be a dict")
            for c in row:
                if c not in t.col_idx:
                    raise SchemaError(f"unknown column {c!r} in table {tname}")
            pk_val = row.get(t.primary_key, _MISSING)
            if pk_val is _MISSING or pk_val is None:
                raise ConstraintError(
                    f"insert into {tname}: missing or None primary key")
            _hashable_check(pk_val, f"insert into {tname}")
            for v in row.values():
                _hashable_check(v, f"insert into {tname}")
            cpk = canon(pk_val)
            ov = overlay.get(tname)
            exists = ov[cpk] if (ov is not None and cpk in ov) else (cpk in t.pk_index)
            if exists:
                raise ConstraintError(
                    f"duplicate primary key {pk_val!r} in table {tname}")
            overlay.setdefault(tname, {})[cpk] = True
            return
        if tag == "update":
            if len(op) != 4:
                raise SchemaError(f"invalid update op: {op!r}")
            _, tname, pk, updates = op
            t = self._tables.get(tname)
            if t is None:
                raise SchemaError(f"unknown table {tname!r}")
            if not isinstance(updates, dict):
                raise SchemaError("update updates must be a dict")
            for c in updates:
                if c not in t.col_idx:
                    raise SchemaError(f"unknown column {c!r} in table {tname}")
            if t.primary_key in updates:
                if not ceq(canon(updates[t.primary_key]), canon(pk)):
                    raise ConstraintError(
                        f"cannot modify primary key of table {tname}")
            _hashable_check(pk, f"update on {tname}")
            for v in updates.values():
                _hashable_check(v, f"update on {tname}")
            cpk = canon(pk) if pk is not None else None
            ov = overlay.get(tname)
            exists = ov[cpk] if (ov is not None and cpk in ov) else (
                cpk is not None and cpk in t.pk_index)
            if not exists:
                raise ConstraintError(
                    f"update on {tname}: unknown primary key {pk!r}")
            return
        if tag == "delete":
            if len(op) != 3:
                raise SchemaError(f"invalid delete op: {op!r}")
            _, tname, pk = op
            t = self._tables.get(tname)
            if t is None:
                raise SchemaError(f"unknown table {tname!r}")
            _hashable_check(pk, f"delete on {tname}")
            cpk = canon(pk) if pk is not None else None
            ov = overlay.get(tname)
            exists = ov[cpk] if (ov is not None and cpk in ov) else (
                cpk is not None and cpk in t.pk_index)
            if not exists:
                raise ConstraintError(
                    f"delete on {tname}: unknown primary key {pk!r}")
            overlay.setdefault(tname, {})[cpk] = False
            return
        raise SchemaError(f"unknown operation tag {tag!r}")

    # ------------------------------------------------------- query & subscribe
    def query_view(self, name, order_by=None, limit=None):
        v = self._views.get(name)
        if v is None:
            raise SchemaError(f"unknown view {name!r}")
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int):
                raise SchemaError("limit must be an int or None")
            if limit < 0:
                raise SchemaError("limit must be >= 0")
        if order_by is not None and len(order_by) == 0:
            order_by = None
        if order_by is not None:
            order_by = _validate_order_by(order_by, v.columns,
                                          f"query_view {name}")
            keyed = []
            for key, (mult, raw) in v.rows.items():
                sk = make_sort_key(raw, order_by, v.columns, v.col_idx)
                keyed.append((sk, mult, raw))
            keyed.sort(key=lambda x: x[0])
            result = []
            for _sk, mult, raw in keyed:
                for _ in range(mult):
                    if limit is not None and len(result) >= limit:
                        return result
                    result.append({c: dec(val) for c, val in zip(v.columns, raw)})
            return result
        result = []
        for key, (mult, raw) in v.rows.items():
            for _ in range(mult):
                if limit is not None and len(result) >= limit:
                    return result
                result.append({c: dec(val) for c, val in zip(v.columns, raw)})
        return result

    def subscribe(self, view_name, callback):
        if view_name not in self._views:
            raise SchemaError(f"unknown view {view_name!r}")
        if not callable(callback):
            raise SchemaError("callback must be callable")
        sid = self._next_sub
        self._next_sub += 1
        self._subs[sid] = (view_name, callback)
        return sid

    def unsubscribe(self, sub_id):
        if sub_id not in self._subs:
            raise KeyError(sub_id)
        del self._subs[sub_id]

    def batch_version(self):
        return self._version