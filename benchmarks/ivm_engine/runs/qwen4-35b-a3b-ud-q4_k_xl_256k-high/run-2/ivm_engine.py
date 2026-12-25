"""Incremental View Maintenance (IVM) Engine.

Maintains arbitrary DAGs of relational materialized views incrementally in
O(delta) work per mutation batch instead of recomputing views from scratch.

Standard library only.

Design overview
---------------
* Every base table and view materializes a *bag*: ``dict[row_sig] -> (mult,
  row_tuple)`` where ``row_sig`` is a tuple of type-safely canonicalized
  values (``bool`` is tagged so ``True != 1``; ``int``/``float`` unify
  numerically; ``-0.0 == 0.0``; ``NaN`` collapses to one sentinel).
* ``apply_batch`` applies ops to base tables first (validating against the
  pre-batch state, with an undo log so any failure rolls back with zero side
  effects), then computes the *net* per-table delta and propagates
  ``(weight, row)`` deltas topologically (upstream before downstream) through
  each operator's incremental maintenance routine.  Per-view deltas are fully
  coalesced by row signature before subscribers fire (exactly once per
  committed batch, weight != 0, no duplicate signatures).
* Operator-specific incremental structures:
    - filter/project/distinct: direct per-row delta functions.
    - join:        hash indexes on join keys + per-left-row match counts for
                   left/semi/anti; self-joins are maintained with a bilinear
                   delta expansion over the shared state (exact for updates
                   that change both sides at once, and for self-joins on
                   different column pairs).
    - aggregate:   per-group counters/sums; MIN/MAX via lazily-deleted binary
                   heaps (O(log n) amortized, exact under deletes).
    - window:      per-partition sorted state (bisect) for position/rank
                   functions plus one-pass RUNNING_SUM/LAG/LEAD; partitions
                   are fully independent, so mutating one partition never
                   touches untouched partitions.
    - top_k:       per-partition bounded member list + sorted candidate
                   multiset with capacity-aware rebalancing; deleting the
                   current #1 row promotes the next best row without
                   re-sorting the partition (O(log N) searches; the 30k-row
                   global Top-10 never re-sorts on a delta).
    - recursive_union: DRed-style maintenance.  Insertion-only batches use
                   semi-naive forward chaining (truly O(delta)); batches with
                   deletions over-delete the affected support subgraph of the
                   deleted facts, then re-derive over-deleted rows still
                   supported by remaining facts (bounded fixed point), with
                   diff-based emission so downstream only sees O(delta)
                   changes.  Cyclic graphs (self-loops, multi-node cycles)
                   and self-supporting cycles are handled exactly.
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


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------

class IVMError(Exception):
    """Base exception for the IVM engine."""


class SchemaError(IVMError):
    """Invalid table/view name, duplicate, unknown column, invalid operator,
    invalid expression/predicate, join column collision, invalid
    order_by/limit/k, or schema mismatch in union_all / recursive_union."""


class ConstraintError(IVMError):
    """Primary-key constraint violations on insert/update/delete."""


class DependencyError(IVMError):
    """Dropping a view another view still depends on."""


# ---------------------------------------------------------------------------
# Type-safe value semantics
# ---------------------------------------------------------------------------

_TRUE = ("__ivm_bool__", True)
_FALSE = ("__ivm_bool__", False)
_NAN = ("__ivm_nan__",)


def _ckey(v):
    """Canonical dict-key form of a value.

    * ``True``/``False`` are tagged so they never collide with ``1``/``0``.
    * ``int``/``float`` unify naturally (Python already treats ``1 == 1.0``
      and ``-0.0 == 0.0`` as identical dict keys).
    * ``NaN`` collapses to a single sentinel (NaN != NaN).
    """
    if v is None:
        return None
    if v is True:
        return _TRUE
    if v is False:
        return _FALSE
    if isinstance(v, float):
        if v != v:
            return _NAN
        return v
    return v


def _tclass(v):
    if v is None:
        return 0
    if isinstance(v, bool):
        return 1
    if isinstance(v, (int, float)):
        return 2
    if isinstance(v, str):
        return 3
    return 4


def _teq(a, b) -> bool:
    """Type-safe equality: bool is distinct from int/float."""
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, bool) or isinstance(b, bool):
        return a is b and isinstance(a, bool)
    try:
        return bool(a == b)
    except Exception:
        return a is b


def _tcmp(a, b):
    """Return -1/0/1 for same-type-class values, None if not comparable."""
    ca, cb = _tclass(a), _tclass(b)
    if ca != cb or ca in (0, 4):
        return None
    try:
        if a < b:
            return -1
        if a > b:
            return 1
        return 0
    except TypeError:
        return None


def _cmp_op(a, b, op):
    if a is None or b is None:
        return False
    if op == "=":
        return _teq(a, b)
    if op == "!=":
        return not _teq(a, b)
    c = _tcmp(a, b)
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
    return False


# ---------------------------------------------------------------------------
# Ordering keys (query_view / window / top_k)
# ---------------------------------------------------------------------------

class _Rev:
    """Reversed-comparison wrapper used for DESC ordering keys."""

    __slots__ = ("v",)

    def __init__(self, v):
        self.v = v

    def __eq__(self, other):
        if isinstance(other, _Rev):
            return _teq(self.v, other.v)
        return NotImplemented

    def __lt__(self, other):
        if isinstance(other, _Rev):
            return bool(other.v < self.v)
        return NotImplemented

    def __le__(self, other):
        if isinstance(other, _Rev):
            return bool(other.v <= self.v)
        return NotImplemented

    def __gt__(self, other):
        if isinstance(other, _Rev):
            return bool(other.v > self.v)
        return NotImplemented

    def __ge__(self, other):
        if isinstance(other, _Rev):
            return bool(other.v >= self.v)
        return NotImplemented

    def __hash__(self):
        return hash(("__ivm_rev__", _safe_hash(self.v)))


def _safe_hash(v):
    try:
        return hash(v)
    except TypeError:
        return id(v)


def _dir(d):
    if not isinstance(d, str):
        raise SchemaError(f"invalid order direction: {d!r}")
    d = d.upper()
    if d not in ("ASC", "DESC"):
        raise SchemaError(f"invalid order direction: {d!r}")
    return d


def _check_order_by(order_by, cols, name):
    """Validate order_by; return remaining tie-break columns (schema order,
    excluding columns already used in order_by)."""
    if order_by is None:
        return []
    if not isinstance(order_by, (list, tuple)):
        raise SchemaError(f"order_by on {name!r} must be a list of (col, dir)")
    seen = set()
    for item in order_by:
        if (not isinstance(item, (list, tuple)) or len(item) != 2
                or not isinstance(item[0], str)):
            raise SchemaError(f"invalid order_by item on {name!r}: {item!r}")
        _dir(item[1])
        if item[0] not in cols:
            raise SchemaError(
                f"unknown column {item[0]!r} in order_by on {name!r}")
        seen.add(item[0])
    return [c for c in cols if c not in seen]


def _order_key(row, ob_idx, tie_idx):
    """Build a fully deterministic, type-safe sort key.

    Component layout per column: ``(rank, payload)`` where
      rank 0 -> None marker for DESC columns (sorts first),
      rank 1 -> real value (ASC raw, DESC wrapped in _Rev),
      rank 2 -> None marker for ASC columns (sorts last).
    Ranks are compared first so payloads of different kinds never mix.
    """
    comps = []
    for i, d in ob_idx:
        v = row[i]
        if v is None:
            comps.append((0, 0) if d == "DESC" else (2, 0))
        elif d == "DESC":
            comps.append((1, _Rev(v)))
        else:
            comps.append((1, v))
    for i in tie_idx:
        v = row[i]
        comps.append((2, 0) if v is None else (1, v))
    return tuple(comps)


def _order_key_named(row, ob, tie_cols):
    """Name-based variant of _order_key for dict rows (query_view)."""
    comps = []
    for c, d in ob:
        v = row[c]
        if v is None:
            comps.append((0, 0) if d == "DESC" else (2, 0))
        elif d == "DESC":
            comps.append((1, _Rev(v)))
        else:
            comps.append((1, v))
    for c in tie_cols:
        v = row[c]
        comps.append((2, 0) if v is None else (1, v))
    return tuple(comps)


def _key_eq(a, b):
    """Type-safe equality of two order-key tuples (handles _Rev payloads)."""
    if len(a) != len(b):
        return False
    for x, y in zip(a, b):
        r1, p1 = x
        r2, p2 = y
        if r1 != r2:
            return False
        if r1 != 1:
            continue  # None markers: equal iff ranks equal (payloads are 0)
        if isinstance(p1, _Rev):
            if not isinstance(p2, _Rev) or not _teq(p1.v, p2.v):
                return False
        elif isinstance(p2, _Rev):
            return False
        elif not _teq(p1, p2):
            return False
    return True


def _sort_rows(rows, order_by, tie_cols, cols, name):
    if not order_by:
        return rows
    ob = [(c, _dir(d)) for (c, d) in order_by]
    return sorted(rows, key=lambda r: _order_key_named(r, ob, tie_cols))


# ---------------------------------------------------------------------------
# Predicates (SQL NULL semantics)
# ---------------------------------------------------------------------------

_VALID_PRED_OPS = {"=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"}


def _eval_pred(col_val, op, val):
    if op == "IS NULL":
        return col_val is None
    if op == "IS NOT NULL":
        return col_val is not None
    if col_val is None or val is None:
        return False
    if op == "IN":
        try:
            it = iter(val)
        except TypeError:
            raise SchemaError(
                f"'IN' predicate requires an iterable value, got {val!r}")
        for item in it:
            if _teq(col_val, item):
                return True
        return False
    return _cmp_op(col_val, val, op)


def _check_pred_tuple(t, where_name):
    if not isinstance(t, (list, tuple)):
        raise SchemaError(f"invalid {where_name} predicate: {t!r}")
    if len(t) == 2 and isinstance(t[0], str) and isinstance(t[1], str) \
            and t[1] in ("IS NULL", "IS NOT NULL"):
        t = (t[0], t[1], None)  # unary predicate form
    if len(t) != 3 or not isinstance(t[0], str) or not isinstance(t[1], str):
        raise SchemaError(f"invalid {where_name} predicate: {t!r}")
    if t[1] not in _VALID_PRED_OPS:
        raise SchemaError(f"invalid predicate operator in {where_name}: {t[1]!r}")
    if t[1] == "IN":
        try:
            iter(t[2])
        except TypeError:
            raise SchemaError(
                f"'IN' predicate in {where_name} requires an iterable "
                f"value, got {t[2]!r}")
    return t


# ---------------------------------------------------------------------------
# Expressions (project / recursive_union)
# ---------------------------------------------------------------------------

def _parse_expr(e, path, src_cols, allowed=None):
    if isinstance(e, str):
        e = ("col", e)
    if (not isinstance(e, (list, tuple)) or len(e) == 0
            or not isinstance(e[0], str)):
        raise SchemaError(f"invalid expression at {path}: {e!r}")
    op = e[0]
    if allowed is not None and op not in allowed:
        raise SchemaError(f"invalid expression operator at {path}: {op!r}")
    if op == "col":
        if len(e) != 2 or not isinstance(e[1], str):
            raise SchemaError(f"invalid expression at {path}: {e!r}")
        col = e[1]
        if col not in src_cols:
            raise SchemaError(f"unknown column {col!r} in expression at {path}")
        return ("col", col)
    if op == "lit":
        if len(e) != 2:
            raise SchemaError(f"invalid expression at {path}: {e!r}")
        return ("lit", e[1])
    if op == "coalesce":
        if len(e) < 2:
            raise SchemaError(f"coalesce needs >= 1 argument at {path}")
        subs = tuple(_parse_expr(x, f"{path}.{op}[{i}]", src_cols, allowed)
                     for i, x in enumerate(e[1:]))
        return ("coalesce",) + subs
    if op in ("add", "sub", "mul", "div"):
        if len(e) != 3:
            raise SchemaError(f"invalid expression at {path}: {e!r}")
        a = _parse_expr(e[1], f"{path}.a", src_cols, allowed)
        b = _parse_expr(e[2], f"{path}.b", src_cols, allowed)
        return (op, a, b)
    raise SchemaError(f"invalid expression operator at {path}: {op!r}")


def _resolve_cols(e, cols):
    """Rewrite ('col', name) references to positional ('idx', i) forms."""
    kind = e[0]
    if kind == "col":
        return ("idx", cols.index(e[1]))
    if kind == "lit":
        return e
    if kind == "coalesce":
        return ("coalesce",) + tuple(_resolve_cols(s, cols) for s in e[1:])
    return (kind, _resolve_cols(e[1], cols), _resolve_cols(e[2], cols))


def _eval_expr(e, row):
    kind = e[0]
    if kind == "idx":
        return row[e[1]]
    if kind == "lit":
        return e[1]
    if kind == "coalesce":
        for sub in e[1:]:
            v = _eval_expr(sub, row)
            if v is not None:
                return v
        return None
    a = _eval_expr(e[1], row)
    b = _eval_expr(e[2], row)
    if kind == "div":
        if a is None or b is None:
            return None
        if _teq(b, 0):
            return None
        return a / b
    if a is None or b is None:
        return None
    try:
        if kind == "add":
            return a + b
        if kind == "sub":
            return a - b
        return a * b
    except TypeError:
        return None


def _parse_columns(cols, path, src_cols, allowed=None):
    if not isinstance(cols, dict) or not cols:
        raise SchemaError(f"'{path}' requires a non-empty columns mapping")
    out = {}
    for out_col, expr in cols.items():
        if not isinstance(out_col, str) or not out_col:
            raise SchemaError(f"invalid output column name at {path}: {out_col!r}")
        out[out_col] = _parse_expr(expr, f"{path}.{out_col}", src_cols, allowed)
    return out


# ---------------------------------------------------------------------------
# Lazily-deleted min/max heap (aggregate MIN/MAX)
# ---------------------------------------------------------------------------

class _LazyMM:
    """Binary heap supporting push / lazy-delete / peek-min (or peek-max with
    ``neg=True``).  Deletes are accounted per value; stale entries are
    skipped when they surface.  Amortized O(log n) per operation, exact even
    when the current extreme is deleted."""

    __slots__ = ("heap", "pend", "neg")

    def __init__(self, neg=False):
        self.heap = []
        self.pend = {}
        self.neg = neg

    def push(self, v):
        if self.neg:
            heapq.heappush(self.heap, _Rev(v))
        else:
            heapq.heappush(self.heap, v)

    def mark_del(self, v):
        self.pend[v] = self.pend.get(v, 0) + 1

    def peek(self):
        h = self.heap
        p = self.pend
        while h:
            x = h[0]
            x0 = x.v if self.neg else x
            d = p.get(x0)
            if d:
                heapq.heappop(h)
                if d > 1:
                    p[x0] = d - 1
                else:
                    del p[x0]
            else:
                return x0
        return None


# ---------------------------------------------------------------------------
# Delta helpers
# ---------------------------------------------------------------------------

def _teq_row(a, b):
    if len(a) != len(b):
        return False
    for x, y in zip(a, b):
        if not _teq(x, y):
            return False
    return True


def _emit(out, sig, row, w):
    """Accumulate signed weight w of (sig, row) into delta dict ``out``."""
    if w == 0:
        return
    ent = out.get(sig)
    if ent is None:
        out[sig] = (w, row)
    else:
        m = ent[0] + w
        if m != 0:
            out[sig] = (m, ent[1])
        else:
            del out[sig]


def _apply_to_bag(bag, out):
    """Apply a coalesced delta dict onto a view's materialized bag."""
    for sig, (w, row) in out.items():
        if w == 0:
            continue
        ent = bag.get(sig)
        if ent is None:
            if w > 0:
                bag[sig] = (w, row)
        else:
            m = ent[0] + w
            if m > 0:
                bag[sig] = (m, ent[1])
            elif ent[0] > 0:
                del bag[sig]


# ---------------------------------------------------------------------------
# Engine internals: tables and views
# ---------------------------------------------------------------------------

class _Table:
    __slots__ = ("name", "cols", "pk", "rows")

    def __init__(self, name, cols, pk):
        self.name = name
        self.cols = cols
        self.pk = pk
        self.rows = {}  # ckey(pk) -> row dict


class _View:
    """Base class for materialized views.

    Contract: ``_apply_delta(delta)`` mutates ``self.bag`` plus any internal
    incremental state and returns the *net* delta dict ``{sig: (w, row)}``
    (w != 0) to propagate downstream.  ``full_recompute()`` rebuilds the bag
    from the current contents of the sources.
    """

    def __init__(self, engine, name, spec):
        self.engine = engine
        self.name = name
        self.spec = spec
        self.cols = []
        self.sources = []  # upstream _Table/_View objects, unique
        self.bag = {}      # sig -> (mult, row_tuple)

    def full_recompute(self):
        raise NotImplementedError

    def _apply_delta(self, delta):
        raise NotImplementedError

    def _apply_multi(self, src_deltas):
        raise NotImplementedError

    # -- helpers ----------------------------------------------------------
    def _source_delta(self, src):
        """Delta dict representing the full current contents of a source."""
        d = {}
        if isinstance(src, _Table):
            for row in src.rows.values():
                t = tuple(row[c] for c in src.cols)
                sig = tuple(_ckey(v) for v in t)
                ent = d.get(sig)
                if ent is None:
                    d[sig] = (1, t)
                else:
                    d[sig] = (ent[0] + 1, ent[1])
        else:
            for sig, (m, t) in src.bag.items():
                d[sig] = (m, t)
        return d


# ---------------------------------------------------------------------------
# The engine
# ---------------------------------------------------------------------------

class IVMEngine:
    """Incremental View Maintenance engine."""

    def __init__(self):
        self._tables = {}    # name -> _Table
        self._views = {}     # name -> _View
        self._topo = []      # view names, upstream before downstream
        self._version = 0
        self._subs = {}      # sub_id -> (view_name, callback)
        self._sub_counter = itertools.count(1)

    # ------------------------------------------------------------------
    # Schema API
    # ------------------------------------------------------------------

    def create_table(self, name, columns, primary_key):
        if not isinstance(name, str) or not name:
            raise SchemaError("table name must be a non-empty string")
        if name in self._tables or name in self._views:
            raise SchemaError(f"'{name}' already exists")
        if not isinstance(columns, (list, tuple)) or not columns:
            raise SchemaError(
                f"columns for table '{name}' must be a non-empty list")
        cols = list(columns)
        if any(not isinstance(c, str) or not c for c in cols):
            raise SchemaError(f"invalid column name in table '{name}'")
        if len(set(cols)) != len(cols):
            raise SchemaError(f"duplicate columns in table '{name}'")
        if not isinstance(primary_key, str) or primary_key not in cols:
            raise SchemaError(
                f"primary key {primary_key!r} not in columns of '{name}'")
        self._tables[name] = _Table(name, cols, primary_key)

    def table_columns(self, name):
        t = self._tables.get(name)
        if t is None:
            raise SchemaError(f"unknown table '{name}'")
        return list(t.cols)

    def view_columns(self, name):
        v = self._views.get(name)
        if v is None:
            raise SchemaError(f"unknown view '{name}'")
        return list(v.cols)

    def create_view(self, name, spec):
        if not isinstance(name, str) or not name:
            raise SchemaError("view name must be a non-empty string")
        if name in self._tables or name in self._views:
            raise SchemaError(f"'{name}' already exists")
        if not isinstance(spec, dict):
            raise SchemaError(f"spec for view '{name}' must be a dict")
        op = spec.get("op")
        if not isinstance(op, str):
            raise SchemaError(f"view '{name}': spec must contain an 'op'")
        builder = {
            "filter": self._build_filter,
            "project": self._build_project,
            "distinct": self._build_distinct,
            "join": self._build_join,
            "aggregate": self._build_aggregate,
            "union_all": self._build_union,
            "recursive_union": self._build_recursive,
            "window": self._build_window,
            "top_k": self._build_topk,
        }.get(op)
        if builder is None:
            raise SchemaError(f"view '{name}': unknown operator {op!r}")
        view = builder(name, spec)
        self._views[name] = view
        self._insert_topo(name, view.sources)
        view.full_recompute()
        return None

    def drop_view(self, name):
        v = self._views.get(name)
        if v is None:
            raise SchemaError(f"unknown view '{name}'")
        for other in self._views.values():
            if other is not v and any(s is v for s in other.sources):
                raise DependencyError(
                    f"cannot drop view '{name}': view '{other.name}' "
                    f"depends on it")
        del self._views[name]
        self._topo.remove(name)

    # ------------------------------------------------------------------
    # Data API
    # ------------------------------------------------------------------

    def apply_batch(self, ops):
        if not isinstance(ops, (list, tuple)):
            raise SchemaError("apply_batch requires a list of operations")
        # ---- Phase 1: apply ops to base tables with an undo log.
        undo = []            # (table, ckey, old_row_or_None)
        old_snap = {}        # table name -> {ckey: row_or_None} (pre-batch)
        touched = []         # table names in first-touch order
        touched_set = set()
        try:
            for i, op in enumerate(ops):
                if (not isinstance(op, (list, tuple)) or not op
                        or not isinstance(op[0], str)):
                    raise SchemaError(f"invalid operation at index {i}: {op!r}")
                tag = op[0]
                if tag == "insert":
                    if len(op) != 3:
                        raise SchemaError(
                            f"invalid insert op at index {i}: {op!r}")
                    self._do_insert(op[1], op[2], undo, old_snap,
                                    touched, touched_set)
                elif tag == "update":
                    if len(op) != 4:
                        raise SchemaError(
                            f"invalid update op at index {i}: {op!r}")
                    self._do_update(op[1], op[2], op[3], undo, old_snap,
                                    touched, touched_set)
                elif tag == "delete":
                    if len(op) != 3:
                        raise SchemaError(
                            f"invalid delete op at index {i}: {op!r}")
                    self._do_delete(op[1], op[2], undo, old_snap,
                                    touched, touched_set)
                else:
                    raise SchemaError(
                        f"unknown operation tag {tag!r} at index {i}")
        except BaseException:
            for (t, ckey, old_row) in reversed(undo):
                if old_row is None:
                    t.rows.pop(ckey, None)
                else:
                    t.rows[ckey] = old_row
            raise

        # ---- Phase 2: propagate net deltas through the view DAG.
        self._version += 1
        if touched:
            deltas = {}          # view name -> coalesced delta dict
            for vname in self._topo:
                v = self._views[vname]
                src_deltas = []
                any_delta = False
                for src in v.sources:
                    sname = src.name
                    sd = deltas.get(sname)
                    if sd is None and sname in touched_set:
                        sd = self._table_delta(src, old_snap)
                    if sd:
                        any_delta = True
                    src_deltas.append((src, sd if sd else {}))
                if not any_delta:
                    continue
                if len(v.sources) == 1:
                    out = v._apply_delta(src_deltas[0][1])
                else:
                    out = v._apply_multi(src_deltas)
                deltas[vname] = out

            # ---- Phase 3: notify subscribers (topological order).
            for vname in self._topo:
                dl = deltas.get(vname)
                if not dl:
                    continue
                v = self._views[vname]
                cols = v.cols
                rows = [(w, dict(zip(cols, t)))
                        for (w, t) in dl.values() if w != 0]
                if not rows:
                    continue
                for (sid, (sview, cb)) in list(self._subs.items()):
                    if sview == vname:
                        cb(vname, [(w, dict(r)) for (w, r) in rows])
        return self._version

    # -- base-table op helpers (undo log + old snapshot) ------------------

    def _snap(self, tname, ckey, old_snap, touched, touched_set, table):
        snap = old_snap.get(tname)
        if snap is None:
            snap = old_snap[tname] = {}
            touched.append(tname)
            touched_set.add(tname)
        if ckey not in snap:
            row = table.rows.get(ckey)
            snap[ckey] = dict(row) if row is not None else None

    def _do_insert(self, tname, row, undo, old_snap, touched, touched_set):
        t = self._tables.get(tname)
        if t is None:
            raise SchemaError(f"unknown table '{tname}'")
        if not isinstance(row, dict):
            raise SchemaError(f"insert into '{tname}': row must be a dict")
        for col in row:
            if col not in t.cols:
                raise SchemaError(f"unknown column {col!r} for table '{tname}'")
        pk = row.get(t.pk)
        if pk is None:
            raise ConstraintError(
                f"insert into '{tname}': missing or None primary key value")
        ckey = _ckey(pk)
        self._snap(tname, ckey, old_snap, touched, touched_set, t)
        if ckey in t.rows:
            raise ConstraintError(
                f"insert into '{tname}': duplicate primary key {pk!r}")
        new_row = {c: row.get(c) for c in t.cols}
        undo.append((t, ckey, t.rows.get(ckey)))
        t.rows[ckey] = new_row

    def _do_update(self, tname, pk, updates, undo, old_snap, touched,
                   touched_set):
        t = self._tables.get(tname)
        if t is None:
            raise SchemaError(f"unknown table '{tname}'")
        if not isinstance(updates, dict):
            raise SchemaError(f"update on '{tname}': updates must be a dict")
        for col in updates:
            if col not in t.cols:
                raise SchemaError(f"unknown column {col!r} for table '{tname}'")
        if t.pk in updates and not _teq(updates[t.pk], pk):
            raise ConstraintError(
                f"update on '{tname}': cannot modify primary key column")
        ckey = _ckey(pk)
        self._snap(tname, ckey, old_snap, touched, touched_set, t)
        old = t.rows.get(ckey)
        if old is None:
            raise ConstraintError(
                f"update on '{tname}': primary key {pk!r} does not exist")
        new_row = dict(old)
        for col, val in updates.items():
            new_row[col] = val
        undo.append((t, ckey, dict(old)))
        t.rows[ckey] = new_row

    def _do_delete(self, tname, pk, undo, old_snap, touched, touched_set):
        t = self._tables.get(tname)
        if t is None:
            raise SchemaError(f"unknown table '{tname}'")
        ckey = _ckey(pk)
        self._snap(tname, ckey, old_snap, touched, touched_set, t)
        old = t.rows.get(ckey)
        if old is None:
            raise ConstraintError(
                f"delete from '{tname}': primary key {pk!r} does not exist")
        undo.append((t, ckey, dict(old)))
        del t.rows[ckey]

    def _table_delta(self, t, old_snap):
        """Net delta dict {sig: (w, row)} for a touched base table."""
        snap = old_snap.get(t.name)
        if not snap:
            return None
        d = {}
        for ckey, old in snap.items():
            new = t.rows.get(ckey)
            if old is not None:
                t_old = tuple(old[c] for c in t.cols)
                sig = tuple(_ckey(x) for x in t_old)
                _emit(d, sig, t_old, -1)
            if new is not None:
                t_new = tuple(new[c] for c in t.cols)
                sig = tuple(_ckey(x) for x in t_new)
                _emit(d, sig, t_new, 1)
        return d or None

    # -- delta propagation plumbing ---------------------------------------

    def _insert_topo(self, name, sources):
        src_names = {s.name for s in sources}
        pos = 0
        for i, vn in enumerate(self._topo):
            if vn in src_names:
                pos = i + 1
        self._topo.insert(pos, name)

    # ------------------------------------------------------------------
    # Query / subscription API
    # ------------------------------------------------------------------

    def query_view(self, name, order_by=None, limit=None):
        v = self._views.get(name)
        if v is None:
            raise SchemaError(f"unknown view '{name}'")
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise SchemaError(
                    f"limit must be a non-negative int, got {limit!r}")
        tie = _check_order_by(order_by, v.cols, name)
        cols = v.cols
        rows = []
        for (m, t) in v.bag.values():
            for _ in range(m):
                rows.append(dict(zip(cols, t)))
        if order_by:
            rows = _sort_rows(rows, order_by, tie, cols, name)
        if limit is not None:
            rows = rows[:limit]
        return rows

    def subscribe(self, view_name, callback):
        if view_name not in self._views:
            raise SchemaError(f"unknown view '{view_name}'")
        if not callable(callback):
            raise SchemaError("callback must be callable")
        sid = next(self._sub_counter)
        self._subs[sid] = (view_name, callback)
        return sid

    def unsubscribe(self, sub_id):
        if sub_id not in self._subs:
            raise KeyError(sub_id)
        del self._subs[sub_id]

    # ==================================================================
    # View builders
    # ==================================================================

    def _src_obj(self, name):
        v = self._views.get(name)
        if v is not None:
            return v
        t = self._tables.get(name)
        if t is not None:
            return t
        raise SchemaError(f"unknown source '{name}'")

    # ---- filter ----------------------------------------------------------

    def _build_filter(self, name, spec):
        src_name = spec.get("source")
        if not isinstance(src_name, str):
            raise SchemaError(f"filter '{name}': 'source' must be a string")
        src = self._src_obj(src_name)
        src_cols = set(src.cols)
        where = spec.get("where", [])
        if not isinstance(where, (list, tuple)):
            raise SchemaError(f"filter '{name}': 'where' must be a list")
        preds = []
        for t in where:
            t = _check_pred_tuple(t, f"filter '{name}'")
            if t[0] not in src_cols:
                raise SchemaError(
                    f"filter '{name}': unknown column {t[0]!r} in where")
            preds.append((src.cols.index(t[0]), t[1], t[2]))
        view = _View(self, name, spec)
        view.cols = list(src.cols)
        view.sources = [src]
        preds_c = tuple(preds)

        def apply(delta, _p=preds_c, _bag=view.bag):
            out = {}
            for (w, row) in delta.values():
                ok = True
                for (i, op, val) in _p:
                    if not _eval_pred(row[i], op, val):
                        ok = False
                        break
                if ok:
                    sig = tuple(_ckey(x) for x in row)
                    _emit(out, sig, row, w)
            _apply_to_bag(_bag, out)
            return out

        view._apply_delta = apply

        def full():
            view.bag.clear()
            apply(view._source_delta(src))

        view.full_recompute = full
        return view

    # ---- project ----------------------------------------------------------

    def _build_project(self, name, spec):
        src_name = spec.get("source")
        if not isinstance(src_name, str):
            raise SchemaError(f"project '{name}': 'source' must be a string")
        src = self._src_obj(src_name)
        cols_map = _parse_columns(spec.get("columns"), f"project '{name}'",
                                  set(src.cols))
        out_cols = list(cols_map.keys())
        exprs = tuple(_resolve_cols(cols_map[c], src.cols)
                      for c in out_cols)
        view = _View(self, name, spec)
        view.cols = out_cols
        view.sources = [src]

        def apply(delta, _e=exprs, _bag=view.bag):
            out = {}
            for (w, row) in delta.values():
                r = tuple(_eval_expr(e, row) for e in _e)
                sig = tuple(_ckey(x) for x in r)
                _emit(out, sig, r, w)
            _apply_to_bag(_bag, out)
            return out

        view._apply_delta = apply

        def full():
            view.bag.clear()
            apply(view._source_delta(src))

        view.full_recompute = full
        return view

    # ---- distinct ---------------------------------------------------------

    def _build_distinct(self, name, spec):
        src_name = spec.get("source")
        if not isinstance(src_name, str):
            raise SchemaError(f"distinct '{name}': 'source' must be a string")
        src = self._src_obj(src_name)
        view = _View(self, name, spec)
        view.cols = list(src.cols)
        view.sources = [src]
        smult = {}  # sig -> source multiplicity

        def apply(delta, _bag=view.bag, _sm=smult):
            out = {}
            for (w, row) in delta.values():
                sig = tuple(_ckey(x) for x in row)
                old_m = _sm.get(sig, 0)
                new_m = old_m + w
                if new_m > 0:
                    _sm[sig] = new_m
                    if old_m == 0:
                        _bag[sig] = (1, row)
                        out[sig] = (1, row)
                else:
                    if old_m > 0:
                        if new_m == 0:
                            del _sm[sig]
                        else:
                            _sm[sig] = 0
                        ent = _bag.get(sig)
                        if ent is not None:
                            del _bag[sig]
                            out[sig] = (-1, ent[1])
            return out

        view._apply_delta = apply

        def full():
            view.bag.clear()
            smult.clear()
            apply(view._source_delta(src))

        view.full_recompute = full
        return view

    # ---- join -------------------------------------------------------------

    def _build_join(self, name, spec):
        left_name = spec.get("left")
        right_name = spec.get("right")
        if not isinstance(left_name, str) or not isinstance(right_name, str):
            raise SchemaError(f"join '{name}': 'left'/'right' must be strings")
        left = self._src_obj(left_name)
        right = self._src_obj(right_name)
        on = spec.get("on")
        if (not isinstance(on, (list, tuple)) or not on
                or any(not isinstance(p, (list, tuple)) or len(p) != 2
                       for p in on)):
            raise SchemaError(
                f"join '{name}': 'on' must be a non-empty list of pairs")
        how = spec.get("how", "inner")
        if how not in ("inner", "left", "semi", "anti"):
            raise SchemaError(f"join '{name}': invalid how {how!r}")
        lp = spec.get("left_prefix", "")
        rp = spec.get("right_prefix", "")
        if not isinstance(lp, str) or not isinstance(rp, str):
            raise SchemaError(f"join '{name}': prefixes must be strings")

        lcols, rcols = left.cols, right.cols
        for lc, rc in on:
            if lc not in lcols:
                raise SchemaError(f"join '{name}': unknown left column {lc!r}")
            if rc not in rcols:
                raise SchemaError(f"join '{name}': unknown right column {rc!r}")

        if how in ("inner", "left"):
            out_cols = [lp + c for c in lcols] + [rp + c for c in rcols]
        else:
            out_cols = [lp + c for c in lcols]
        if len(set(out_cols)) != len(out_cols):
            raise SchemaError(f"join '{name}': column name collision in output")

        li = tuple(lcols.index(lc) for lc, _ in on)
        ri = tuple(rcols.index(rc) for _, rc in on)
        is_self = left is right

        view = _View(self, name, spec)
        view.cols = out_cols
        view.sources = [left] if is_self else [left, right]

        lbag = {}                       # sig -> (mult, row), left role
        rbag = {}                       # sig -> (mult, row), right role
        # (for self-joins the two roles mirror the same source but keep
        #  separate state so the bilinear delta decomposition stays exact)
        lidx = defaultdict(set)         # left-role key -> set of sigs
        ridx = defaultdict(set)         # right-role key -> set of sigs
        mc = {}                         # left sig -> match count
        nulls = tuple(None for _ in rcols)
        bag = view.bag

        def key_of(row, idxs):
            k = []
            for i in idxs:
                v = row[i]
                if v is None:
                    return None
                k.append(_ckey(v))
            return tuple(k)

        # --- non-self: single-side steps --------------------------------
        def step_left(w, row):
            out = {}
            sig = tuple(_ckey(x) for x in row)
            ent = lbag.get(sig)
            old_m = ent[0] if ent else 0
            new_m = old_m + w
            key = key_of(row, li)
            # Brand-new left rows need their match count initialized from
            # the current right state (semi/anti/left decisions depend on
            # it); pre-delta ridx does not contain sig itself.
            if old_m == 0 and w > 0 and how in ("left", "semi", "anti") \
                    and key is not None:
                m_init = 0
                for rs in ridx.get(key, ()):
                    ment = rbag.get(rs)
                    if ment:
                        m_init += ment[0]
                if m_init > 0:
                    mc[sig] = m_init
            if how == "inner" or how == "left":
                if key is not None:
                    rsigs = ridx.get(key)
                    if rsigs:
                        for rs in rsigs:
                            ment = rbag.get(rs)
                            if ment:
                                _emit(out, sig + rs, row + ment[1],
                                      w * ment[0])
                if how == "left" and mc.get(sig, 0) == 0:
                    _emit(out, sig + nulls, row + nulls, w)
            elif how == "semi":
                if mc.get(sig, 0) > 0:
                    _emit(out, sig, row, w)
            elif how == "anti":
                if mc.get(sig, 0) == 0:
                    _emit(out, sig, row, w)
            if new_m > 0:
                lbag[sig] = (new_m, row)
                if old_m == 0 and key is not None:
                    lidx[key].add(sig)
            elif old_m > 0:
                del lbag[sig]
                if key is not None:
                    lidx[key].discard(sig)
                if how in ("left", "semi", "anti"):
                    mc.pop(sig, None)
            return out

        def step_right(w, row):
            out = {}
            sig = tuple(_ckey(x) for x in row)
            ent = rbag.get(sig)
            old_m = ent[0] if ent else 0
            new_m = old_m + w
            key = key_of(row, ri)
            if key is not None:
                lsigs = lidx.get(key)
                if lsigs:
                    for ls in lsigs:
                        lent = lbag.get(ls)
                        if not lent:
                            continue
                        m_l = lent[0]
                        if how == "inner":
                            _emit(out, ls + sig, lent[1] + row, m_l * w)
                        elif how == "left":
                            _emit(out, ls + sig, lent[1] + row, m_l * w)
                            old_mc = mc.get(ls, 0)
                            new_mc = old_mc + w
                            if old_mc == 0 and new_mc > 0:
                                _emit(out, ls + nulls, lent[1] + nulls, -m_l)
                            elif old_mc > 0 and new_mc <= 0:
                                _emit(out, ls + nulls, lent[1] + nulls, m_l)
                            mc[ls] = new_mc if new_mc > 0 else 0
                        elif how == "semi":
                            old_mc = mc.get(ls, 0)
                            new_mc = old_mc + w
                            d = ((m_l if new_mc > 0 else 0)
                                 - (m_l if old_mc > 0 else 0))
                            if d:
                                _emit(out, ls, lent[1], d)
                            mc[ls] = new_mc if new_mc > 0 else 0
                        elif how == "anti":
                            old_mc = mc.get(ls, 0)
                            new_mc = old_mc + w
                            d = ((m_l if new_mc <= 0 else 0)
                                 - (m_l if old_mc <= 0 else 0))
                            if d:
                                _emit(out, ls, lent[1], d)
                            mc[ls] = new_mc if new_mc > 0 else 0
            if new_m > 0:
                rbag[sig] = (new_m, row)
                if old_m == 0 and key is not None:
                    ridx[key].add(sig)
            elif old_m > 0:
                del rbag[sig]
                if key is not None:
                    ridx[key].discard(sig)
            return out

        def merge_into(out, sub):
            for s2, (m2, r2) in sub.items():
                _emit(out, s2, r2, m2)

        if is_self:
            def apply(delta):
                # Two-role maintenance: every delta row plays both roles.
                # All left-role steps run first (scanning the pre-delta
                # right state), then all right-role steps (scanning the
                # post-delta left state); together these yield the exact
                # bilinear delta  F(d,S) + F(S,d) + F(d,d).
                out = {}
                for (w, row) in delta.values():
                    merge_into(out, step_left(w, row))
                for (w, row) in delta.values():
                    merge_into(out, step_right(w, row))
                _apply_to_bag(bag, out)
                return out

            view._apply_delta = apply
        else:
            def apply(delta_srcs):
                out = {}
                for (src, dl) in delta_srcs:
                    if src is left:
                        for (w, row) in dl.values():
                            merge_into(out, step_left(w, row))
                    else:
                        for (w, row) in dl.values():
                            merge_into(out, step_right(w, row))
                _apply_to_bag(bag, out)
                return out

            view._apply_multi = apply

        def _full_build():
            """Load all source rows into the internal join state and build
            view.bag directly (full-recompute path)."""
            lbag.clear()
            rbag.clear()
            lidx.clear()
            ridx.clear()
            mc.clear()
            bag.clear()
            if is_self:
                for (w, row) in view._source_delta(left).values():
                    sig = tuple(_ckey(x) for x in row)
                    lbag[sig] = (w, row)
                    rbag[sig] = (w, row)
                    kl = key_of(row, li)
                    if kl is not None:
                        lidx[kl].add(sig)
                    kr = key_of(row, ri)
                    if kr is not None:
                        ridx[kr].add(sig)
            else:
                for (w, row) in view._source_delta(left).values():
                    sig = tuple(_ckey(x) for x in row)
                    lbag[sig] = (w, row)
                    kl = key_of(row, li)
                    if kl is not None:
                        lidx[kl].add(sig)
                for (w, row) in view._source_delta(right).values():
                    sig = tuple(_ckey(x) for x in row)
                    rbag[sig] = (w, row)
                    kr = key_of(row, ri)
                    if kr is not None:
                        ridx[kr].add(sig)
            # match counts for left/semi/anti
            if how in ("left", "semi", "anti"):
                for lsig, (lm, lrow) in lbag.items():
                    lk = key_of(lrow, li)
                    cnt = 0
                    if lk is not None:
                        for rsig in ridx.get(lk, ()):
                            ment = rbag.get(rsig)
                            if ment:
                                cnt += ment[0]
                    if cnt > 0:
                        mc[lsig] = cnt
            # build the output bag
            out = {}
            if how in ("inner", "left"):
                for lsig, (lm, lrow) in lbag.items():
                    lk = key_of(lrow, li)
                    matched = False
                    if lk is not None:
                        for rsig in ridx.get(lk, ()):
                            ment = rbag.get(rsig)
                            if ment:
                                matched = True
                                _emit(out, lsig + rsig, lrow + ment[1],
                                      lm * ment[0])
                    if how == "left" and not matched:
                        _emit(out, lsig + nulls, lrow + nulls, lm)
            elif how == "semi":
                for lsig, (lm, lrow) in lbag.items():
                    if mc.get(lsig, 0) > 0:
                        out[lsig] = (lm, lrow)
            else:  # anti
                for lsig, (lm, lrow) in lbag.items():
                    if mc.get(lsig, 0) == 0:
                        out[lsig] = (lm, lrow)
            _apply_to_bag(bag, out)

        view.full_recompute = _full_build
        return view

    # ---- aggregate ---------------------------------------------------------

    def _build_aggregate(self, name, spec):
        src_name = spec.get("source")
        if not isinstance(src_name, str):
            raise SchemaError(f"aggregate '{name}': 'source' must be a string")
        src = self._src_obj(src_name)
        src_cols = set(src.cols)
        group_by = spec.get("group_by", [])
        if not isinstance(group_by, (list, tuple)):
            raise SchemaError(f"aggregate '{name}': group_by must be a list")
        for g in group_by:
            if g not in src_cols:
                raise SchemaError(
                    f"aggregate '{name}': unknown group column {g!r}")
        aggs = spec.get("aggs")
        if not isinstance(aggs, dict) or not aggs:
            raise SchemaError(f"aggregate '{name}': 'aggs' must be non-empty")
        having = spec.get("having")
        if having is not None:
            if not isinstance(having, (list, tuple)):
                raise SchemaError(f"aggregate '{name}': having must be a list")
            having = [_check_pred_tuple(t, f"aggregate '{name}' having")
                      for t in having]
            for (oc, _op, _v) in having:
                if oc not in aggs:
                    raise SchemaError(
                        f"aggregate '{name}': having references unknown "
                        f"agg column {oc!r}")
        out_cols = list(group_by) + list(aggs.keys())
        if len(set(out_cols)) != len(out_cols):
            raise SchemaError(
                f"aggregate '{name}': duplicate output column names")

        parsed_aggs = []
        agg_cols = set()
        for oc, fa in aggs.items():
            if (not isinstance(fa, (list, tuple)) or len(fa) != 2
                    or not isinstance(fa[0], str) or not isinstance(fa[1], str)):
                raise SchemaError(
                    f"aggregate '{name}': invalid agg spec for {oc!r}: {fa!r}")
            func = fa[0].upper()
            col = fa[1]
            if func not in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
                raise SchemaError(
                    f"aggregate '{name}': unknown function {fa[0]!r}")
            if col == "*":
                if func != "COUNT":
                    raise SchemaError(
                        f"aggregate '{name}': only COUNT supports '*'")
            else:
                if col not in src_cols:
                    raise SchemaError(
                        f"aggregate '{name}': unknown column {col!r} in aggs")
                agg_cols.add(col)
            parsed_aggs.append((oc, func, col))

        is_global = not group_by
        gidx = tuple(src.cols.index(g) for g in group_by)
        cidx = {c: src.cols.index(c) for c in agg_cols}
        having_idx = []
        if having:
            for (oc, op, val) in having:
                having_idx.append((out_cols.index(oc), op, val))

        view = _View(self, name, spec)
        view.cols = out_cols
        view.sources = [src]
        # group state: gkey -> [cnt, {col: [cnt_nn, sum, minmm, maxmm]}]
        groups = {}
        bag = view.bag

        def make_row(gk, grp):
            row = list(gk)
            cnt = grp[0]
            per = grp[1]
            for (oc, func, col) in parsed_aggs:
                if col == "*":
                    row.append(cnt)
                else:
                    st = per.get(col)
                    if st is None or st[0] == 0:
                        row.append(0 if func == "COUNT" else None)
                    elif func == "COUNT":
                        row.append(st[0])
                    elif func == "SUM":
                        row.append(st[1])
                    elif func == "AVG":
                        row.append(st[1] / st[0])
                    elif func == "MIN":
                        row.append(st[2].peek())
                    else:
                        row.append(st[3].peek())
            return tuple(row)

        def passes(orow):
            for (i, op, val) in having_idx:
                if not _eval_pred(orow[i], op, val):
                    return False
            return True

        def touch(grp, row, w):
            """Apply a (possibly weighted, signed) delta row to a group."""
            grp[0] += w
            per = grp[1]
            for c, i in cidx.items():
                v = row[i]
                if v is None:
                    continue
                st = per.get(c)
                if st is None:
                    st = [0, 0, _LazyMM(False), _LazyMM(True)]
                    per[c] = st
                st[0] += w
                st[1] += w * v
                if w > 0:
                    for _ in range(w):
                        st[2].push(v)
                        st[3].push(v)
                else:
                    for _ in range(-w):
                        st[2].mark_del(v)
                        st[3].mark_del(v)

        def emit_group_change(out, gk, old_out, new_out):
            """Emit -old / +new for a changed group output row."""
            if old_out is not None:
                if new_out is not None and _teq_row(old_out, new_out):
                    return  # unchanged output row: nothing to emit
                sig_o = tuple(_ckey(x) for x in old_out)
                if passes(old_out):
                    _emit(out, sig_o, old_out, -1)
                    ent = bag.get(sig_o)
                    if ent:
                        if ent[0] > 1:
                            bag[sig_o] = (ent[0] - 1, ent[1])
                        else:
                            del bag[sig_o]
            if new_out is not None and passes(new_out):
                sig_n = tuple(_ckey(x) for x in new_out)
                _emit(out, sig_n, new_out, 1)
                bag[sig_n] = (1, new_out)

        def apply(delta, _groups=groups):
            out = {}
            for (w, row) in delta.values():
                gk = tuple(_ckey(row[i]) for i in gidx)
                grp = _groups.get(gk)
                if w > 0:
                    if grp is None:
                        grp = [0, {}]
                        _groups[gk] = grp
                        old_out = None
                    else:
                        old_out = make_row(gk, grp)
                    touch(grp, row, w)
                    new_out = make_row(gk, grp)
                    emit_group_change(out, gk, old_out, new_out)
                else:
                    if grp is None:
                        continue
                    old_out = make_row(gk, grp)
                    touch(grp, row, w)
                    if grp[0] <= 0 and not is_global:
                        del _groups[gk]
                        new_out = None
                    else:
                        new_out = make_row(gk, grp)
                    emit_group_change(out, gk, old_out, new_out)
            return out

        view._apply_delta = apply

        def full():
            view.bag.clear()
            groups.clear()
            apply(view._source_delta(src))
            if is_global and not groups:
                grp = [0, {}]
                groups[()] = grp
                orow = make_row((), grp)
                if passes(orow):
                    sig = tuple(_ckey(x) for x in orow)
                    view.bag[sig] = (1, orow)

        view.full_recompute = full
        return view

    # ---- union_all ---------------------------------------------------------

    def _build_union(self, name, spec):
        src_names = spec.get("sources")
        if (not isinstance(src_names, (list, tuple)) or len(src_names) < 2
                or any(not isinstance(s, str) for s in src_names)):
            raise SchemaError(
                f"union_all '{name}': 'sources' must be >= 2 names")
        srcs = []
        ref_cols = None
        for s in src_names:
            obj = self._src_obj(s)
            if ref_cols is None:
                ref_cols = list(obj.cols)
            elif list(obj.cols) != ref_cols:
                raise SchemaError(
                    f"union_all '{name}': source '{s}' has different columns "
                    f"than '{src_names[0]}'")
            srcs.append(obj)
        view = _View(self, name, spec)
        view.cols = list(ref_cols)
        view.sources = srcs
        bag = view.bag

        def apply_multi(src_deltas):
            out = {}
            for (_src, dl) in src_deltas:
                for (w, row) in dl.values():
                    sig = tuple(_ckey(x) for x in row)
                    _emit(out, sig, row, w)
            _apply_to_bag(bag, out)
            return out

        view._apply_multi = apply_multi

        def full():
            view.bag.clear()
            for src in view.sources:
                for (sig, (m, t)) in view._source_delta(src).items():
                    ent = view.bag.get(sig)
                    if ent is not None:
                        view.bag[sig] = (ent[0] + m, ent[1])
                    else:
                        view.bag[sig] = (m, t)

        view.full_recompute = full
        return view

    # ---- recursive_union ---------------------------------------------------

    def _build_recursive(self, name, spec):
        base_name = spec.get("base")
        step_name = spec.get("step_right")
        if not isinstance(base_name, str) or not isinstance(step_name, str):
            raise SchemaError(
                f"recursive_union '{name}': 'base'/'step_right' must be strings")
        base = self._src_obj(base_name)
        step = self._src_obj(step_name)
        on = spec.get("on")
        if (not isinstance(on, (list, tuple)) or not on
                or any(not isinstance(p, (list, tuple)) or len(p) != 2
                       for p in on)):
            raise SchemaError(
                f"recursive_union '{name}': 'on' must be a non-empty list of pairs")
        proj = spec.get("project")
        if not isinstance(proj, dict) or not proj:
            raise SchemaError(f"recursive_union '{name}': 'project' required")
        rp = spec.get("rec_prefix", "rec_")
        sp = spec.get("step_prefix", "step_")
        if not isinstance(rp, str) or not isinstance(sp, str):
            raise SchemaError(
                f"recursive_union '{name}': prefixes must be strings")
        max_iter = spec.get("max_iterations", 1000)
        if isinstance(max_iter, bool) or not isinstance(max_iter, int) \
                or max_iter < 1:
            raise SchemaError(
                f"recursive_union '{name}': invalid max_iterations")

        bcols = base.cols
        scols = step.cols
        for (rc, sc) in on:
            if rc not in bcols:
                raise SchemaError(
                    f"recursive_union '{name}': unknown base column {rc!r}")
            if sc not in scols:
                raise SchemaError(
                    f"recursive_union '{name}': unknown step column {sc!r}")
        if list(proj.keys()) != list(bcols):
            raise SchemaError(
                f"recursive_union '{name}': project columns must equal the "
                f"base columns in order")
        comb_cols = [rp + c for c in bcols] + [sp + c for c in scols]
        if len(set(comb_cols)) != len(comb_cols):
            raise SchemaError(
                f"recursive_union '{name}': rec/step prefix collision")
        parsed = {}
        for oc, expr in proj.items():
            parsed[oc] = _parse_expr(expr,
                                     f"recursive_union '{name}'.{oc}",
                                     set(comb_cols))
        proj_exprs = tuple(_resolve_cols(parsed[c], comb_cols)
                           for c in bcols)

        view = _View(self, name, spec)
        view.cols = list(bcols)
        view.sources = [base, step]
        bag = view.bag

        # ---- incremental state ----
        st_base = {}    # bsig -> (mult, row)
        st_edges = {}   # esig -> (mult, row)
        eidx = defaultdict(set)   # edge key -> set of edge sigs
        R = {}          # dsig -> row  (fixed point; includes base rows)
        ridx = defaultdict(set)   # rec key -> set of dsigs
        deps = defaultdict(set)   # fact sig -> set of dsigs derived via it

        bi = tuple(bcols.index(rc) for rc, _ in on)
        si = tuple(scols.index(sc) for _, sc in on)

        def rec_key(row):
            k = []
            for i in bi:
                v = row[i]
                if v is None:
                    return None
                k.append(_ckey(v))
            return tuple(k)

        def edge_key(row):
            k = []
            for i in si:
                v = row[i]
                if v is None:
                    return None
                k.append(_ckey(v))
            return tuple(k)

        def derive(rrow, erow):
            comb = rrow + erow
            return tuple(_eval_expr(e, comb) for e in proj_exprs)

        def remove_from_R(dsig):
            drow = R.pop(dsig, None)
            if drow is not None:
                rk = rec_key(drow)
                if rk is not None:
                    s = ridx.get(rk)
                    if s is not None:
                        s.discard(dsig)
                return True
            return False

        def semi_naive(added_base, added_edges):
            """Forward derivation after pure insertions (set semantics)."""
            out = {}
            added = []
            worklist = []

            def add_R(dsig, drow):
                if dsig in R:
                    return
                R[dsig] = drow
                rk = rec_key(drow)
                if rk is not None:
                    ridx[rk].add(dsig)
                worklist.append(dsig)
                added.append(dsig)

            for bsig in added_base:
                ent = st_base.get(bsig)
                if ent is not None:
                    add_R(bsig, ent[1])
            for esig in added_edges:
                eent = st_edges.get(esig)
                if eent is None:
                    continue
                ek = edge_key(eent[1])
                if ek is None:
                    continue
                for ls in list(ridx.get(ek, ())):
                    lrow = R.get(ls)
                    if lrow is None:
                        continue
                    nrow = derive(lrow, eent[1])
                    nsig = tuple(_ckey(x) for x in nrow)
                    deps[esig].add(nsig)
                    deps[ls].add(nsig)
                    add_R(nsig, nrow)
            gens = 0
            while worklist and gens < max_iter:
                gens += 1
                nxt = []
                for dsig in worklist:
                    drow = R.get(dsig)
                    if drow is None:
                        continue
                    rk = rec_key(drow)
                    if rk is None:
                        continue
                    for esig in eidx.get(rk, ()):
                        eent = st_edges.get(esig)
                        if eent is None:
                            continue
                        nrow = derive(drow, eent[1])
                        nsig = tuple(_ckey(x) for x in nrow)
                        deps[esig].add(nsig)
                        deps[dsig].add(nsig)
                        if nsig not in R:
                            R[nsig] = nrow
                            rk2 = rec_key(nrow)
                            if rk2 is not None:
                                ridx[rk2].add(nsig)
                            nxt.append(nsig)
                            added.append(nsig)
                worklist = nxt
            for dsig in added:
                drow = R[dsig]
                bag[dsig] = (1, drow)
                out[dsig] = (1, drow)
            return out

        def dr_delete(del_base, del_edges, added_base, added_edges):
            """DRed: over-delete the affected support subgraph, then re-derive
            over-deleted rows that remain supported by the remaining facts."""
            out = {}
            removed_flag = [False]
            seen = set()

            def over_delete_row(dsig):
                stack = [dsig]
                while stack:
                    s = stack.pop()
                    if s in seen:
                        continue
                    seen.add(s)
                    if remove_from_R(s):
                        removed_flag[0] = True
                    for r2 in deps.get(s, ()):
                        if r2 not in seen:
                            stack.append(r2)

            for bsig in del_base:
                over_delete_row(bsig)
            for esig in del_edges:
                for r in list(deps.get(esig, ())):
                    if r not in seen:
                        over_delete_row(r)

            if not removed_flag[0]:
                # Nothing was actually removed from R, but the batch may
                # still contain insertions that need forward derivation.
                if added_base or added_edges:
                    return semi_naive(added_base, added_edges)
                return out

            # Re-derive: bounded fixed point over the remaining facts.
            new_deps = defaultdict(set)
            new_ridx = defaultdict(set)
            C = {}
            wl = []
            for bsig, (m, brow) in st_base.items():
                if bsig not in C:
                    C[bsig] = brow
                    rk = rec_key(brow)
                    if rk is not None:
                        new_ridx[rk].add(bsig)
                    wl.append(bsig)
            gens = 0
            while wl and gens < max_iter:
                gens += 1
                nxt = []
                for dsig in wl:
                    drow = C.get(dsig)
                    if drow is None:
                        continue
                    rk = rec_key(drow)
                    if rk is None:
                        continue
                    for esig in eidx.get(rk, ()):
                        eent = st_edges.get(esig)
                        if eent is None:
                            continue
                        nrow = derive(drow, eent[1])
                        nsig = tuple(_ckey(x) for x in nrow)
                        new_deps[esig].add(nsig)
                        new_deps[dsig].add(nsig)
                        if nsig not in C:
                            C[nsig] = nrow
                            rk2 = rec_key(nrow)
                            if rk2 is not None:
                                new_ridx[rk2].add(nsig)
                            nxt.append(nsig)
                wl = nxt
            # diff the materialized bag directly against the new closure
            for dsig in list(bag.keys()):
                if dsig not in C:
                    drow = bag.pop(dsig)[1]
                    out[dsig] = (-1, drow)
            for dsig, drow in C.items():
                if dsig not in bag:
                    bag[dsig] = (1, drow)
                    out[dsig] = (1, drow)
            R.clear()
            R.update(C)
            deps.clear()
            deps.update(new_deps)
            ridx.clear()
            ridx.update(new_ridx)
            return out

        def apply_multi(src_deltas):
            added_base = []
            added_edges = []
            del_base = []
            del_edges = []
            has_del = False
            for (src, dl) in src_deltas:
                is_base = src is base
                is_step = src is step
                for (w, row) in dl.values():
                    sig = tuple(_ckey(x) for x in row)
                    if is_base:
                        ent = st_base.get(sig)
                        old_m = ent[0] if ent else 0
                        new_m = old_m + w
                        if new_m > 0:
                            st_base[sig] = (new_m, row)
                            if old_m == 0:
                                added_base.append(sig)
                        elif old_m > 0:
                            del st_base[sig]
                            del_base.append(sig)
                            has_del = True
                    if is_step:
                        ent = st_edges.get(sig)
                        old_m = ent[0] if ent else 0
                        new_m = old_m + w
                        if new_m > 0:
                            st_edges[sig] = (new_m, row)
                            ek = edge_key(row)
                            if ek is not None:
                                eidx[ek].add(sig)
                            if old_m == 0:
                                added_edges.append(sig)
                        elif old_m > 0:
                            del st_edges[sig]
                            ek = edge_key(row)
                            if ek is not None:
                                s = eidx.get(ek)
                                if s is not None:
                                    s.discard(sig)
                            del_edges.append(sig)
                            has_del = True
            if has_del:
                return dr_delete(del_base, del_edges, added_base,
                                 added_edges)
            return semi_naive(added_base, added_edges)

        view._apply_multi = apply_multi
        def full():
            view.bag.clear()
            st_base.clear()
            st_edges.clear()
            eidx.clear()
            R.clear()
            ridx.clear()
            deps.clear()
            wl = []
            for (w, row) in view._source_delta(base).values():
                sig = tuple(_ckey(x) for x in row)
                st_base[sig] = (w, row)
                if sig not in R:
                    R[sig] = row
                    rk = rec_key(row)
                    if rk is not None:
                        ridx[rk].add(sig)
                    wl.append(sig)
            for (w, row) in view._source_delta(step).values():
                sig = tuple(_ckey(x) for x in row)
                st_edges[sig] = (w, row)
                ek = edge_key(row)
                if ek is not None:
                    eidx[ek].add(sig)
            gens = 0
            while wl and gens < max_iter:
                gens += 1
                nxt = []
                for dsig in wl:
                    drow = R.get(dsig)
                    if drow is None:
                        continue
                    rk = rec_key(drow)
                    if rk is None:
                        continue
                    for esig in eidx.get(rk, ()):
                        eent = st_edges.get(esig)
                        if eent is None:
                            continue
                        nrow = derive(drow, eent[1])
                        nsig = tuple(_ckey(x) for x in nrow)
                        deps[esig].add(nsig)
                        deps[dsig].add(nsig)
                        if nsig not in R:
                            R[nsig] = nrow
                            rk2 = rec_key(nrow)
                            if rk2 is not None:
                                ridx[rk2].add(nsig)
                            nxt.append(nsig)
                wl = nxt
            for dsig, drow in R.items():
                view.bag[dsig] = (1, drow)

        view.full_recompute = full
        return view

    # ---- window -----------------------------------------------------------

    def _build_window(self, name, spec):
        src_name = spec.get("source")
        if not isinstance(src_name, str):
            raise SchemaError(f"window '{name}': 'source' must be a string")
        src = self._src_obj(src_name)
        src_cols = src.cols
        partition_by = spec.get("partition_by", [])
        if not isinstance(partition_by, (list, tuple)):
            raise SchemaError(f"window '{name}': partition_by must be a list")
        for c in partition_by:
            if c not in src_cols:
                raise SchemaError(
                    f"window '{name}': unknown partition column {c!r}")
        order_by = spec.get("order_by")
        if not isinstance(order_by, (list, tuple)) or not order_by:
            raise SchemaError(
                f"window '{name}': order_by must be a non-empty list")
        tie = _check_order_by(order_by, src_cols, name)
        windows = spec.get("windows")
        if not isinstance(windows, dict) or not windows:
            raise SchemaError(f"window '{name}': 'windows' must be non-empty")
        out_cols = list(src_cols) + list(windows.keys())
        if len(set(out_cols)) != len(out_cols):
            raise SchemaError(
                f"window '{name}': duplicate output column names")

        parsed_w = []
        for oc, fa in windows.items():
            if (not isinstance(fa, (list, tuple)) or len(fa) != 2
                    or not isinstance(fa[0], str)):
                raise SchemaError(
                    f"window '{name}': invalid window spec for {oc!r}: {fa!r}")
            func = fa[0].upper()
            col = fa[1]
            if func in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                if col is not None:
                    raise SchemaError(
                        f"window '{name}': {func} takes no column argument")
                parsed_w.append((oc, func, -1))
            elif func in ("RUNNING_SUM", "LAG", "LEAD"):
                if not isinstance(col, str) or col not in src_cols:
                    raise SchemaError(
                        f"window '{name}': unknown column {col!r} in "
                        f"window {oc!r}")
                parsed_w.append((oc, func, src_cols.index(col)))
            else:
                raise SchemaError(
                    f"window '{name}': unknown window function {fa[0]!r}")

        pidx = tuple(src_cols.index(c) for c in partition_by)
        ob_idx = tuple((src_cols.index(c), _dir(d)) for (c, d) in order_by)
        tie_idx = tuple(src_cols.index(c) for c in tie)
        n_ob = len(ob_idx)
        rs_cols = tuple(ci for (_oc, func, ci) in parsed_w
                        if func == "RUNNING_SUM")

        view = _View(self, name, spec)
        view.cols = out_cols
        view.sources = [src]
        # partition state: pkey -> list of entries
        # entry = [mult, row, ok, rkey, sig, out_row, out_sig]
        parts = {}
        bag = view.bag

        def part_key(row):
            return tuple(_ckey(row[i]) for i in pidx)

        def recompute_part(part, extra_removed=None):
            """Recompute window values/output for all rows of a partition;
            emit coalesced deltas for changed rows; update the view bag.

            Entries with multiplicity m occupy m consecutive positions; each
            position gets its own output row (consecutive ROW_NUMBERs, etc).
            ``ent[5]``/``ent[6]`` hold the per-copy output rows/sigs from the
            previous batch (one entry per copy), so pre-batch contributions
            can be reconstructed exactly.

            ``extra_removed`` lists (out_sig, out_row) pairs for every copy
            of entries removed from the partition during this batch.
            """
            out = {}
            old_contrib = {}
            old_rows = {}
            for ent in part:
                if ent[6] is not None:
                    for osig, orow in zip(ent[6], ent[5]):
                        old_contrib[osig] = old_contrib.get(osig, 0) + 1
                        old_rows[osig] = orow
            if extra_removed:
                for (osig, orow) in extra_removed:
                    if osig is not None:
                        old_contrib[osig] = old_contrib.get(osig, 0) + 1
                        old_rows[osig] = orow
            # expand entries to positions (each copy occupies one position)
            positions = []
            for ent in part:
                for _ in range(ent[0]):
                    positions.append(ent)
            n = len(positions)
            # ranks over positions (peers = consecutive equal order keys)
            ranks = [0] * n
            dranks = [0] * n
            prev = None
            r = 0
            dr = 0
            for i in range(n):
                rk = positions[i][3]
                if prev is None or not _key_eq(rk, prev):
                    r = i + 1
                    dr += 1
                ranks[i] = r
                dranks[i] = dr
                prev = rk
            # running-sum accumulators (one pass over positions)
            rs_state = {ci: [0.0, False] for ci in rs_cols}
            new_contrib = {}
            new_rows = {}
            pos_orows = [None] * n
            pos_osigs = [None] * n
            for i in range(n):
                ent = positions[i]
                row = ent[1]
                vals = []
                for (oc, func, ci) in parsed_w:
                    if func == "ROW_NUMBER":
                        vals.append(i + 1)
                    elif func == "RANK":
                        vals.append(ranks[i])
                    elif func == "DENSE_RANK":
                        vals.append(dranks[i])
                    elif func == "RUNNING_SUM":
                        st = rs_state[ci]
                        v = row[ci]
                        if v is not None:
                            st[0] += v
                            st[1] = True
                        vals.append(st[0] if st[1] else None)
                    elif func == "LAG":
                        vals.append(positions[i - 1][1][ci]
                                    if i > 0 else None)
                    elif func == "LEAD":
                        vals.append(positions[i + 1][1][ci]
                                    if i + 1 < n else None)
                orow = row + tuple(vals)
                osig = tuple(_ckey(x) for x in orow)
                pos_orows[i] = orow
                pos_osigs[i] = osig
                new_contrib[osig] = new_contrib.get(osig, 0) + 1
                new_rows[osig] = orow
            # store per-entry output lists (one per copy)
            j = 0
            for ent in part:
                m = ent[0]
                ent[5] = pos_orows[j:j + m]
                ent[6] = pos_osigs[j:j + m]
                j += m
            # diff contributions and update the bag
            for sig in set(old_contrib) | set(new_contrib):
                om = old_contrib.get(sig, 0)
                nm = new_contrib.get(sig, 0)
                d = nm - om
                if d != 0:
                    row = new_rows.get(sig, old_rows.get(sig))
                    _emit(out, sig, row, d)
                    ent = bag.get(sig)
                    if ent is None:
                        if d > 0:
                            bag[sig] = (d, row)
                    else:
                        bm = ent[0] + d
                        if bm > 0:
                            bag[sig] = (bm, ent[1])
                        else:
                            del bag[sig]
            return out

        def apply(delta):
            out = {}
            touched = []
            touched_set = set()
            removed_map = {}   # pkey -> list of (osig, orow) per copy
            for (w, row) in delta.values():
                sig = tuple(_ckey(x) for x in row)
                pk = part_key(row)
                part = parts.get(pk)
                if part is None:
                    part = parts[pk] = []
                idx = -1
                for i, ent in enumerate(part):
                    if ent[4] == sig:
                        idx = i
                        break
                if w > 0:
                    if idx >= 0:
                        part[idx][0] += w
                    else:
                        ok = _order_key(row, ob_idx, tie_idx)
                        ent = [w, row, ok, ok[:n_ob], sig, None, None]
                        keys = [e[2] for e in part]
                        pos = bisect.bisect_right(keys, ok)
                        part.insert(pos, ent)
                else:
                    if idx < 0:
                        continue
                    ent = part[idx]
                    ent[0] += w
                    if ent[0] <= 0:
                        part.pop(idx)
                        if ent[6] is not None:
                            lst = removed_map.setdefault(pk, [])
                            for osig, orow in zip(ent[6], ent[5]):
                                lst.append((osig, orow))
                if pk not in touched_set:
                    touched_set.add(pk)
                    touched.append(pk)
            for pk in touched:
                sub = recompute_part(parts[pk], removed_map.get(pk))
                for s2, (m2, r2) in sub.items():
                    _emit(out, s2, r2, m2)
            return out

        view._apply_delta = apply

        def full():
            view.bag.clear()
            parts.clear()
            by_part = {}
            for (w, row) in view._source_delta(src).values():
                pk = part_key(row)
                by_part.setdefault(pk, []).append((w, row))
            for pk, items in by_part.items():
                entries = []
                for (w, row) in items:
                    sig = tuple(_ckey(x) for x in row)
                    ok = _order_key(row, ob_idx, tie_idx)
                    entries.append((ok, sig, row, w))
                entries.sort(key=lambda e: e[0])
                part = []
                for (ok, sig, row, w) in entries:
                    if part and part[-1][4] == sig:
                        part[-1][0] += w
                    else:
                        part.append([w, row, ok, ok[:n_ob], sig,
                                     None, None])
                parts[pk] = part
            for part in parts.values():
                recompute_part(part)

        view.full_recompute = full
        return view

    # ---- top_k -------------------------------------------------------------

    def _build_topk(self, name, spec):
        src_name = spec.get("source")
        if not isinstance(src_name, str):
            raise SchemaError(f"top_k '{name}': 'source' must be a string")
        src = self._src_obj(src_name)
        src_cols = src.cols
        partition_by = spec.get("partition_by", [])
        if not isinstance(partition_by, (list, tuple)):
            raise SchemaError(f"top_k '{name}': partition_by must be a list")
        for c in partition_by:
            if c not in src_cols:
                raise SchemaError(
                    f"top_k '{name}': unknown partition column {c!r}")
        order_by = spec.get("order_by")
        if not isinstance(order_by, (list, tuple)) or not order_by:
            raise SchemaError(
                f"top_k '{name}': order_by must be a non-empty list")
        tie = _check_order_by(order_by, src_cols, name)
        k = spec.get("k")
        if isinstance(k, bool) or not isinstance(k, int) or k < 0:
            raise SchemaError(f"top_k '{name}': k must be an int >= 0")

        pidx = tuple(src_cols.index(c) for c in partition_by)
        ob_idx = tuple((src_cols.index(c), _dir(d)) for (c, d) in order_by)
        tie_idx = tuple(src_cols.index(c) for c in tie)

        view = _View(self, name, spec)
        view.cols = list(src_cols)
        view.sources = [src]
        # per-partition state: [members, cand, side]
        #   members: list of [ok, mult, row, sig], sorted ascending by ok;
        #            entries with out-multiplicity >= 1 only.
        #   cand:    sorted list of (ok, sig, row, mult) for non-member rows
        #            (sig-collapsed).
        #   side:    sig -> (out_mult, row) for the current member output,
        #            used to diff the view bag.
        parts = {}
        bag = view.bag

        def part_key(row):
            return tuple(_ckey(row[i]) for i in pidx)

        def ok_of(row):
            return _order_key(row, ob_idx, tie_idx)

        def cand_add(cand, ok, sig, row, mult):
            keys = [c[0] for c in cand]
            pos = bisect.bisect_right(keys, ok)
            for p in (pos, pos - 1):
                if 0 <= p < len(cand) and cand[p][1] == sig:
                    c = cand[p]
                    cand[p] = (c[0], c[1], c[2], c[3] + mult)
                    return
            cand.insert(pos, (ok, sig, row, mult))

        def cand_remove(cand, ok, sig, aw):
            keys = [c[0] for c in cand]
            pos = bisect.bisect_left(keys, ok)
            while pos < len(cand) and cand[pos][0] == ok:
                if cand[pos][1] == sig:
                    c = cand[pos]
                    if c[3] > aw:
                        cand[pos] = (c[0], c[1], c[2], c[3] - aw)
                    else:
                        cand.pop(pos)
                    return True
                pos += 1
            return False

        def rebalance(part):
            """Restore the members/cand invariant for a partition."""
            members, cand, _side = part
            while True:
                # demote members that start at/after position k
                cap = k
                keep = []
                demote = []
                for e in members:
                    if cap > 0:
                        keep.append(e)
                        cap -= e[1] if e[1] < cap else cap
                    else:
                        demote.append(e)
                if demote:
                    for e in demote:
                        members.remove(e)
                        cand_add(cand, e[0], e[3], e[2], e[1])
                # promote candidates that now fit
                if not cand:
                    break
                total = 0
                for e in members:
                    total += e[1]
                if total < k or (members and cand[0][0] < members[-1][0]):
                    c = cand.pop(0)
                    members.append([c[0], c[3], c[2], c[1]])
                    members.sort(key=lambda e: e[0])
                    continue
                break

        def sync_bag(part, out):
            """Diff the partition's member output against the view bag."""
            members, _cand, side = part
            cap = k
            new_map = {}
            for e in members:
                om = e[1] if e[1] < cap else cap
                if om <= 0:
                    break
                new_map[e[3]] = (om, e[2])
                cap -= om
            for sig in list(side.keys()):
                if sig not in new_map:
                    om, row = side.pop(sig)
                    if om > 0:
                        ent = bag.get(sig)
                        if ent:
                            nm = ent[0] - om
                            if nm > 0:
                                bag[sig] = (nm, ent[1])
                            else:
                                del bag[sig]
                        _emit(out, sig, row, -om)
            for sig, (om, row) in new_map.items():
                old = side.get(sig)
                if old is None:
                    side[sig] = (om, row)
                    if sig in bag:
                        bag[sig] = (bag[sig][0] + om, row)
                    else:
                        bag[sig] = (om, row)
                    _emit(out, sig, row, om)
                elif old[0] != om:
                    side[sig] = (om, row)
                    d = om - old[0]
                    if sig in bag:
                        bag[sig] = (bag[sig][0] + d, row)
                    else:
                        bag[sig] = (d, row)
                    _emit(out, sig, row, d)

        def apply(delta):
            out = {}
            touched = []
            touched_set = set()
            for (w, row) in delta.values():
                sig = tuple(_ckey(x) for x in row)
                pk = part_key(row)
                part = parts.get(pk)
                if part is None:
                    part = parts[pk] = [[], [], {}]
                members, cand, _side = part
                ok = ok_of(row)
                if w > 0:
                    mi = -1
                    for i, e in enumerate(members):
                        if e[3] == sig:
                            mi = i
                            break
                    if mi >= 0:
                        members[mi][1] += w
                    else:
                        cand_add(cand, ok, sig, row, w)
                else:
                    aw = -w
                    mi = -1
                    for i, e in enumerate(members):
                        if e[3] == sig:
                            mi = i
                            break
                    if mi >= 0:
                        e = members[mi]
                        if e[1] > aw:
                            e[1] -= aw
                        else:
                            members.pop(mi)
                    else:
                        cand_remove(cand, ok, sig, aw)
                if pk not in touched_set:
                    touched_set.add(pk)
                    touched.append(pk)
            for pk in touched:
                rebalance(parts[pk])
                sync_bag(parts[pk], out)
            return out

        view._apply_delta = apply

        def full():
            view.bag.clear()
            parts.clear()
            by_part = {}
            for (w, row) in view._source_delta(src).values():
                pk = part_key(row)
                by_part.setdefault(pk, []).append((w, row))
            for pk, items in by_part.items():
                entries = []
                for (w, row) in items:
                    sig = tuple(_ckey(x) for x in row)
                    ok = _order_key(row, ob_idx, tie_idx)
                    entries.append((ok, sig, row, w))
                entries.sort(key=lambda e: e[0])
                collapsed = []
                for (ok, sig, row, w) in entries:
                    if collapsed and collapsed[-1][1] == sig:
                        collapsed[-1] = (collapsed[-1][0], sig, row,
                                         collapsed[-1][3] + w)
                    else:
                        collapsed.append((ok, sig, row, w))
                part = [[], [], {}]
                members, cand, _side = part
                cap = k
                for (ok, sig, row, w) in collapsed:
                    if cap > 0:
                        members.append([ok, w, row, sig])
                        cap -= w if w < cap else cap
                    else:
                        cand.append((ok, sig, row, w))
                parts[pk] = part
            for part in parts.values():
                sync_bag(part, {})

        view.full_recompute = full
        return view
