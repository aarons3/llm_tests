"""
Incremental View Maintenance (IVM) Engine.

Maintains arbitrary DAGs of relational materialized views incrementally with
O(delta) work per mutation batch instead of recomputing views from scratch.

Public API: IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError.

Design overview
---------------
* Every relation (base table or view) is a *bag* of rows:
  ``dict[row_tuple -> multiplicity]`` where a row tuple holds values in the
  relation's column order.
* Base-table mutations of one batch are folded into a single *coalesced net
  delta* per table; that delta is pushed through the view DAG in topological
  (creation) order, exactly once per view per batch.  Each operator computes
  its net output delta from its inputs' net deltas and maintains auxiliary
  state (join indexes, aggregate accumulators, sorted partition lists, DRed
  derivation graphs, ...) so only O(delta)-proportional work is performed.
* Multi-input views (join / union_all / recursive_union) consume all input
  deltas in one call, producing the exact net post-batch transition with zero
  double counting.
* ``recursive_union`` uses DRed: deletions over-retract the downstream
  derivation cone, then re-derive anything still supported (so cycles
  self-heal or die correctly).
"""

from __future__ import annotations

import heapq
from collections import Counter

__all__ = ["IVMEngine", "IVMError", "SchemaError", "ConstraintError", "DependencyError"]


class IVMError(Exception):
    pass


class SchemaError(IVMError):
    pass


class ConstraintError(IVMError):
    pass


class DependencyError(IVMError):
    pass


# ---------------------------------------------------------------------------
# Type-safe value keys: bool distinct from int/float; int/float unify
# numerically; None has its own identity.
# ---------------------------------------------------------------------------

_NUM = "N"
_BOOL = "B"
_STR = "S"
_TUP = "T"


def vkey(v):
    """Hashable/equality key implementing the type-safe equality rules."""
    if v is None:
        return (None,)
    t = type(v)
    if t is bool:
        return (_BOOL, v)
    if t is int or t is float:
        return (_NUM, v)
    if isinstance(v, bool):
        return (_BOOL, bool(v))
    if isinstance(v, (int, float)):
        return (_NUM, v)
    if t is str:
        return (_STR, v)
    if isinstance(v, str):
        return (_STR, str(v))
    if isinstance(v, (tuple, list)):
        return (_TUP, tuple(vkey(x) for x in v))
    try:
        hash(v)
    except TypeError:
        return (_TUP, (type(v).__name__, repr(v)))
    return (type(v).__name__, v)


def _unwrap_vk(vk):
    if vk[0] is None:
        return None
    if vk[0] == _TUP and isinstance(vk[1], tuple):
        return tuple(_unwrap_vk(x) for x in vk[1])
    return vk[1]


def skey(v):
    """Total order over non-None values (ranked by type family)."""
    if isinstance(v, bool):
        return (0, v)
    if isinstance(v, (int, float)):
        return (1, v)
    if isinstance(v, str):
        return (2, v)
    if isinstance(v, (tuple, list)):
        return (3, tuple(skey(x) for x in v))
    return (4, type(v).__name__, repr(v))


class _Rev:
    """Reverses comparison of an underlying key (used for DESC ordering)."""

    __slots__ = ("k",)

    def __init__(self, k):
        self.k = k

    def __lt__(self, other):
        return other.k < self.k

    def __le__(self, other):
        return other.k <= self.k

    def __gt__(self, other):
        return other.k > self.k

    def __ge__(self, other):
        return other.k >= self.k

    def __eq__(self, other):
        return self.k == other.k

    def __hash__(self):
        return hash(self.k)


def _col_asc_key(v):
    if v is None:
        return (1,)          # None sorts LAST in ASC
    return (0, skey(v))


def _col_desc_key(v):
    if v is None:
        return (0,)          # None sorts FIRST in DESC
    return (1, _Rev(skey(v)))


def _order_key(row, idx_dirs, tie_idx):
    k = []
    for i, desc in idx_dirs:
        k.append(_col_desc_key(row[i]) if desc else _col_asc_key(row[i]))
    for i in tie_idx:
        k.append(_col_asc_key(row[i]))
    return tuple(k)


def _order_key_no_tie(row, idx_dirs):
    k = []
    for i, desc in idx_dirs:
        k.append(_col_desc_key(row[i]) if desc else _col_asc_key(row[i]))
    return tuple(k)


# ---------------------------------------------------------------------------
# Predicates (SQL NULL semantics + type-safe equality)
# ---------------------------------------------------------------------------

_PRED_OPS = frozenset(["=", "!=", "<", "<=", ">", ">=", "IN", "IS NULL", "IS NOT NULL"])


def _is_iterable(x):
    if isinstance(x, str) or isinstance(x, bytes):
        return False
    try:
        iter(x)
        return True
    except TypeError:
        return False


def _cmp_op(a, op, b):
    if op == "<":
        return a < b
    if op == "<=":
        return a <= b
    if op == ">":
        return a > b
    return a >= b


def _compile_pred(op, val):
    """Compile a predicate on a single value into a callable value -> bool."""
    if op == "=":
        vk = vkey(val)
        def f(v, _vk=vk):
            return v is not None and vkey(v) == _vk
    elif op == "!=":
        vk = vkey(val)
        def f(v, _vk=vk):
            return v is not None and val is not None and vkey(v) != _vk
    elif op in ("<", "<=", ">", ">="):
        if val is None:
            def f(v):
                return False
        else:
            def f(v, _op=op, _val=val):
                if v is None:
                    return False
                if isinstance(v, bool) != isinstance(_val, bool):
                    if isinstance(v, (int, float)) != isinstance(_val, (int, float)):
                        return False
                try:
                    return _cmp_op(v, _op, _val)
                except TypeError:
                    return False
    elif op == "IN":
        keys = {vkey(x) for x in val}
        def f(v, _keys=keys):
            return v is not None and vkey(v) in _keys
    elif op == "IS NULL":
        def f(v):
            return v is None
    elif op == "IS NOT NULL":
        def f(v):
            return v is not None
    else:
        raise SchemaError(f"unknown predicate operator {op!r}")
    return f


def _wrap_pred(val_pred, idx):
    def pred(row):
        return val_pred(row[idx])
    return pred


def _compile_pred_list(preds, col_idx, what):
    """preds: list of (col, op, val). Returns list of row -> bool callables."""
    out = []
    for p in preds:
        if not isinstance(p, tuple) or len(p) != 3 or not isinstance(p[0], str):
            raise SchemaError(f"invalid {what} predicate: {p!r}")
        col, op, val = p
        if col not in col_idx:
            raise SchemaError(f"unknown column {col!r} in {what}")
        if op not in _PRED_OPS:
            raise SchemaError(f"unknown predicate operator {op!r}")
        if op == "IN" and not _is_iterable(val):
            raise SchemaError(f"{what} IN requires an iterable value")
        out.append(_wrap_pred(_compile_pred(op, val), col_idx[col]))
    return out


def _pred_ok(row, preds):
    for f in preds:
        if not f(row):
            return False
    return True


# ---------------------------------------------------------------------------
# Expressions
# ---------------------------------------------------------------------------

def _norm_expr(e):
    if isinstance(e, str):
        return ("col", e)
    if isinstance(e, tuple) and e:
        return e
    raise SchemaError(f"invalid expression: {e!r}")


def _validate_expr(e, allowed):
    e = _norm_expr(e)
    tag = e[0]
    if tag == "col":
        if len(e) != 2 or not isinstance(e[1], str):
            raise SchemaError(f"invalid col expression: {e!r}")
        if e[1] not in allowed:
            raise SchemaError(f"unknown column {e[1]!r} in expression")
        return e
    if tag == "lit":
        if len(e) != 2:
            raise SchemaError(f"invalid lit expression: {e!r}")
        return e
    if tag in ("add", "sub", "mul", "div"):
        if len(e) != 3:
            raise SchemaError(f"invalid arithmetic expression: {e!r}")
        return (tag, _validate_expr(e[1], allowed), _validate_expr(e[2], allowed))
    if tag == "coalesce":
        if len(e) < 2:
            raise SchemaError("coalesce requires >= 1 argument")
        return (tag,) + tuple(_validate_expr(s, allowed) for s in e[1:])
    raise SchemaError(f"unknown expression operator {tag!r}")


def _eval_expr(e, lookup):
    tag = e[0]
    if tag == "col":
        return lookup(e[1])
    if tag == "lit":
        return e[1]
    if tag == "coalesce":
        for sub in e[1:]:
            v = _eval_expr(sub, lookup)
            if v is not None:
                return v
        return None
    a = _eval_expr(e[1], lookup)
    b = _eval_expr(e[2], lookup)
    if a is None or b is None:
        return None
    if tag == "add":
        try:
            return a + b
        except TypeError:
            return None
    if tag == "sub":
        try:
            return a - b
        except TypeError:
            return None
    if tag == "mul":
        try:
            return a * b
        except TypeError:
            return None
    if tag == "div":
        try:
            if b == 0:
                return None
            return a / b
        except (TypeError, ZeroDivisionError):
            return None
    raise SchemaError(f"unknown expression operator {tag!r}")


# ---------------------------------------------------------------------------
# Ordered-list helpers (for window / top_k partitions)
# ---------------------------------------------------------------------------

def _bisect_pos(lst, key):
    """Rightmost insertion position for key."""
    lo, hi = 0, len(lst)
    while lo < hi:
        mid = (lo + hi) // 2
        if lst[mid][0] <= key:
            lo = mid + 1
        else:
            hi = mid
    return lo


def _bisect_left_pos(lst, key):
    lo, hi = 0, len(lst)
    while lo < hi:
        mid = (lo + hi) // 2
        if lst[mid][0] < key:
            lo = mid + 1
        else:
            hi = mid
    return lo


def _remove_entry(lst, key, row, rowpos):
    """Remove one entry with this key whose row (at index rowpos) equals row."""
    lo = _bisect_left_pos(lst, key)
    n = len(lst)
    for i in range(lo, n):
        if lst[i][0] != key:
            break
        if lst[i][rowpos] == row:
            del lst[i]
            return True
    return False


# ---------------------------------------------------------------------------
# Relations
# ---------------------------------------------------------------------------

class _Rel:
    def __init__(self, name, cols):
        self.name = name
        self.cols = list(cols)
        self.col_idx = {c: i for i, c in enumerate(self.cols)}
        self.bag = {}            # row tuple -> multiplicity (>0)
        self.dependents = set()  # view names depending on this relation


class _Table(_Rel):
    def __init__(self, name, cols, primary_key):
        super().__init__(name, cols)
        self.primary_key = primary_key
        self.pk_idx = self.col_idx[primary_key]
        self.rows = {}           # vkey(pk) -> row tuple


class _View(_Rel):
    def __init__(self, name, cols, sources):
        super().__init__(name, cols)
        self.sources = list(sources)   # relation names in delta-arg order
        self.spec = None
        self.eng = None

    def init_materialize(self):
        raise NotImplementedError

    def apply_deltas(self, deltas):
        raise NotImplementedError

    def _bump(self, bag, row, d):
        nc = bag.get(row, 0) + d
        if nc <= 0:
            bag.pop(row, None)
        elif nc:
            bag[row] = nc


# ---------------------------------------------------------------------------
# Operators
# ---------------------------------------------------------------------------

class _FilterView(_View):
    def init_materialize(self):
        src = self.eng.rels[self.sources[0]]
        self.bag = {r: c for r, c in src.bag.items() if _pred_ok(r, self.preds)}

    def apply_deltas(self, deltas):
        out = Counter()
        bag = self.bag
        for r, d in deltas[0].items():
            if _pred_ok(r, self.preds):
                out[r] += d
                self._bump(bag, r, d)
        return out


class _ProjectView(_View):
    def _proj(self, row):
        idx = self.src_col_idx
        def lookup(name):
            return row[idx[name]]
        return tuple(_eval_expr(e, lookup) for e in self.exprs)

    def init_materialize(self):
        src = self.eng.rels[self.sources[0]]
        bag = self.bag
        for r, c in src.bag.items():
            p = self._proj(r)
            bag[p] = bag.get(p, 0) + c

    def apply_deltas(self, deltas):
        out = Counter()
        bag = self.bag
        for r, d in deltas[0].items():
            p = self._proj(r)
            out[p] += d
            self._bump(bag, p, d)
        return out


class _DistinctView(_View):
    def init_materialize(self):
        src = self.eng.rels[self.sources[0]]
        self.in_ct = dict(src.bag)
        self.bag = {r: 1 for r in src.bag}

    def apply_deltas(self, deltas):
        out = Counter()
        in_ct = self.in_ct
        bag = self.bag
        for r, d in deltas[0].items():
            old = in_ct.get(r, 0)
            new = old + d
            if new <= 0:
                in_ct.pop(r, None)
            else:
                in_ct[r] = new
            if old <= 0 < new:
                out[r] += 1
                bag[r] = 1
            elif old > 0 >= new:
                out[r] -= 1
                bag.pop(r, None)
        return out


class _JoinView(_View):
    def init_materialize(self):
        L = self.eng.rels[self.sources[0]]
        R = self.eng.rels[self.sources[1]]
        self.L_idx = {}   # key -> {lrow: ct}
        self.R_idx = {}   # key -> {rrow: ct}
        self.R_tot = {}   # key -> total right multiplicity
        for rrow, c in R.bag.items():
            k = self._key(rrow, self.rkey_idx)
            if k is None:
                continue
            self.R_idx.setdefault(k, {})[rrow] = c
            self.R_tot[k] = self.R_tot.get(k, 0) + c
        bag = self.bag
        how = self.how
        for lrow, ml in L.bag.items():
            k = self._key(lrow, self.lkey_idx)
            if k is not None:
                self.L_idx.setdefault(k, {})[lrow] = ml
                matches = self.R_idx.get(k)
            else:
                matches = None
            if how in ("inner", "left"):
                if matches:
                    for rrow, mr in matches.items():
                        bag[lrow + rrow] = bag.get(lrow + rrow, 0) + ml * mr
                elif how == "left":
                    bag[lrow + self.nullpad] = bag.get(lrow + self.nullpad, 0) + ml
            elif how == "semi":
                if k is not None and self.R_tot.get(k, 0) > 0:
                    bag[lrow] = bag.get(lrow, 0) + ml
            else:  # anti
                if matches is None:
                    bag[lrow] = bag.get(lrow, 0) + ml

    @staticmethod
    def _key(row, idxs):
        out = []
        for i in idxs:
            v = row[i]
            if v is None:
                return None
            out.append(vkey(v))
        return tuple(out)

    def apply_deltas(self, deltas):
        dl, dr = deltas
        if not dl and not dr:
            return Counter()
        out = Counter()
        how = self.how
        L_idx, R_idx, R_tot = self.L_idx, self.R_idx, self.R_tot
        nullpad = self.nullpad

        # ---- term 1: dL x R_old (also updates left index) ----
        for lrow, m in dl.items():
            if m == 0:
                continue
            k = self._key(lrow, self.lkey_idx)
            if k is not None:
                sub = L_idx.setdefault(k, {})
                nc = sub.get(lrow, 0) + m
                if nc <= 0:
                    sub.pop(lrow, None)
                    if not sub:
                        L_idx.pop(k, None)
                else:
                    sub[lrow] = nc
                if how in ("inner", "left"):
                    matches = R_idx.get(k)
                    if matches:
                        for rrow, mr in matches.items():
                            out[lrow + rrow] += m * mr
                    elif how == "left":
                        out[lrow + nullpad] += m
                else:
                    tot = R_tot.get(k, 0)
                    if (how == "semi" and tot > 0) or (how == "anti" and tot == 0):
                        out[lrow] += m
            else:
                # left row with a NULL join key: never matches
                if how == "left":
                    out[lrow + nullpad] += m
                elif how == "anti":
                    out[lrow] += m

        # ---- term 2: L_new x dR (also updates right index / match totals) ----
        for rrow, s in dr.items():
            if s == 0:
                continue
            k = self._key(rrow, self.rkey_idx)
            if k is None:
                continue
            sub = R_idx.setdefault(k, {})
            nc = sub.get(rrow, 0) + s
            if nc <= 0:
                sub.pop(rrow, None)
                if not sub:
                    R_idx.pop(k, None)
            else:
                sub[rrow] = nc
            old_tot = R_tot.get(k, 0)
            new_tot = old_tot + s
            if new_tot <= 0:
                R_tot.pop(k, None)
                new_tot = 0
            else:
                R_tot[k] = new_tot

            lsub = L_idx.get(k)
            if not lsub:
                continue
            items = list(lsub.items())
            if how in ("inner", "left"):
                for lrow, ml in items:
                    out[lrow + rrow] += ml * s
                if how == "left":
                    for lrow, ml in items:
                        if old_tot == 0 < new_tot:
                            out[lrow + nullpad] -= ml
                        elif old_tot > 0 >= new_tot:
                            out[lrow + nullpad] += ml
            elif how == "semi":
                for lrow, ml in items:
                    if old_tot == 0 < new_tot:
                        out[lrow] += ml
                    elif old_tot > 0 >= new_tot:
                        out[lrow] -= ml
            else:  # anti
                for lrow, ml in items:
                    if old_tot == 0 < new_tot:
                        out[lrow] -= ml
                    elif old_tot > 0 >= new_tot:
                        out[lrow] += ml

        for r, d in out.items():
            self._bump(self.bag, r, d)
        return out


class _AggView(_View):
    _FUNCS = frozenset(["COUNT", "SUM", "AVG", "MIN", "MAX"])

    # ---- helpers ----

    def _gkey(self, row):
        return tuple(vkey(row[i]) for i in self.group_idx)

    def _grepr(self, row):
        return tuple(row[i] for i in self.group_idx)

    def _new_group(self, g, gcount, grepr):
        st = {"cnt": gcount, "repr": grepr}
        for i, (func, _col) in enumerate(self.agg_defs):
            if func in ("COUNT", "SUM", "AVG"):
                st[(i, "n")] = 0
            if func in ("SUM", "AVG"):
                st[(i, "s")] = 0
            if func in ("MIN", "MAX"):
                st[(i, "h")] = []
                st[(i, "c")] = {}
        self.groups[g] = st
        return st

    def _update_group(self, g, r, d, grepr):
        st = self.groups.get(g)
        if st is None:
            st = self._new_group(g, 0, grepr)
        st["cnt"] += d
        for i, j in enumerate(self.val_idx):
            if j is None:
                continue
            v = r[j]
            if v is None:
                continue
            func = self.agg_defs[i][0]
            if func in ("COUNT", "SUM", "AVG"):
                st[(i, "n")] += d
            if func in ("SUM", "AVG"):
                try:
                    st[(i, "s")] += d * v
                except TypeError:
                    pass
            if func in ("MIN", "MAX"):
                vk = vkey(v)
                c = st[(i, "c")]
                nc = c.get(vk, 0) + d
                c[vk] = nc if nc > 0 else 0
                if d > 0:
                    h = st[(i, "h")]
                    if func == "MIN":
                        e = (skey(v), vk)
                    else:
                        e = (_Rev(skey(v)), vk)
                    for _ in range(d):
                        heapq.heappush(h, e)

    def _peek(self, st, i):
        h = st[(i, "h")]
        c = st[(i, "c")]
        while h and c.get(h[0][1], 0) == 0:
            heapq.heappop(h)
        if not h:
            return None
        return _unwrap_vk(h[0][1])

    def _agg_value(self, st, i):
        func = self.agg_defs[i][0]
        if func == "COUNT":
            if self.star[i]:
                return st["cnt"]
            return st[(i, "n")]
        if func == "SUM":
            return st[(i, "s")] if st[(i, "n")] > 0 else None
        if func == "AVG":
            n = st[(i, "n")]
            return (st[(i, "s")] / n) if n > 0 else None
        if func == "MIN":
            return self._peek(st, i)
        return self._peek(st, i)

    def _out_row(self, st):
        if st is None or (st["cnt"] <= 0 and not self.global_agg):
            return None
        vals = tuple(self._agg_value(st, i) for i in range(len(self.agg_defs)))
        row = st["repr"] + vals
        for f in self.having:
            if not f(row):
                return None
        return row

    def init_materialize(self):
        src = self.eng.rels[self.sources[0]]
        self.groups = {}
        if self.global_agg:
            self._new_group((), 0, ())
        for r, c in src.bag.items():
            self._update_group(self._gkey(r), r, c, self._grepr(r))
        bag = self.bag
        for st in self.groups.values():
            row = self._out_row(st)
            if row is not None:
                bag[row] = 1

    def apply_deltas(self, deltas):
        out = Counter()
        for r, d in deltas[0].items():
            g = self._gkey(r)
            st = self.groups.get(g)
            if st is None:
                if d <= 0:
                    continue
                old = None
            else:
                old = self._out_row(st)
            self._update_group(g, r, d, self._grepr(r))
            st = self.groups.get(g)
            new = self._out_row(st)
            if st is not None and st["cnt"] <= 0 and not self.global_agg:
                self.groups.pop(g, None)
            if old != new:
                if old is not None:
                    out[old] -= 1
                    self._bump(self.bag, old, -1)
                if new is not None:
                    out[new] += 1
                    self._bump(self.bag, new, 1)
        return out


class _UnionAllView(_View):
    def init_materialize(self):
        bag = self.bag
        for s in self.sources:
            for r, c in self.eng.rels[s].bag.items():
                bag[r] = bag.get(r, 0) + c

    def apply_deltas(self, deltas):
        out = Counter()
        for d in deltas:
            for r, c in d.items():
                out[r] += c
                self._bump(self.bag, r, c)
        return out


class _RecUnionView(_View):
    """Set-semantics recursive fixed point maintained with DRed."""

    def init_materialize(self):
        base = self.eng.rels[self.base]
        step = self.eng.rels[self.step]
        self.base_ct = {r: c for r, c in base.bag.items() if c > 0}
        self.step_bag = {r: c for r, c in step.bag.items() if c > 0}
        self.R = set()
        self.parents_of = {}   # child -> set[(parent_fact, step_row)]
        self.child_index = {}  # parent_fact -> set[(child, step_row)]
        self.step_index = {}   # step_row -> set[parent_fact]
        for b in self.base_ct:
            self.R.add(b)
        self.bag = {r: 1 for r in self.R}
        work = list(self.R)
        iters = 0
        while work:
            p = work.pop()
            for s in self.step_bag:
                c = self._derive(p, s)
                if c is not None:
                    self._index(p, c, s)
                    if c not in self.R:
                        self.R.add(c)
                        self.bag[c] = 1
                        work.append(c)
            iters += 1
            if iters > self.max_it:
                raise SchemaError("recursive_union exceeded max_iterations")

    def _match(self, r, s):
        for ri, si in self.match_idx:
            a = r[ri]
            b = s[si]
            if a is None or b is None:
                return False
            if vkey(a) != vkey(b):
                return False
        return True

    def _derive(self, r, s):
        if not self._match(r, s):
            return None
        nrec = self.nrec
        uidx = self.union_idx
        def lookup(name):
            j = uidx[name]
            return r[j] if j < nrec else s[j - nrec]
        try:
            return tuple(_eval_expr(e, lookup) for e in self.exprs)
        except (TypeError, ValueError):
            return None

    def _index(self, p, c, srow):
        self.parents_of.setdefault(c, set()).add((p, srow))
        self.child_index.setdefault(p, set()).add((c, srow))
        self.step_index.setdefault(srow, set()).add(p)

    def _forget_parent(self, p):
        ent = self.child_index.pop(p, None)
        if ent:
            for (c, s) in ent:
                ps = self.parents_of.get(c)
                if ps is not None:
                    ps.discard((p, s))
                    if not ps:
                        self.parents_of.pop(c, None)
                si = self.step_index.get(s)
                if si is not None:
                    si.discard(p)
                    if not si:
                        self.step_index.pop(s, None)

    def _forget_step(self, srow):
        for p in list(self.step_index.get(srow, ())):
            ent = self.child_index.get(p)
            if ent:
                for (c, s) in list(ent):
                    if s == srow:
                        ent.discard((c, s))
                        ps = self.parents_of.get(c)
                        if ps is not None:
                            ps.discard((p, srow))
                            if not ps:
                                self.parents_of.pop(c, None)
        self.step_index.pop(srow, None)

    def apply_deltas(self, deltas):
        base_d, step_d = deltas
        out = Counter()
        # -- apply base membership deltas --
        removed_base, added_base = [], []
        for r, d in base_d.items():
            nc = self.base_ct.get(r, 0) + d
            if nc <= 0:
                if r in self.base_ct:
                    removed_base.append(r)
                self.base_ct.pop(r, None)
            else:
                if r not in self.base_ct:
                    added_base.append(r)
                self.base_ct[r] = nc
        # -- apply step deltas --
        removed_steps, added_steps = [], []
        for r, d in step_d.items():
            nc = self.step_bag.get(r, 0) + d
            if nc <= 0:
                if r in self.step_bag:
                    removed_steps.append(r)
                self.step_bag.pop(r, None)
            else:
                if r not in self.step_bag:
                    added_steps.append(r)
                self.step_bag[r] = nc

        # -- DELETIONS: DRed retract + re-derive --
        if removed_base or removed_steps:
            T = set()
            stack = []
            def taint(c):
                if c in self.R and c not in T and c not in self.base_ct:
                    T.add(c)
                    stack.append(c)
            for b in removed_base:
                taint(b)
            for s in removed_steps:
                for p in self.step_index.get(s, ()):
                    ent = self.child_index.get(p)
                    if not ent:
                        continue
                    for (c, s2) in ent:
                        if s2 == s:
                            taint(c)
            while stack:
                p = stack.pop()
                for (c, s) in self.child_index.get(p, ()):
                    if self.step_bag.get(s, 0) > 0:
                        taint(c)
            for p in T:
                self.R.discard(p)
            # re-derive over-deleted facts that are still supported
            work = []
            for c in T:
                for (p, s) in self.parents_of.get(c, ()):
                    if p in self.R and self.step_bag.get(s, 0) > 0:
                        work.append(c)
                        break
            while work:
                c = work.pop()
                if c in self.R or c not in T:
                    continue
                self.R.add(c)
                for (ch, s) in self.child_index.get(c, ()):
                    if ch in T and ch not in self.R and self.step_bag.get(s, 0) > 0:
                        work.append(ch)
            for p in T:
                if p not in self.R:
                    out[p] -= 1
                    self.bag.pop(p, None)
                    self._forget_parent(p)
            for s in removed_steps:
                if self.step_bag.get(s, 0) <= 0:
                    self._forget_step(s)

        # -- INSERTIONS: forward closure --
        new_facts = []
        for r in added_base:
            if r not in self.R:
                self.R.add(r)
                self.bag[r] = 1
                out[r] += 1
                new_facts.append(r)
        for s in added_steps:
            for r in list(self.R):
                c = self._derive(r, s)
                if c is not None:
                    self._index(r, c, s)
                    if c not in self.R:
                        self.R.add(c)
                        self.bag[c] = 1
                        out[c] += 1
                        new_facts.append(c)
        iters = 0
        limit = self.max_it
        while new_facts:
            p = new_facts.pop()
            for s in list(self.step_bag):
                c = self._derive(p, s)
                if c is not None:
                    self._index(p, c, s)
                    if c not in self.R:
                        self.R.add(c)
                        self.bag[c] = 1
                        out[c] += 1
                        new_facts.append(c)
            iters += 1
            if iters > limit:
                raise SchemaError("recursive_union exceeded max_iterations")
        return out


class _WindowView(_View):
    """Entries: [sort_key, order_key, row, out_row]."""

    def init_materialize(self):
        src = self.eng.rels[self.sources[0]]
        self.parts = {}
        self.bag = {}
        for r, c in src.bag.items():
            pk = self._pkey(r)
            ent = self.parts.setdefault(pk, [])
            sk, ok = self._skey(r), self._okey(r)
            for _ in range(c):
                ent.append([sk, ok, r, None])
        for lst in self.parts.values():
            lst.sort(key=lambda e: e[0])
        for pk in list(self.parts):
            self._recompute(pk)
        self.bag = {}
        for lst in self.parts.values():
            for e in lst:
                self.bag[e[3]] = self.bag.get(e[3], 0) + 1

    def _pkey(self, r):
        return tuple(vkey(r[i]) for i in self.part_idx)

    def _skey(self, r):
        return _order_key(r, self.idx_dirs, self.tie_idx)

    def _okey(self, r):
        return _order_key_no_tie(r, self.idx_dirs)

    def _recompute(self, pk):
        lst = self.parts.get(pk)
        if not lst:
            return
        n = len(lst)
        rank = dense = 0
        prev_okey = object()
        prev_row = None
        run_sum = 0
        run_has = False
        for idx in range(n):
            e = lst[idx]
            ok = e[1]
            if idx == 0 or ok != prev_okey:
                rank = idx + 1
                dense = dense + 1 if idx else 1
                prev_okey = ok
            vals = []
            for func, j in self.win_specs:
                if func == "ROW_NUMBER":
                    vals.append(idx + 1)
                elif func == "RANK":
                    vals.append(rank)
                elif func == "DENSE_RANK":
                    vals.append(dense)
                elif func == "RUNNING_SUM":
                    v = e[2][j]
                    if v is not None:
                        try:
                            run_sum = run_sum + v
                            run_has = True
                        except TypeError:
                            pass
                    vals.append(run_sum if run_has else None)
                elif func == "LAG":
                    vals.append(None if prev_row is None else prev_row[j])
                else:  # LEAD
                    nxt = lst[idx + 1][2] if idx + 1 < n else None
                    vals.append(None if nxt is None else nxt[j])
            e[3] = e[2] + tuple(vals)
            prev_row = e[2]

    def apply_deltas(self, deltas):
        out = Counter()
        d0 = deltas[0]
        touched = {}
        for r, d in d0.items():
            touched.setdefault(self._pkey(r), []).append((r, d))
        for pk, changes in touched.items():
            lst = self.parts.setdefault(pk, [])
            oldc = Counter(e[3] for e in lst)
            for r, d in changes:
                key = self._skey(r)
                if d > 0:
                    ok = self._okey(r)
                    for _ in range(d):
                        pos = _bisect_pos(lst, key)
                        lst.insert(pos, [key, ok, r, None])
                else:
                    for _ in range(-d):
                        _remove_entry(lst, key, r, 2)
            if not lst:
                self.parts.pop(pk, None)
            self._recompute(pk)
            newc = Counter(e[3] for e in lst)
            for k in set(oldc) | set(newc):
                w = newc.get(k, 0) - oldc.get(k, 0)
                if w:
                    out[k] += w
                    self._bump(self.bag, k, w)
        return out


class _TopKView(_View):
    """Entries: [sort_key, row]."""

    def init_materialize(self):
        src = self.eng.rels[self.sources[0]]
        self.parts = {}
        for r, c in src.bag.items():
            pk = self._pkey(r)
            lst = self.parts.setdefault(pk, [])
            key = self._skey(r)
            for _ in range(c):
                pos = _bisect_pos(lst, key)
                lst.insert(pos, [key, r])
        bag = self.bag
        for lst in self.parts.values():
            for e in lst[:self.k]:
                bag[e[1]] = bag.get(e[1], 0) + 1

    def _pkey(self, r):
        return tuple(vkey(r[i]) for i in self.part_idx)

    def _skey(self, r):
        return _order_key(r, self.idx_dirs, self.tie_idx)

    def apply_deltas(self, deltas):
        out = Counter()
        bag = self.bag
        k = self.k
        for r, d in deltas[0].items():
            if d == 0:
                continue
            pk = self._pkey(r)
            lst = self.parts.setdefault(pk, [])
            key = self._skey(r)
            if d > 0:
                for _ in range(d):
                    pos = _bisect_pos(lst, key)
                    lst.insert(pos, [key, r])
                    if pos < k:
                        out[r] += 1
                        self._bump(bag, r, 1)
                        if len(lst) > k:
                            victim = lst[k][1]
                            out[victim] -= 1
                            self._bump(bag, victim, -1)
            else:
                for _ in range(-d):
                    pos = _find_entry(lst, key, r)
                    if pos < 0:
                        continue
                    was_top = pos < k
                    del lst[pos]
                    if was_top:
                        out[r] -= 1
                        self._bump(bag, r, -1)
                        if len(lst) >= k:
                            prom = lst[k - 1][1]
                            out[prom] += 1
                            self._bump(bag, prom, 1)
                    if not lst:
                        self.parts.pop(pk, None)
        return out


def _find_entry(lst, key, row):
    lo = _bisect_left_pos(lst, key)
    n = len(lst)
    for i in range(lo, n):
        if lst[i][0] != key:
            break
        if lst[i][1] == row:
            return i
    return -1


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------

class IVMEngine:
    def __init__(self):
        self.rels = {}
        self.view_order = []          # topological order (creation order)
        self.version = 0
        self.subs = {}                # view name -> {sub_id: cb}
        self._next_sub = 0

    # ---------------- schema ----------------

    def create_table(self, name, columns, primary_key):
        if not isinstance(name, str) or not name:
            raise SchemaError("table name must be a non-empty string")
        if name in self.rels:
            raise SchemaError(f"table/view {name!r} already exists")
        if not isinstance(columns, (list, tuple)) or not columns:
            raise SchemaError("columns must be a non-empty list")
        cols = list(columns)
        if len(set(cols)) != len(cols):
            raise SchemaError("duplicate column names")
        if primary_key not in cols:
            raise SchemaError(f"primary key {primary_key!r} not in columns")
        self.rels[name] = _Table(name, cols, primary_key)

    def table_columns(self, name):
        rel = self.rels.get(name)
        if not isinstance(rel, _Table):
            raise SchemaError(f"unknown table {name!r}")
        return list(rel.cols)

    def view_columns(self, name):
        rel = self.rels.get(name)
        if not isinstance(rel, _View):
            raise SchemaError(f"unknown view {name!r}")
        return list(rel.cols)

    # ---------------- base mutations ----------------

    def apply_batch(self, ops):
        if not isinstance(ops, list):
            raise SchemaError("ops must be a list")
        undo = []            # (kind, table, pk_key, old_tuple, new_tuple)
        tdelta = {}
        try:
            for op in ops:
                if not isinstance(op, tuple) or not op:
                    raise SchemaError(f"unknown operation: {op!r}")
                tag = op[0]
                if tag == "insert":
                    if len(op) != 3 or not isinstance(op[1], str):
                        raise SchemaError(f"invalid insert op: {op!r}")
                    self._op_insert(op[1], op[2], undo, tdelta)
                elif tag == "update":
                    if len(op) != 4 or not isinstance(op[1], str):
                        raise SchemaError(f"invalid update op: {op!r}")
                    self._op_update(op[1], op[2], op[3], undo, tdelta)
                elif tag == "delete":
                    if len(op) != 3 or not isinstance(op[1], str):
                        raise SchemaError(f"invalid delete op: {op!r}")
                    self._op_delete(op[1], op[2], undo, tdelta)
                else:
                    raise SchemaError(f"unknown operation tag {tag!r}")
        except IVMError:
            self._rollback(undo)
            raise

        # commit: fold per-table net deltas (zero-net rows drop out)
        deltas_by_rel = {}
        for name, d in tdelta.items():
            d = Counter({r: c for r, c in d.items() if c != 0})
            if d:
                deltas_by_rel[name] = d

        notifications = []
        for vname in self.view_order:
            v = self.rels[vname]
            ins = [deltas_by_rel.get(s) for s in v.sources]
            if all(not d for d in ins):
                continue
            out_d = v.apply_deltas([d if d else Counter() for d in ins])
            if out_d:
                deltas_by_rel[vname] = out_d
                subs = self.subs.get(vname)
                if subs:
                    pairs = [(w, dict(zip(v.cols, r)))
                             for r, w in out_d.items() if w != 0]
                    if pairs:
                        notifications.append((vname, pairs, list(subs.values())))
        for vname, pairs, cbs in notifications:
            for cb in cbs:
                cb(vname, pairs)
        self.version += 1
        return self.version

    def _rollback(self, undo):
        for (kind, tname, pk_key, old, new) in reversed(undo):
            t = self.rels.get(tname)
            if t is None:
                continue
            if kind == "ins":
                t.rows.pop(pk_key, None)
                c = t.bag.get(new, 0) - 1
                if c <= 0:
                    t.bag.pop(new, None)
                else:
                    t.bag[new] = c
            elif kind == "del":
                t.rows[pk_key] = old
                t.bag[old] = t.bag.get(old, 0) + 1
            else:  # upd
                t.rows[pk_key] = old
                if new != old:
                    c = t.bag.get(new, 0) - 1
                    if c <= 0:
                        t.bag.pop(new, None)
                    else:
                        t.bag[new] = c
                    t.bag[old] = t.bag.get(old, 0) + 1

    def _get_table(self, name):
        t = self.rels.get(name)
        if not isinstance(t, _Table):
            raise SchemaError(f"unknown table {name!r}")
        return t

    def _op_insert(self, name, row, undo, tdelta):
        t = self._get_table(name)
        if not isinstance(row, dict):
            raise SchemaError("insert row must be a dict")
        for c in row:
            if c not in t.col_idx:
                raise SchemaError(f"unknown column {c!r} for table {name!r}")
        if t.primary_key not in row or row[t.primary_key] is None:
            raise ConstraintError(
                f"insert requires a present, non-None primary key {t.primary_key!r}")
        pk_key = vkey(row[t.primary_key])
        if pk_key in t.rows:
            raise ConstraintError(f"duplicate primary key on {name!r}")
        new = tuple(row.get(c) for c in t.cols)
        t.rows[pk_key] = new
        t.bag[new] = t.bag.get(new, 0) + 1
        tdelta.setdefault(name, Counter())[new] += 1
        undo.append(("ins", name, pk_key, None, new))

    def _op_update(self, name, pk, updates, undo, tdelta):
        t = self._get_table(name)
        if not isinstance(updates, dict):
            raise SchemaError("updates must be a dict")
        for c in updates:
            if c not in t.col_idx:
                raise SchemaError(f"unknown column {c!r} for table {name!r}")
        if t.primary_key in updates and vkey(updates[t.primary_key]) != vkey(pk):
            raise ConstraintError("cannot modify primary key via update")
        pk_key = vkey(pk)
        if pk_key not in t.rows:
            raise ConstraintError(f"primary key not found on {name!r}")
        old = t.rows[pk_key]
        new = tuple(updates[c] if c in updates else old[i]
                    for i, c in enumerate(t.cols))
        t.rows[pk_key] = new
        c = t.bag[old] - 1
        if c <= 0:
            t.bag.pop(old, None)
        else:
            t.bag[old] = c
        t.bag[new] = t.bag.get(new, 0) + 1
        d = tdelta.setdefault(name, Counter())
        d[old] -= 1
        d[new] += 1
        undo.append(("upd", name, pk_key, old, new))

    def _op_delete(self, name, pk, undo, tdelta):
        t = self._get_table(name)
        pk_key = vkey(pk)
        if pk_key not in t.rows:
            raise ConstraintError(f"primary key not found on {name!r}")
        old = t.rows.pop(pk_key)
        c = t.bag[old] - 1
        if c <= 0:
            t.bag.pop(old, None)
        else:
            t.bag[old] = c
        tdelta.setdefault(name, Counter())[old] -= 1
        undo.append(("del", name, pk_key, old, None))

    # ---------------- views ----------------

    def create_view(self, name, spec):
        if not isinstance(name, str) or not name:
            raise SchemaError("view name must be a non-empty string")
        if name in self.rels:
            raise SchemaError(f"table/view {name!r} already exists")
        if not isinstance(spec, dict) or "op" not in spec:
            raise SchemaError("spec must be a dict with an 'op' key")
        op = spec["op"]
        factory = {
            "filter": self._mk_filter,
            "project": self._mk_project,
            "distinct": self._mk_distinct,
            "join": self._mk_join,
            "aggregate": self._mk_aggregate,
            "union_all": self._mk_union_all,
            "recursive_union": self._mk_recursive_union,
            "window": self._mk_window,
            "top_k": self._mk_top_k,
        }.get(op)
        if factory is None:
            raise SchemaError(f"unknown operator {op!r}")
        view = factory(name, spec)
        view.eng = self
        view.spec = spec
        view.init_materialize()   # may consult self.eng.rels; do before wiring
        for s in view.sources:
            self.rels[s].dependents.add(name)
        self.rels[name] = view
        self.view_order.append(name)

    def drop_view(self, name):
        v = self.rels.get(name)
        if not isinstance(v, _View):
            raise SchemaError(f"unknown view {name!r}")
        if v.dependents:
            raise DependencyError(
                f"view {name!r} still used by {sorted(v.dependents)}")
        for s in v.sources:
            self.rels[s].dependents.discard(name)
        self.subs.pop(name, None)
        del self.rels[name]
        self.view_order.remove(name)

    def _get_rel(self, name):
        rel = self.rels.get(name)
        if rel is None:
            raise SchemaError(f"unknown source {name!r}")
        return rel

    def _validate_order_by(self, order_by, cols, what):
        if not isinstance(order_by, (list, tuple)) or not order_by:
            raise SchemaError(f"{what} requires a non-empty order_by list")
        idx_dirs = []
        seen = set()
        for item in order_by:
            if (not isinstance(item, tuple) or len(item) != 2
                    or not isinstance(item[0], str)):
                raise SchemaError(f"invalid order_by entry: {item!r}")
            col, direction = item
            if not isinstance(direction, str) or direction.upper() not in ("ASC", "DESC"):
                raise SchemaError(f"invalid order direction: {direction!r}")
            if col not in cols:
                raise SchemaError(f"unknown order_by column {col!r}")
            idx_dirs.append((cols.index(col), direction.upper() == "DESC"))
            seen.add(col)
        tie_idx = [i for i in range(len(cols)) if i not in seen]
        return idx_dirs, tie_idx

    # ---- operator factories ----

    def _mk_filter(self, name, spec):
        src = self._get_rel(spec.get("source"))
        where = spec.get("where", [])
        if not isinstance(where, (list, tuple)):
            raise SchemaError("where must be a list")
        v = _FilterView(name, src.cols, [src.name])
        v.preds = _compile_pred_list(where, src.col_idx, "filter")
        return v

    def _mk_project(self, name, spec):
        src = self._get_rel(spec.get("source"))
        columns = spec.get("columns")
        if not isinstance(columns, dict) or not columns:
            raise SchemaError("project columns must be a non-empty dict")
        allowed = set(src.cols)
        exprs = [_validate_expr(e, allowed) for e in columns.values()]
        v = _ProjectView(name, list(columns.keys()), [src.name])
        v.exprs = exprs
        v.src_col_idx = src.col_idx
        return v

    def _mk_distinct(self, name, spec):
        src = self._get_rel(spec.get("source"))
        return _DistinctView(name, src.cols, [src.name])

    def _mk_join(self, name, spec):
        L = self._get_rel(spec.get("left"))
        R = self._get_rel(spec.get("right"))
        on = spec.get("on")
        if not isinstance(on, (list, tuple)) or not on:
            raise SchemaError("join 'on' must be a non-empty list")
        how = spec.get("how", "inner")
        if how not in ("inner", "left", "semi", "anti"):
            raise SchemaError(f"unknown join how {how!r}")
        lp = spec.get("left_prefix", "")
        rp = spec.get("right_prefix", "")
        if not isinstance(lp, str) or not isinstance(rp, str):
            raise SchemaError("join prefixes must be strings")
        lkey_idx, rkey_idx = [], []
        for pair in on:
            if not isinstance(pair, tuple) or len(pair) != 2:
                raise SchemaError(f"invalid on pair: {pair!r}")
            lc, rc = pair
            if not isinstance(lc, str) or lc not in L.col_idx:
                raise SchemaError(f"unknown left column {lc!r}")
            if not isinstance(rc, str) or rc not in R.col_idx:
                raise SchemaError(f"unknown right column {rc!r}")
            lkey_idx.append(L.col_idx[lc])
            rkey_idx.append(R.col_idx[rc])
        if how in ("semi", "anti"):
            cols = [lp + c for c in L.cols]
        else:
            cols = [lp + c for c in L.cols] + [rp + c for c in R.cols]
        if len(set(cols)) != len(cols):
            raise SchemaError("column name collision in join")
        v = _JoinView(name, cols, [L.name, R.name])
        v.how = how
        v.lkey_idx = lkey_idx
        v.rkey_idx = rkey_idx
        v.nullpad = (None,) * len(R.cols)
        return v

    def _mk_aggregate(self, name, spec):
        src = self._get_rel(spec.get("source"))
        group_by = spec.get("group_by", [])
        if not isinstance(group_by, (list, tuple)):
            raise SchemaError("group_by must be a list")
        for c in group_by:
            if not isinstance(c, str) or c not in src.col_idx:
                raise SchemaError(f"unknown group_by column {c!r}")
        aggs = spec.get("aggs")
        if not isinstance(aggs, dict) or not aggs:
            raise SchemaError("aggs must be a non-empty dict")
        agg_defs = []
        for out_col, a in aggs.items():
            if not isinstance(out_col, str):
                raise SchemaError(f"invalid aggregate output name {out_col!r}")
            if not isinstance(a, tuple) or len(a) != 2:
                raise SchemaError(f"invalid aggregate spec: {a!r}")
            func, col = a
            if not isinstance(func, str) or func.upper() not in _AggView._FUNCS:
                raise SchemaError(f"unknown aggregate function {func!r}")
            func = func.upper()
            if func == "COUNT" and col == "*":
                val = None
                star = True
            else:
                star = False
                if not isinstance(col, str) or col not in src.col_idx:
                    raise SchemaError(f"unknown aggregate column {col!r}")
                val = src.col_idx[col]
            agg_defs.append((func, val, star))
        cols = list(group_by) + list(aggs.keys())
        if len(set(cols)) != len(cols):
            raise SchemaError("duplicate names in aggregate output")
        having_spec = spec.get("having") or []
        if not isinstance(having_spec, (list, tuple)):
            raise SchemaError("having must be a list")
        v = _AggView(name, cols, [src.name])
        v.group_idx = [src.col_idx[c] for c in group_by]
        v.global_agg = not group_by
        v.agg_defs = [(f, val) for (f, val, _s) in agg_defs]
        v.val_idx = [val for (_f, val, _s) in agg_defs]
        v.star = [s for (_f, _val, s) in agg_defs]
        v.having = _compile_pred_list(having_spec, {c: i for i, c in enumerate(cols)}, "having")
        return v

    def _mk_union_all(self, name, spec):
        sources = spec.get("sources")
        if not isinstance(sources, (list, tuple)) or len(sources) < 2:
            raise SchemaError("union_all requires >= 2 sources")
        cols = None
        for s in sources:
            src = self._get_rel(s)
            if cols is None:
                cols = list(src.cols)
            elif src.cols != cols:
                raise SchemaError("union_all sources must have identical schemas")
        return _UnionAllView(name, cols, list(sources))

    def _mk_recursive_union(self, name, spec):
        base = self._get_rel(spec.get("base"))
        step = self._get_rel(spec.get("step_right"))
        on = spec.get("on")
        if not isinstance(on, (list, tuple)) or not on:
            raise SchemaError("recursive_union 'on' must be a non-empty list")
        match_idx = []
        for pair in on:
            if not isinstance(pair, tuple) or len(pair) != 2:
                raise SchemaError(f"invalid on pair: {pair!r}")
            rc, sc = pair
            if not isinstance(rc, str) or rc not in base.col_idx:
                raise SchemaError(f"unknown base column {rc!r}")
            if not isinstance(sc, str) or sc not in step.col_idx:
                raise SchemaError(f"unknown step column {sc!r}")
            match_idx.append((base.col_idx[rc], step.col_idx[sc]))
        project = spec.get("project")
        if not isinstance(project, dict) or not project:
            raise SchemaError("recursive_union project must be a non-empty dict")
        if list(project.keys()) != list(base.cols):
            raise SchemaError(
                "recursive_union project keys must exactly match base columns in order")
        rp = spec.get("rec_prefix", "rec_")
        sp = spec.get("step_prefix", "step_")
        if not isinstance(rp, str) or not isinstance(sp, str):
            raise SchemaError("prefixes must be strings")
        merged = [rp + c for c in base.cols] + [sp + c for c in step.cols]
        if len(set(merged)) != len(merged):
            raise SchemaError("rec_prefix/step_prefix cause column collision")
        union_idx = {c: i for i, c in enumerate(merged)}
        exprs = [_validate_expr(e, set(merged)) for e in project.values()]
        max_it = spec.get("max_iterations", 1000)
        if not isinstance(max_it, int) or max_it <= 0:
            raise SchemaError("max_iterations must be a positive int")
        v = _RecUnionView(name, base.cols, [base.name, step.name])
        v.base = base.name
        v.step = step.name
        v.match_idx = match_idx
        v.exprs = exprs
        v.nrec = len(base.cols)
        v.union_idx = union_idx
        v.max_it = max_it
        return v

    def _mk_window(self, name, spec):
        src = self._get_rel(spec.get("source"))
        partition_by = spec.get("partition_by", [])
        if not isinstance(partition_by, (list, tuple)):
            raise SchemaError("partition_by must be a list")
        for c in partition_by:
            if not isinstance(c, str) or c not in src.col_idx:
                raise SchemaError(f"unknown partition_by column {c!r}")
        idx_dirs, tie_idx = self._validate_order_by(spec.get("order_by"), src.cols, "window")
        windows = spec.get("windows")
        if not isinstance(windows, dict) or not windows:
            raise SchemaError("windows must be a non-empty dict")
        win_specs = []
        for out_col, w in windows.items():
            if not isinstance(out_col, str):
                raise SchemaError(f"invalid window output name {out_col!r}")
            if not isinstance(w, tuple) or len(w) != 2:
                raise SchemaError(f"invalid window spec: {w!r}")
            func, col = w
            if not isinstance(func, str) or func.upper() not in _WINDOW_FUNCS:
                raise SchemaError(f"unknown window function {func!r}")
            func = func.upper()
            if func in ("ROW_NUMBER", "RANK", "DENSE_RANK"):
                j = None
            else:
                if not isinstance(col, str) or col not in src.col_idx:
                    raise SchemaError(f"unknown window column {col!r}")
                j = src.col_idx[col]
            win_specs.append((func, j))
        cols = list(src.cols) + list(windows.keys())
        if len(set(cols)) != len(cols):
            raise SchemaError("column name collision in window output")
        v = _WindowView(name, cols, [src.name])
        v.part_idx = [src.col_idx[c] for c in partition_by]
        v.idx_dirs = idx_dirs
        v.tie_idx = tie_idx
        v.win_specs = win_specs
        return v

    def _mk_top_k(self, name, spec):
        src = self._get_rel(spec.get("source"))
        partition_by = spec.get("partition_by", [])
        if not isinstance(partition_by, (list, tuple)):
            raise SchemaError("partition_by must be a list")
        for c in partition_by:
            if not isinstance(c, str) or c not in src.col_idx:
                raise SchemaError(f"unknown partition_by column {c!r}")
        k = spec.get("k")
        if not isinstance(k, int) or isinstance(k, bool) or k < 0:
            raise SchemaError("k must be an int >= 0")
        idx_dirs, tie_idx = self._validate_order_by(spec.get("order_by"), src.cols, "top_k")
        v = _TopKView(name, src.cols, [src.name])
        v.k = k
        v.part_idx = [src.col_idx[c] for c in partition_by]
        v.idx_dirs = idx_dirs
        v.tie_idx = tie_idx
        return v

    # ---------------- query / subscribe ----------------

    def query_view(self, name, order_by=None, limit=None):
        v = self.rels.get(name)
        if not isinstance(v, _View):
            raise SchemaError(f"unknown view {name!r}")
        if limit is not None:
            if not isinstance(limit, int) or isinstance(limit, bool) or limit < 0:
                raise SchemaError("limit must be a non-negative int")
        rows = []
        for r, c in v.bag.items():
            rows.extend([r] * c)
        if order_by:
            idx_dirs, tie_idx = self._validate_order_by(order_by, v.cols, "query_view")
            rows.sort(key=lambda r: _order_key(r, idx_dirs, tie_idx))
        if limit is not None:
            rows = rows[:limit]
        return [dict(zip(v.cols, r)) for r in rows]

    def subscribe(self, view_name, callback):
        v = self.rels.get(view_name)
        if not isinstance(v, _View):
            raise SchemaError(f"unknown view {view_name!r}")
        self._next_sub += 1
        sid = self._next_sub
        self.subs.setdefault(view_name, {})[sid] = callback
        return sid

    def unsubscribe(self, sub_id):
        for subs in self.subs.values():
            if sub_id in subs:
                del subs[sub_id]
                return
        raise KeyError(f"unknown subscription {sub_id!r}")


_WINDOW_FUNCS = frozenset(["ROW_NUMBER", "RANK", "DENSE_RANK",
                           "RUNNING_SUM", "LAG", "LEAD"])
