import random, time, unittest
from collections import Counter
from functools import cmp_to_key
from ivm_engine import IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError

# ---------- oracle helpers ----------
def canon(v):
    if v is None: return ("N",)
    if isinstance(v, bool): return ("B", v)
    if isinstance(v, (int, float)): return ("Num", v)
    if isinstance(v, str): return ("S", v)
    return ("O", type(v).__name__, v)

def sig_of(row, cols):
    return tuple(canon(row[c]) for c in cols)

def tseq(a, b):
    if a is None or b is None: return a is None and b is None
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)): return a == b
    return type(a) == type(b) and a == b

def pred_eval(v, op, val):
    if op == "IS NULL": return v is None
    if op == "IS NOT NULL": return v is not None
    if v is None or val is None: return False
    if op == "=": return tseq(v, val)
    if op == "!=": return not tseq(v, val)
    if op == "IN": return any(tseq(v, x) for x in val)
    # comparisons numeric/str/bool only
    if isinstance(v, bool) and isinstance(val, bool): c = (v > val) - (v < val)
    elif isinstance(v, (int, float)) and not isinstance(v, bool) and isinstance(val, (int, float)) and not isinstance(val, bool): c = (v > val) - (v < val)
    elif isinstance(v, str) and isinstance(val, str): c = (v > val) - (v < val)
    else: return False
    return {"<": c < 0, "<=": c <= 0, ">": c > 0, ">=": c >= 0}[op]

def expr_eval(e, lookup):
    if isinstance(e, str): return lookup(e)
    op = e[0]
    if op == "col": return lookup(e[1])
    if op == "lit": return e[1]
    if op == "coalesce":
        for sub in e[1:]:
            v = expr_eval(sub, lookup)
            if v is not None: return v
        return None
    a = expr_eval(e[1], lookup); b = expr_eval(e[2], lookup)
    if a is None or b is None: return None
    if not (isinstance(a, (int, float)) and not isinstance(a, bool) and isinstance(b, (int, float)) and not isinstance(b, bool)): return None
    if op == "add": return a + b
    if op == "sub": return a - b
    if op == "mul": return a * b
    if op == "div": return None if b == 0 else a / b
    raise AssertionError(op)

def cmp_vals(a, b):
    if a is None or b is None: return None
    if isinstance(a, bool) and isinstance(b, bool): return (a > b) - (a < b)
    if isinstance(a, (int, float)) and not isinstance(a, bool) and isinstance(b, (int, float)) and not isinstance(b, bool): return (a > b) - (a < b)
    if isinstance(a, str) and isinstance(b, str): return (a > b) - (b < a) if False else (a > b) - (a < b)
    return None

def make_cmp(cols, order_by):
    order_idx = [(cols.index(c), d.upper()) for c, d in order_by]
    rem = [i for i, c in enumerate(cols) if c not in [x for x, _ in order_by]]
    def cmp(r1, r2):
        for idx, d in order_idx:
            a, b = r1[idx], r2[idx]
            if a is None and b is None: continue
            if a is None: return 1 if d == "ASC" else -1
            if b is None: return -1 if d == "ASC" else 1
            if tseq(a, b): continue
            c = cmp_vals(a, b)
            if c is None:
                c = -1 if type(a).__name__ < type(b).__name__ else 1
            return c if d == "ASC" else -c
        for idx in rem:
            a, b = r1[idx], r2[idx]
            if a is None and b is None: continue
            if a is None: return 1
            if b is None: return -1
            if tseq(a, b): continue
            c = cmp_vals(a, b)
            return c if c is not None else (-1 if repr(a) < repr(b) else 1)
        return 0
    return cmp

class Oracle:
    def __init__(self, tables, views):
        # tables: name -> (cols, pk, {pk: rowdict})
        # views: name -> spec
        self.tables = tables
        self.views = views
        self._cols_cache = {}
    def columns(self, name):
        if name in self._cols_cache: return self._cols_cache[name]
        if name in self.tables:
            cols = list(self.tables[name][0]); self._cols_cache[name] = cols; return cols
        spec = self.views[name]; op = spec["op"]
        if op in ("filter", "distinct", "top_k"):
            cols = self.columns(spec["source"])
        elif op == "project": cols = list(spec["columns"].keys())
        elif op == "join":
            lc, rc = self.columns(spec["left"]), self.columns(spec["right"])
            lp, rp = spec.get("left_prefix", ""), spec.get("right_prefix", "")
            cols = [lp+c for c in lc] if spec.get("how", "inner") in ("semi", "anti") else [lp+c for c in lc] + [rp+c for c in rc]
        elif op == "aggregate": cols = list(spec["group_by"]) + list(spec["aggs"].keys())
        elif op == "union_all": cols = self.columns(spec["sources"][0])
        elif op == "recursive_union": cols = self.columns(spec["base"])
        elif op == "window": cols = self.columns(spec["source"]) + list(spec["windows"].keys())
        else: raise AssertionError(op)
        self._cols_cache[name] = cols
        return cols
    def rows(self, name):
        if name in self.tables:
            return [dict(r) for r in self.tables[name][2].values()]
        spec = self.views[name]; op = spec["op"]
        if op == "filter":
            return [r for r in self.rows(spec["source"]) if all(pred_eval(r[c], o, v) for c, o, v in spec["where"])]
        if op == "project":
            src_cols = self.columns(spec["source"])
            out = []
            for r in self.rows(spec["source"]):
                out.append({k: expr_eval(e, lambda n, r=r: r[n]) for k, e in spec["columns"].items()})
            return out
        if op == "distinct":
            cols = self.columns(spec["source"]); seen = set(); out = []
            for r in self.rows(spec["source"]):
                s = sig_of(r, cols)
                if s not in seen: seen.add(s); out.append(dict(r))
            return out
        if op == "join":
            lc, rc = self.columns(spec["left"]), self.columns(spec["right"])
            lp, rp = spec.get("left_prefix", ""), spec.get("right_prefix", "")
            how = spec.get("how", "inner")
            out = []
            for l in self.rows(spec["left"]):
                matches = []
                for r in self.rows(spec["right"]):
                    if all(l[lc_] is not None and r[rc_] is not None and tseq(l[lc_], r[rc_]) for lc_, rc_ in spec["on"]):
                        matches.append(r)
                if how == "inner":
                    for r in matches:
                        d = {lp+c: l[c] for c in lc}; d.update({rp+c: r[c] for c in rc}); out.append(d)
                elif how == "left":
                    if matches:
                        for r in matches:
                            d = {lp+c: l[c] for c in lc}; d.update({rp+c: r[c] for c in rc}); out.append(d)
                    else:
                        d = {lp+c: l[c] for c in lc}; d.update({rp+c: None for c in rc}); out.append(d)
                elif how == "semi":
                    if matches: out.append({lp+c: l[c] for c in lc})
                elif how == "anti":
                    if not matches: out.append({lp+c: l[c] for c in lc})
            return out
        if op == "aggregate":
            gb = spec["group_by"]; groups = {}
            for r in self.rows(spec["source"]):
                key = tuple(canon(r[c]) for c in gb)
                groups.setdefault(key, []).append(r)
            if not gb and () not in groups: groups[()] = []
            out = []
            for key, grows in groups.items():
                if gb and not grows: continue
                d = {}
                # rep group values from first row (or None if global)
                for c in gb: d[c] = grows[0][c] if grows else None
                for out_col, (func, col) in spec["aggs"].items():
                    f = func.upper()
                    if f == "COUNT" and col == "*": d[out_col] = len(grows)
                    elif f == "COUNT": d[out_col] = sum(1 for r in grows if r[col] is not None)
                    elif f == "SUM":
                        vals = [r[col] for r in grows if r[col] is not None]
                        d[out_col] = sum(vals) if vals else None
                    elif f == "AVG":
                        vals = [r[col] for r in grows if r[col] is not None]
                        d[out_col] = (sum(vals)/len(vals)) if vals else None
                    elif f == "MIN":
                        vals = [r[col] for r in grows if r[col] is not None]
                        d[out_col] = min(vals) if vals else None
                    elif f == "MAX":
                        vals = [r[col] for r in grows if r[col] is not None]
                        d[out_col] = max(vals) if vals else None
                if spec.get("having"):
                    if not all(pred_eval(d[c], o, v) for c, o, v in spec["having"]): continue
                out.append(d)
            return out
        if op == "union_all":
            out = []
            for s in spec["sources"]: out.extend(self.rows(s))
            return out
        if op == "recursive_union":
            base_cols = self.columns(spec["base"]); step_cols = self.columns(spec["step_right"])
            rp_, sp_ = spec.get("rec_prefix", "rec_"), spec.get("step_prefix", "step_")
            def distinct(rows, cols):
                seen = {}
                for r in rows:
                    s = sig_of(r, cols)
                    if s not in seen: seen[s] = r
                return list(seen.values())
            base = distinct(self.rows(spec["base"]), base_cols)
            steps = distinct(self.rows(spec["step_right"]), step_cols)
            result = {}
            for r in base: result[sig_of(r, base_cols)] = r
            changed = True
            while changed:
                changed = False
                for r in list(result.values()):
                    for s in steps:
                        if all(r[rc] is not None and s[sc] is not None and tseq(r[rc], s[sc]) for rc, sc in spec["on"]):
                            lookup_map = {rp_+c: r[c] for c in base_cols}; lookup_map.update({sp_+c: s[c] for c in step_cols})
                            nr = {k: expr_eval(e, lambda n, m=lookup_map: m[n]) for k, e in spec["project"].items()}
                            ss = sig_of(nr, base_cols)
                            if ss not in result: result[ss] = nr; changed = True
            return list(result.values())
        if op == "window":
            src_cols = self.columns(spec["source"])
            parts = {}
            for r in self.rows(spec["source"]):
                parts.setdefault(tuple(canon(r[c]) for c in spec["partition_by"]), []).append(r)
            out = []
            for grows in parts.values():
                tuples = [tuple(r[c] for c in src_cols) for r in grows]
                tuples.sort(key=cmp_to_key(make_cmp(src_cols, spec["order_by"])))
                order_idx = [src_cols.index(c) for c, _ in spec["order_by"]]
                prev_key = None; rank = 0; dense = 0
                running = {}
                for i, tup in enumerate(tuples):
                    ok_ = tuple(canon(tup[j]) for j in order_idx)
                    if i == 0 or ok_ != prev_key: rank = i+1; dense += 1
                    prev_key = ok_
                    d = {c: tup[src_cols.index(c)] for c in src_cols}
                    for out_col, (func, col) in spec["windows"].items():
                        f = func.upper()
                        if f == "ROW_NUMBER": d[out_col] = i+1
                        elif f == "RANK": d[out_col] = rank
                        elif f == "DENSE_RANK": d[out_col] = dense
                        elif f == "RUNNING_SUM":
                            st = running.setdefault(out_col, [0, False])
                            if tup[src_cols.index(col)] is not None: st[0] += tup[src_cols.index(col)]; st[1] = True
                            d[out_col] = st[0] if st[1] else None
                        elif f == "LAG": d[out_col] = tuples[i-1][src_cols.index(col)] if i else None
                        elif f == "LEAD": d[out_col] = tuples[i+1][src_cols.index(col)] if i+1 < len(tuples) else None
                    out.append(d)
            return out
        if op == "top_k":
            src_cols = self.columns(spec["source"])
            parts = {}
            for r in self.rows(spec["source"]):
                parts.setdefault(tuple(canon(r[c]) for c in spec["partition_by"]), []).append(r)
            out = []
            for grows in parts.values():
                tuples = [tuple(r[c] for c in src_cols) for r in grows]
                tuples.sort(key=cmp_to_key(make_cmp(src_cols, spec["order_by"])))
                for tup in tuples[:spec["k"]]:
                    out.append({c: tup[src_cols.index(c)] for c in src_cols})
            return out
        raise AssertionError(op)

def assert_bag_equal(tc, engine_rows, oracle_rows, cols):
    tc.assertEqual(Counter(sig_of(r, cols) for r in engine_rows), Counter(sig_of(r, cols) for r in oracle_rows))

class TestBasics(unittest.TestCase):
    def test_create_and_version_and_empty_batch(self):
        e = IVMEngine(); e.create_table("t", ["id", "x"], "id")
        self.assertEqual(e.table_columns("t"), ["id", "x"])
        self.assertEqual(e.apply_batch([]), 1)
        self.assertEqual(e.apply_batch([("insert", "t", {"id": 1, "x": 5})]), 2)
        with self.assertRaises(SchemaError): e.create_table("t", ["id"], "id")
        with self.assertRaises(SchemaError): e.create_table("", ["id"], "id")
        with self.assertRaises(SchemaError): e.create_table("u", [], "id")
        with self.assertRaises(SchemaError): e.create_table("u", ["id", "id"], "id")
        with self.assertRaises(SchemaError): e.create_table("u", ["id"], "nope")
        with self.assertRaises(SchemaError): e.table_columns("nope")
        with self.assertRaises(SchemaError): e.view_columns("nope")

    def test_insert_defaults_and_constraints(self):
        e = IVMEngine(); e.create_table("t", ["id", "x", "y"], "id")
        e.apply_batch([("insert", "t", {"id": 1})])
        e.create_view("v", {"op": "project", "source": "t", "columns": {"x": "x", "y": "y"}})
        self.assertEqual(e.query_view("v"), [{"x": None, "y": None}])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert", "t", {"x": 1})])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert", "t", {"id": None})])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert", "t", {"id": 1})])
        with self.assertRaises(SchemaError): e.apply_batch([("insert", "t", {"id": 2, "zz": 1})])
        with self.assertRaises(SchemaError): e.apply_batch([("frobnicate", "t", 1)])
        with self.assertRaises(SchemaError): e.apply_batch([("insert", "nope", {"id": 3})])

    def test_update_delete_and_atomicity(self):
        e = IVMEngine(); e.create_table("t", ["id", "x"], "id")
        events = []
        e.apply_batch([("insert", "t", {"id": 1, "x": 1})])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">", 0)]})
        e.subscribe("f", lambda n, d: events.append((n, d)))
        with self.assertRaises(ConstraintError): e.apply_batch([("update", "t", 1, {"id": 2})])
        with self.assertRaises(ConstraintError): e.apply_batch([("update", "t", 99, {"x": 2})])
        with self.assertRaises(ConstraintError): e.apply_batch([("delete", "t", 99)])
        with self.assertRaises(SchemaError): e.apply_batch([("update", "t", 1, {"zz": 1})])
        self.assertEqual(events, [])
        # failed batch with valid first op must roll back fully, version unchanged
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert", "t", {"id": 2, "x": 2}), ("insert", "t", {"id": 2, "x": 3})])
        self.assertEqual(e.query_view("f"), [{"id": 1, "x": 1}])
        self.assertEqual(e.apply_batch([("insert", "t", {"id": 2, "x": 2})]), 2)  # only 1 prior committed batch
        # insert+update+delete same PK in one batch = zero net, no notification
        events.clear()
        e.apply_batch([("insert", "t", {"id": 3, "x": 3}), ("update", "t", 3, {"x": 4}), ("delete", "t", 3)])
        self.assertEqual(events, [])

    def test_defensive_copying(self):
        e = IVMEngine(); e.create_table("t", ["id", "x"], "id")
        row = {"id": 1, "x": 10}
        e.apply_batch([("insert", "t", row)])
        row["x"] = 999
        e.create_view("v", {"op": "project", "source": "t", "columns": {"x": "x"}})
        self.assertEqual(e.query_view("v"), [{"x": 10}])
        got = e.query_view("v"); got[0]["x"] = 123
        self.assertEqual(e.query_view("v"), [{"x": 10}])

class TestOperators(unittest.TestCase):
    def test_filter_null_semantics(self):
        e = IVMEngine(); e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": None}), ("insert", "t", {"id": 2, "x": 1}), ("insert", "t", {"id": 3, "x": 2})])
        for op, val, exp_ids in [("=", 1, [2]), ("!=", 1, [3]), ("<", 2, [2]), ("IN", [1, 2], [2, 3]),
                                 ("IS NULL", None, [1]), ("IS NOT NULL", None, [2, 3]), ("=", None, [])]:
            e.create_view(f"v_{op}_{len(exp_ids)}_{val}", {"op": "filter", "source": "t", "where": [("x", op, val)]})
            self.assertEqual(sorted(r["id"] for r in e.query_view(f"v_{op}_{len(exp_ids)}_{val}")), exp_ids)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "filter", "source": "t", "where": [("x", "~~", 1)]})
        with self.assertRaises(SchemaError):
            e.create_view("bad2", {"op": "filter", "source": "t", "where": [("x", "IN", 5)]})

    def test_project_arithmetic(self):
        e = IVMEngine(); e.create_table("t", ["id", "x", "y"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": 10, "y": 0}), ("insert", "t", {"id": 2, "x": None, "y": 2})])
        e.create_view("p", {"op": "project", "source": "t", "columns": {
            "add": ("add", ("col", "x"), ("lit", 1)), "div": ("div", ("col", "x"), ("col", "y")),
            "coal": ("coalesce", ("col", "x"), ("lit", 99)), "mul": ("mul", ("col", "x"), ("col", "y"))}})
        rows = sorted(e.query_view("p"), key=lambda r: r["add"] or 0)
        self.assertIn({"add": 11, "div": None, "coal": 10, "mul": 0}, rows)
        self.assertIn({"add": None, "div": None, "coal": 99, "mul": None}, rows)

    def test_distinct_multiplicity(self):
        e = IVMEngine(); e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i % 3}) for i in range(6)])
        e.create_view("d", {"op": "distinct", "source": "t"})
        # distinct on full row: all distinct ids, so 6
        self.assertEqual(len(e.query_view("d")), 6)
        e.create_view("px", {"op": "project", "source": "t", "columns": {"x": "x"}})
        e.create_view("dx", {"op": "distinct", "source": "px"})
        self.assertEqual(len(e.query_view("dx")), 3)
        e.apply_batch([("delete", "t", 0), ("delete", "t", 3)])  # both x=0
        self.assertEqual(len(e.query_view("dx")), 2)

    def test_aggregate_empty_global_and_extremes(self):
        e = IVMEngine(); e.create_table("t", ["id", "x", "g"], "id")
        e.create_view("g0", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {"cnt": ("COUNT", "*"), "s": ("SUM", "x"), "mn": ("MIN", "x"), "mx": ("MAX", "x"), "av": ("AVG", "x"), "cx": ("COUNT", "x")}})
        self.assertEqual(e.query_view("g0"), [{"cnt": 0, "s": None, "mn": None, "mx": None, "av": None, "cx": 0}])
        e.apply_batch([("insert", "t", {"id": i, "x": i, "g": "a"}) for i in range(10)])
        self.assertEqual(e.query_view("g0"), [{"cnt": 10, "s": 45, "mn": 0, "mx": 9, "av": 4.5, "cx": 10}])
        e.apply_batch([("delete", "t", 0)])  # min extreme
        self.assertEqual(e.query_view("g0")[0]["mn"], 1)
        e.apply_batch([("delete", "t", 9)])  # max extreme
        self.assertEqual(e.query_view("g0")[0]["mx"], 8)
        e.create_view("by_g", {"op": "aggregate", "source": "t", "group_by": ["g"], "aggs": {"cnt": ("COUNT", "*")}, "having": [("cnt", ">=", 3)]})
        self.assertEqual(len(e.query_view("by_g")), 1)
        for i in range(1, 9): e.apply_batch([("delete", "t", i)])
        self.assertEqual(e.query_view("by_g"), [])
        self.assertEqual(e.query_view("g0"), [{"cnt": 0, "s": None, "mn": None, "mx": None, "av": None, "cx": 0}])

    def test_joins(self):
        e = IVMEngine()
        e.create_table("a", ["id", "k", "v"], "id"); e.create_table("b", ["id", "k", "w"], "id")
        e.apply_batch([("insert", "a", {"id": 1, "k": 1, "v": 10}), ("insert", "a", {"id": 2, "k": None, "v": 20}), ("insert", "a", {"id": 3, "k": 2, "v": 30})])
        e.apply_batch([("insert", "b", {"id": 1, "k": 1, "w": 100}), ("insert", "b", {"id": 2, "k": 1, "w": 101})])
        for how in ("inner", "left", "semi", "anti"):
            e.create_view(how, {"op": "join", "left": "a", "right": "b", "on": [("k", "k")], "how": how, "left_prefix": "l_", "right_prefix": "r_"})
        self.assertEqual(len(e.query_view("inner")), 2)
        self.assertEqual(len(e.query_view("left")), 4)  # 2 matched + 2 padded
        self.assertEqual(len(e.query_view("semi")), 1)
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("anti")), [2, 3])  # None key anti-emitted
        # both sides in one batch: delete b and insert new matching
        e.apply_batch([("delete", "b", 1), ("delete", "b", 2), ("insert", "b", {"id": 3, "k": 2, "w": 200})])
        self.assertEqual(len(e.query_view("inner")), 1)
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("semi")), [3])
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("anti")), [1, 2])
        with self.assertRaises(SchemaError):
            e.create_view("nocoll", {"op": "join", "left": "a", "right": "b", "on": [("k", "k")]})  # id/k collision

    def test_self_join(self):
        e = IVMEngine(); e.create_table("emp", ["id", "mgr", "name"], "id")
        e.apply_batch([("insert", "emp", {"id": 1, "mgr": None, "name": "boss"}), ("insert", "emp", {"id": 2, "mgr": 1, "name": "a"}), ("insert", "emp", {"id": 3, "mgr": 1, "name": "b"})])
        e.create_view("sj", {"op": "join", "left": "emp", "right": "emp", "on": [("id", "mgr")], "left_prefix": "e_", "right_prefix": "m_"})
        self.assertEqual(len(e.query_view("sj")), 2)
        e.apply_batch([("delete", "emp", 1)])
        self.assertEqual(e.query_view("sj"), [])

    def test_union_all(self):
        e = IVMEngine(); e.create_table("a", ["id", "x"], "id"); e.create_table("b", ["id", "x"], "id")
        e.apply_batch([("insert", "a", {"id": 1, "x": 1}), ("insert", "b", {"id": 1, "x": 1})])
        e.create_view("u", {"op": "union_all", "sources": ["a", "b"]})
        self.assertEqual(len(e.query_view("u")), 2)
        e.create_table("c", ["id", "y"], "id")
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op": "union_all", "sources": ["a", "c"]})

    def test_window(self):
        e = IVMEngine(); e.create_table("t", ["id", "g", "v"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "g": "a", "v": 10}), ("insert", "t", {"id": 2, "g": "a", "v": 20}), ("insert", "t", {"id": 3, "g": "a", "v": 20}), ("insert", "t", {"id": 4, "g": "a", "v": 5}), ("insert", "t", {"id": 5, "g": None, "v": 7})])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["g"], "order_by": [("v", "DESC")],
                            "windows": {"rn": ("ROW_NUMBER", None), "rk": ("RANK", None), "dr": ("DENSE_RANK", None), "rs": ("RUNNING_SUM", "v"), "lag": ("LAG", "v"), "lead": ("LEAD", "v")}})
        rows = e.query_view("w", order_by=[("g", "ASC"), ("rn", "ASC")])
        a_rows = [r for r in rows if r["g"] == "a"]
        self.assertEqual([(r["id"], r["rn"], r["rk"], r["dr"], r["rs"], r["lag"], r["lead"]) for r in a_rows],
                         [(2, 1, 1, 1, 20, None, 20), (3, 2, 1, 1, 40, 20, 10), (1, 3, 3, 2, 50, 20, 5), (4, 4, 4, 3, 55, 10, None)])
        self.assertEqual([r for r in rows if r["g"] is None][0]["rn"], 1)

    def test_top_k_promotion(self):
        e = IVMEngine(); e.create_table("t", ["id", "v"], "id")
        e.apply_batch([("insert", "t", {"id": i, "v": i}) for i in range(30)])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("v", "DESC")], "k": 3})
        self.assertEqual([r["id"] for r in e.query_view("tk", order_by=[("v", "DESC")])], [29, 28, 27])
        e.apply_batch([("delete", "t", 29)])  # delete #1 -> #4 (26) promoted
        self.assertEqual([r["id"] for r in e.query_view("tk", order_by=[("v", "DESC")])], [28, 27, 26])
        e.create_view("tk0", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("v", "DESC")], "k": 0})
        self.assertEqual(e.query_view("tk0"), [])
        with self.assertRaises(SchemaError):
            e.create_view("badk", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("v", "DESC")], "k": -1})

    def test_bool_vs_int(self):
        e = IVMEngine(); e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": 1, "x": True}), ("insert", "t", {"id": 2, "x": 1}), ("insert", "t", {"id": 3, "x": 1.0})])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", "=", 1)]})
        self.assertEqual(sorted(r["id"] for r in e.query_view("f")), [2, 3])  # True != 1, 1 == 1.0

class TestRecursive(unittest.TestCase):
    def _setup(self):
        e = IVMEngine()
        e.create_table("base", ["node"], "node"); e.create_table("edges", ["eid", "from", "to"], "eid")
        e.create_view("reach", {"op": "recursive_union", "base": "base", "step_right": "edges", "on": [("node", "from")],
                                "project": {"node": ("col", "step_to")}})
        return e
    def test_cycle_self_supporting_deletion(self):
        e = self._setup()
        e.apply_batch([("insert", "base", {"node": "A"}), ("insert", "edges", {"eid": 1, "from": "A", "to": "B"}), ("insert", "edges", {"eid": 2, "from": "B", "to": "A"})])
        self.assertEqual(sorted(r["node"] for r in e.query_view("reach")), ["A", "B"])
        e.apply_batch([("delete", "base", "A")])  # cycle self-support must retract both
        self.assertEqual(e.query_view("reach"), [])
    def test_alternate_path(self):
        e = self._setup()
        e.apply_batch([("insert", "base", {"node": "A"}),
                       ("insert", "edges", {"eid": 1, "from": "A", "to": "B"}),
                       ("insert", "edges", {"eid": 2, "from": "A", "to": "C"}),
                       ("insert", "edges", {"eid": 3, "from": "C", "to": "B"})])
        self.assertEqual(sorted(r["node"] for r in e.query_view("reach")), ["A", "B", "C"])
        e.apply_batch([("delete", "edges", 1)])  # B still via C
        self.assertEqual(sorted(r["node"] for r in e.query_view("reach")), ["A", "B", "C"])
        e.apply_batch([("delete", "edges", 2)])  # C gone, B gone
        self.assertEqual([r["node"] for r in e.query_view("reach")], ["A"])
    def test_edge_insert_deletes_and_reinsert(self):
        e = self._setup()
        e.apply_batch([("insert", "base", {"node": "A"}), ("insert", "edges", {"eid": 1, "from": "A", "to": "B"})])
        self.assertEqual(sorted(r["node"] for r in e.query_view("reach")), ["A", "B"])
        e.apply_batch([("insert", "edges", {"eid": 2, "from": "B", "to": "C"})])
        self.assertEqual(sorted(r["node"] for r in e.query_view("reach")), ["A", "B", "C"])
        e.apply_batch([("delete", "edges", 1)])
        self.assertEqual([r["node"] for r in e.query_view("reach")], ["A"])

class TestSubscriptionsAndDrop(unittest.TestCase):
    def test_diamond_coalesced(self):
        e = IVMEngine(); e.create_table("t", ["id", "x"], "id")
        e.create_view("p", {"op": "project", "source": "t", "columns": {"x2": ("mul", ("col", "x"), ("lit", 2))}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        e.create_view("u", {"op": "union_all", "sources": ["p", "d"]})
        events = []
        for name in ("p", "d", "u"):
            e.subscribe(name, lambda n, d: events.append((n, list(d))))
        e.apply_batch([("insert", "t", {"id": 1, "x": 5}), ("insert", "t", {"id": 2, "x": 5})])
        # exactly once per view, upstream before downstream, coalesced
        self.assertEqual([n for n, _ in events], ["p", "d", "u"])
        self.assertEqual(events[0][1], [(2, {"x2": 10})])
        self.assertEqual(events[1][1], [(1, {"x2": 10})])
        self.assertEqual(events[2][1], [(3, {"x2": 10})])
        events.clear()
        e.apply_batch([("delete", "t", 1)])
        self.assertEqual([n for n, _ in events], ["p", "u"])  # distinct unchanged -> no notification
        with self.assertRaises(KeyError): e.unsubscribe(999999)
        sid = e.subscribe("p", lambda n, d: None); e.unsubscribe(sid)
        with self.assertRaises(SchemaError): e.subscribe("nope", lambda n, d: None)

    def test_drop_view(self):
        e = IVMEngine(); e.create_table("t", ["id", "x"], "id")
        e.create_view("a", {"op": "project", "source": "t", "columns": {"x": "x"}})
        e.create_view("b", {"op": "distinct", "source": "a"})
        with self.assertRaises(DependencyError): e.drop_view("a")
        with self.assertRaises(SchemaError): e.drop_view("nope")
        e.drop_view("b"); e.drop_view("a")
        with self.assertRaises(SchemaError): e.query_view("a")

class TestDifferential(unittest.TestCase):
    def test_randomized_all_operators(self):
        rng = random.Random(42)
        e = IVMEngine()
        e.create_table("t1", ["id", "x", "g"], "id")
        e.create_table("t2", ["id", "k", "y"], "id")
        specs = {
            "f": {"op": "filter", "source": "t1", "where": [("x", ">=", 2), ("g", "IS NOT NULL", None)]},
            "p": {"op": "project", "source": "t1", "columns": {"id": "id", "x2": ("mul", ("col", "x"), ("lit", 2)), "g": "g"}},
            "px": {"op": "project", "source": "t1", "columns": {"x": "x", "g": "g"}},
            "d": {"op": "distinct", "source": "px"},
            "j_inner": {"op": "join", "left": "t1", "right": "t2", "on": [("x", "k")], "how": "inner", "left_prefix": "l_", "right_prefix": "r_"},
            "j_left": {"op": "join", "left": "t1", "right": "t2", "on": [("x", "k")], "how": "left", "left_prefix": "l_", "right_prefix": "r_"},
            "j_semi": {"op": "join", "left": "t1", "right": "t2", "on": [("x", "k")], "how": "semi", "left_prefix": "l_"},
            "j_anti": {"op": "join", "left": "t1", "right": "t2", "on": [("x", "k")], "how": "anti", "left_prefix": "l_"},
            "agg_g": {"op": "aggregate", "source": "t1", "group_by": ["g"], "aggs": {"cnt": ("COUNT", "*"), "s": ("SUM", "x"), "mn": ("MIN", "x"), "mx": ("MAX", "x"), "av": ("AVG", "x"), "cx": ("COUNT", "x")}},
            "agg_all": {"op": "aggregate", "source": "t1", "group_by": [], "aggs": {"cnt": ("COUNT", "*"), "s": ("SUM", "x")}},
            "p1": {"op": "project", "source": "t1", "columns": {"id": "id", "v": "x"}},
            "p2": {"op": "project", "source": "t2", "columns": {"id": "id", "v": "k"}},
            "u": {"op": "union_all", "sources": ["p1", "p2"]},
            "w": {"op": "window", "source": "t1", "partition_by": ["g"], "order_by": [("x", "DESC")], "windows": {"rn": ("ROW_NUMBER", None), "rk": ("RANK", None), "dr": ("DENSE_RANK", None), "rs": ("RUNNING_SUM", "x"), "lag": ("LAG", "x"), "lead": ("LEAD", "x")}},
            "tk": {"op": "top_k", "source": "t1", "partition_by": ["g"], "order_by": [("x", "DESC"), ("id", "ASC")], "k": 2},
        }
        for name, spec in specs.items(): e.create_view(name, spec)
        # tracked state
        t1_state, t2_state = {}, {}
        tables = {"t1": (["id", "x", "g"], "id", t1_state), "t2": (["id", "k", "y"], "id", t2_state)}
        def check_all():
            oracle = Oracle(tables, specs)
            for name in specs:
                cols = oracle.columns(name)
                assert_bag_equal(self, e.query_view(name), oracle.rows(name), cols)
        check_all()
        next_id = 0
        for _ in range(120):
            ops = []
            for _ in range(rng.randint(1, 3)):
                table = rng.choice(["t1", "t2"])
                state = t1_state if table == "t1" else t2_state
                action = rng.choice(["insert", "insert", "update", "delete"]) if state else "insert"
                if action == "insert":
                    next_id += 1; pid = next_id
                    if table == "t1":
                        row = {"id": pid, "x": rng.choice([None, 0, 1, 2, 3, 4]), "g": rng.choice(["a", "b", None])}
                    else:
                        row = {"id": pid, "x": 0, "k": rng.choice([None, 0, 1, 2, 3]), "y": rng.randint(0, 5)}
                        # t2 has no x column; fix row
                        row = {"id": pid, "k": rng.choice([None, 0, 1, 2, 3]), "y": rng.randint(0, 5)}
                    ops.append(("insert", table, row))
                    state[pid] = dict(row)
                elif action == "update":
                    pid = rng.choice(list(state.keys()))
                    if table == "t1":
                        updates = {"x": rng.choice([None, 0, 1, 2, 3, 4])}
                    else:
                        updates = {"k": rng.choice([None, 0, 1, 2, 3])}
                    ops.append(("update", table, pid, updates))
                    state[pid].update(updates)
                else:
                    pid = rng.choice(list(state.keys()))
                    ops.append(("delete", table, pid)); del state[pid]
            e.apply_batch(ops)
            check_all()

    def test_randomized_recursive(self):
        rng = random.Random(7)
        e = IVMEngine()
        e.create_table("base", ["node"], "node"); e.create_table("edges", ["eid", "from", "to"], "eid")
        spec = {"op": "recursive_union", "base": "base", "step_right": "edges", "on": [("node", "from")], "project": {"node": ("col", "step_to")}}
        e.create_view("reach", spec)
        base_state, edge_state = {}, {}
        tables = {"base": (["node"], "node", base_state), "edges": (["eid", "from", "to"], "eid", edge_state)}
        eid = 0
        for _ in range(80):
            ops = []
            for _ in range(rng.randint(1, 2)):
                if rng.random() < 0.4:
                    node = rng.randint(0, 5)
                    if node in base_state:
                        ops.append(("delete", "base", node)); del base_state[node]
                    else:
                        ops.append(("insert", "base", {"node": node})); base_state[node] = {"node": node}
                else:
                    eid += 1
                    row = {"eid": eid, "from": rng.randint(0, 5), "to": rng.randint(0, 5)}
                    ops.append(("insert", "edges", row)); edge_state[eid] = dict(row)
                    if edge_state and rng.random() < 0.5:
                        old = rng.choice(list(edge_state.keys()))
                        ops.append(("delete", "edges", old)); del edge_state[old]
            e.apply_batch(ops)
            oracle = Oracle(tables, {"reach": spec})
            assert_bag_equal(self, e.query_view("reach"), oracle.rows("reach"), ["node"])

class TestPerformance(unittest.TestCase):
    def test_topk_30k_deletions(self):
        e = IVMEngine(); e.create_table("t", ["id", "v"], "id")
        e.apply_batch([("insert", "t", {"id": i, "v": i}) for i in range(30000)])
        e.create_view("tk", {"op": "top_k", "source": "t", "partition_by": [], "order_by": [("v", "DESC")], "k": 10})
        t0 = time.time()
        for i in range(200):
            e.apply_batch([("delete", "t", 29999 - i)])
        elapsed = time.time() - t0
        self.assertEqual([r["id"] for r in e.query_view("tk", order_by=[("v", "DESC")])], list(range(29799, 29789, -1)))
        self.assertLess(elapsed, 5.0)

    def test_aggregate_minmax_extreme_deletions(self):
        e = IVMEngine(); e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i}) for i in range(50000)])
        e.create_view("agg", {"op": "aggregate", "source": "t", "group_by": [], "aggs": {"mn": ("MIN", "x"), "mx": ("MAX", "x"), "cnt": ("COUNT", "*")}})
        t0 = time.time()
        for i in range(200):
            e.apply_batch([("delete", "t", i)])
        self.assertLess(time.time() - t0, 5.0)
        self.assertEqual(e.query_view("agg"), [{"mn": 200, "mx": 49999, "cnt": 49800}])

    def test_filter_project_distinct_updates(self):
        e = IVMEngine(); e.create_table("t", ["id", "x"], "id")
        e.apply_batch([("insert", "t", {"id": i, "x": i % 100}) for i in range(50000)])
        e.create_view("f", {"op": "filter", "source": "t", "where": [("x", ">", 50)]})
        e.create_view("p", {"op": "project", "source": "f", "columns": {"y": ("col", "x")}})
        e.create_view("d", {"op": "distinct", "source": "p"})
        t0 = time.time()
        for i in range(200):
            e.apply_batch([("update", "t", i, {"x": (i % 100 + 1) % 100})])
        self.assertLess(time.time() - t0, 5.0)
        self.assertEqual(len(e.query_view("d")), 49)

    def test_window_partition_updates(self):
        e = IVMEngine(); e.create_table("t", ["id", "g", "v"], "id")
        e.apply_batch([("insert", "t", {"id": i, "g": i % 500, "v": i}) for i in range(20000)])
        e.create_view("w", {"op": "window", "source": "t", "partition_by": ["g"], "order_by": [("v", "DESC")], "windows": {"rn": ("ROW_NUMBER", None), "rs": ("RUNNING_SUM", "v")}})
        t0 = time.time()
        for i in range(200):
            e.apply_batch([("update", "t", i, {"v": i + 100000})])
        self.assertLess(time.time() - t0, 5.0)

    def test_recursive_chain_deletions(self):
        e = IVMEngine(); e.create_table("base", ["node"], "node"); e.create_table("edges", ["eid", "from", "to"], "eid")
        e.apply_batch([("insert", "base", {"node": 0})])
        e.apply_batch([("insert", "edges", {"eid": i, "from": i, "to": i + 1}) for i in range(2000)])
        e.create_view("reach", {"op": "recursive_union", "base": "base", "step_right": "edges", "on": [("node", "from")], "project": {"node": ("col", "step_to")}})
        self.assertEqual(len(e.query_view("reach")), 2001)
        t0 = time.time()
        for i in range(50):
            e.apply_batch([("insert", "edges", {"eid": 10000 + i, "from": 0, "to": 5000 + i})])
        self.assertLess(time.time() - t0, 5.0)
        self.assertEqual(len(e.query_view("reach")), 2001 + 50)

if __name__ == "__main__":
    unittest.main()
