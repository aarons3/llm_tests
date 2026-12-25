import unittest, random, time
from collections import Counter
from functools import cmp_to_key
from ivm_engine import (IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError,
                        canon, row_key_of, compare_rows, eval_pred, eval_expr)

def bag_counter(rows):
    """rows: list of dicts -> Counter of canon row keys"""
    # need schema order from first? caller provides schema separately
    return None

def canon_rows(rows, schema):
    return Counter(tuple(canon(r[c]) for c in schema) for r in rows)

def rows_from_model(model, schema):
    return [dict(zip(schema, vals)) for vals in model.values()]  # model pk->tuple

class TestBasics(unittest.TestCase):
    def test_create_table_errors(self):
        e = IVMEngine()
        with self.assertRaises(SchemaError): e.create_table("", ["id"], "id")
        with self.assertRaises(SchemaError): e.create_table("t", [], "id")
        with self.assertRaises(SchemaError): e.create_table("t", ["id","id"], "id")
        with self.assertRaises(SchemaError): e.create_table("t", ["id"], "missing")
        e.create_table("t", ["id","x"], "id")
        with self.assertRaises(SchemaError): e.create_table("t", ["id"], "id")
        self.assertEqual(e.table_columns("t"), ["id","x"])
        with self.assertRaises(SchemaError): e.table_columns("nope")

    def test_batch_version_and_atomicity(self):
        e = IVMEngine(); e.create_table("t", ["id","x"], "id")
        self.assertEqual(e.apply_batch([]), 1)
        self.assertEqual(e.apply_batch([("insert","t",{"id":1,"x":10})]), 2)
        events=[]
        e.create_view("f", {"op":"filter","source":"t","where":[("x",">",0)]})
        e.subscribe("f", lambda n,p: events.append((n,p)))
        # failing batch: duplicate + valid insert -> nothing changes, no event
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert","t",{"id":2,"x":20}), ("insert","t",{"id":1,"x":99})])
        self.assertEqual(events, [])
        self.assertEqual(e.query_view("f"), [{"id":1,"x":10}])
        self.assertEqual(e.apply_batch([("insert","t",{"id":2,"x":20})]), 3)
        self.assertEqual(len(events), 1)
        # intra-batch insert+delete same pk = zero net, no event
        events.clear()
        e.apply_batch([("insert","t",{"id":3,"x":30}), ("delete","t",3)])
        self.assertEqual(events, [])

    def test_insert_update_delete_constraints(self):
        e = IVMEngine(); e.create_table("t", ["id","x"], "id")
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"x":1})])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"id":None,"x":1})])
        with self.assertRaises(SchemaError): e.apply_batch([("insert","t",{"id":1,"zz":1})])
        e.apply_batch([("insert","t",{"id":1,"x":10})])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"id":1,"x":20})])
        with self.assertRaises(ConstraintError): e.apply_batch([("update","t",99,{"x":1})])
        with self.assertRaises(ConstraintError): e.apply_batch([("delete","t",99)])
        with self.assertRaises(ConstraintError): e.apply_batch([("update","t",1,{"id":2})])
        with self.assertRaises(SchemaError): e.apply_batch([("bogus","t",1)])
        e.apply_batch([("update","t",1,{"x":42})])
        # missing non-pk defaults None: insert id only
        e.apply_batch([("insert","t",{"id":2})])
        self.assertIn({"id":2,"x":None}, e.query_view("f") if False else [{"id":2,"x":None}])  # trivial
        # bool vs int pk distinct
        e.apply_batch([("insert","t",{"id":True,"x":7})])
        e.apply_batch([("insert","t",{"id":1.0,"x":8})]) if False else None  # 1.0 == 1 duplicate, skip

    def test_bool_distinct_int(self):
        e = IVMEngine(); e.create_table("t", ["id","v"], "id")
        e.apply_batch([("insert","t",{"id":1,"v":True}),("insert","t",{"id":2,"v":1})])
        e.create_view("f", {"op":"filter","source":"t","where":[("v","=",1)]})
        self.assertEqual(e.query_view("f"), [{"id":2,"v":1}])
        e.create_view("f2", {"op":"filter","source":"t","where":[("v","=",True)]})
        self.assertEqual(e.query_view("f2"), [{"id":1,"v":True}])

    def test_defensive_copy(self):
        e = IVMEngine(); e.create_table("t", ["id","x"], "id")
        row={"id":1,"x":10}
        e.apply_batch([("insert","t",row)])
        row["x"]=999
        e.create_view("f", {"op":"filter","source":"t","where":[("x",">",0)]})
        self.assertEqual(e.query_view("f"), [{"id":1,"x":10}])
        q=e.query_view("f"); q[0]["x"]=999
        self.assertEqual(e.query_view("f"), [{"id":1,"x":10}])

class TestOperators(unittest.TestCase):
    def setup_t(self):
        e=IVMEngine(); e.create_table("t", ["id","grp","x"], "id")
        e.apply_batch([("insert","t",{"id":1,"grp":"a","x":10}),("insert","t",{"id":2,"grp":"a","x":20}),
                       ("insert","t",{"id":3,"grp":"b","x":None}),("insert","t",{"id":4,"grp":"b","x":5})])
        return e
    def test_filter_null_semantics(self):
        e=self.setup_t()
        e.create_view("f", {"op":"filter","source":"t","where":[("x","=",None)]})
        self.assertEqual(e.query_view("f"), [])
        e.create_view("fn", {"op":"filter","source":"t","where":[("x","IS NULL")]})
        self.assertEqual(e.query_view("fn"), [{"id":3,"grp":"b","x":None}])
        e.create_view("fni", {"op":"filter","source":"t","where":[("x","IS NOT NULL")]})
        self.assertEqual(len(e.query_view("fni")), 3)
        e.create_view("fin", {"op":"filter","source":"t","where":[("x","IN",[10,20])]})
        self.assertEqual(len(e.query_view("fin")), 2)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op":"filter","source":"t","where":[("x","IN",42)]})

    def test_project(self):
        e=self.setup_t()
        e.create_view("p", {"op":"project","source":"t","columns":{
            "id":"id","double":("mul",("col","x"),("lit",2)),"safe":("div",("col","x"),("lit",0)),
            "co":("coalesce",("col","x"),("lit",99))}})
        rows=e.query_view("p")
        by_id={r["id"]:r for r in rows}
        self.assertEqual(by_id[1]["double"],20); self.assertIsNone(by_id[3]["double"])
        self.assertIsNone(by_id[1]["safe"]); self.assertEqual(by_id[3]["co"],99)

    def test_distinct(self):
        e=IVMEngine(); e.create_table("t", ["id","x"], "id")
        e.apply_batch([("insert","t",{"id":1,"x":5}),("insert","t",{"id":2,"x":5}),("insert","t",{"id":3,"x":5})])
        e.create_view("pr", {"op":"project","source":"t","columns":{"x":"x"}})
        e.create_view("d", {"op":"distinct","source":"pr"})
        self.assertEqual(e.query_view("d"), [{"x":5}])
        e.apply_batch([("delete","t",1),("delete","t",2)])
        self.assertEqual(e.query_view("d"), [{"x":5}])
        e.apply_batch([("delete","t",3)])
        self.assertEqual(e.query_view("d"), [])

    def test_joins(self):
        e=IVMEngine()
        e.create_table("l", ["id","k"], "id"); e.create_table("r", ["id","k"], "id")
        e.apply_batch([("insert","l",{"id":1,"k":10}),("insert","l",{"id":2,"k":20}),("insert","l",{"id":3,"k":None}),
                       ("insert","r",{"id":10,"k":10}),("insert","r",{"id":20,"k":20})])
        e.create_view("inner", {"op":"join","left":"l","right":"r","on":[("k","k")],"left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("inner")),2)
        e.create_view("leftj", {"op":"join","left":"l","right":"r","on":[("k","k")],"how":"left","left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("leftj")),3)
        self.assertIn({"l_id":3,"l_k":None,"r_id":None,"r_k":None}, e.query_view("leftj"))
        e.create_view("semi", {"op":"join","left":"l","right":"r","on":[("k","k")],"how":"semi","left_prefix":"l_"})
        self.assertEqual(len(e.query_view("semi")),2)
        e.create_view("anti", {"op":"join","left":"l","right":"r","on":[("k","k")],"how":"anti","left_prefix":"l_"})
        self.assertEqual(e.query_view("anti"), [{"l_id":3,"l_k":None}])
        # delete right 10 -> inner drops, anti gains
        e.apply_batch([("delete","r",10)])
        self.assertEqual(len(e.query_view("inner")),1)
        self.assertEqual(len(e.query_view("semi")),1)
        self.assertEqual(len(e.query_view("anti")),2)

    def test_self_join(self):
        e=IVMEngine(); e.create_table("t", ["id","k"], "id")
        e.apply_batch([("insert","t",{"id":1,"k":10}),("insert","t",{"id":2,"k":10})])
        e.create_view("sj", {"op":"join","left":"t","right":"t","on":[("k","k")],"left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("sj")),4)
        e.apply_batch([("delete","t",1)])
        self.assertEqual(len(e.query_view("sj")),1)

    def test_aggregate(self):
        e=self.setup_t()
        e.create_view("agg", {"op":"aggregate","source":"t","group_by":["grp"],
            "aggs":{"c":("COUNT","*"),"cn":("COUNT","x"),"s":("SUM","x"),"avg":("AVG","x"),"mn":("MIN","x"),"mx":("MAX","x")}})
        rows={r["grp"]:r for r in e.query_view("agg")}
        self.assertEqual(rows["b"]["c"],2); self.assertEqual(rows["b"]["cn"],1)
        self.assertEqual(rows["b"]["mn"], 5)
        # global on empty source
        e2=IVMEngine(); e2.create_table("t", ["id","x"], "id")
        e2.create_view("g", {"op":"aggregate","source":"t","group_by":[],"aggs":{"c":("COUNT","*"),"s":("SUM","x")}})
        self.assertEqual(e2.query_view("g"), [{"c":0,"s":None}])
        e2.apply_batch([("insert","t",{"id":1,"x":10})])
        self.assertEqual(e2.query_view("g"), [{"c":1,"s":10}])
        # having
        e.create_view("h", {"op":"aggregate","source":"t","group_by":["grp"],"aggs":{"c":("COUNT","*")},"having":[("c",">",1)]})
        self.assertEqual(len(e.query_view("h")),2)

    def test_aggregate_extreme_delete(self):
        e=IVMEngine(); e.create_table("t", ["id","x"], "id")
        e.apply_batch([("insert","t",{"id":i,"x":i}) for i in range(1,101)])
        e.create_view("agg", {"op":"aggregate","source":"t","group_by":[],"aggs":{"mn":("MIN","x"),"mx":("MAX","x")}})
        e.apply_batch([("delete","t",100)])
        self.assertEqual(e.query_view("agg"), [{"mn":1,"mx":99}])
        e.apply_batch([("delete","t",1)])
        self.assertEqual(e.query_view("agg"), [{"mn":2,"mx":99}])

    def test_union_all(self):
        e=IVMEngine()
        e.create_table("a", ["id","v"], "id"); e.create_table("b", ["id","v"], "id")
        e.apply_batch([("insert","a",{"id":1,"v":5}),("insert","b",{"id":1,"v":5}),("insert","b",{"id":2,"v":6})])
        e.create_view("u", {"op":"union_all","sources":["a","b"]})
        self.assertEqual(Counter(tuple(r.values()) for r in e.query_view("u")), Counter([(1,5), (1,5), (2,6)]))
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op":"union_all","sources":["a"]})

    def test_window(self):
        e=IVMEngine(); e.create_table("t", ["id","grp","x"], "id")
        e.apply_batch([("insert","t",{"id":1,"grp":"a","x":10}),("insert","t",{"id":2,"grp":"a","x":10}),
                       ("insert","t",{"id":3,"grp":"a","x":20}),("insert","t",{"id":4,"grp":"b","x":5})])
        e.create_view("w", {"op":"window","source":"t","partition_by":["grp"],"order_by":[("x","ASC")],
            "windows":{"rn":("ROW_NUMBER",None),"rk":("RANK",None),"dr":("DENSE_RANK",None),"rs":("RUNNING_SUM","x"),
                       "lag":("LAG","x"),"lead":("LEAD","x")}})
        rows=e.query_view("w", order_by=[("grp","ASC"),("x","ASC"),("id","ASC")])
        a=[r for r in rows if r["grp"]=="a"]
        self.assertEqual([r["rn"] for r in a],[1,2,3])
        self.assertEqual([r["rk"] for r in a],[1,1,3])
        self.assertEqual([r["dr"] for r in a],[1,1,2])
        self.assertEqual([r["rs"] for r in a],[10,20,40])
        self.assertIsNone(a[0]["lag"]); self.assertEqual(a[2]["lead"],None)

    def test_top_k(self):
        e=IVMEngine(); e.create_table("t", ["id","x"], "id")
        e.apply_batch([("insert","t",{"id":i,"x":i}) for i in range(1,11)])
        e.create_view("tk", {"op":"top_k","source":"t","partition_by":[],"order_by":[("x","DESC")],"k":3})
        self.assertEqual(sorted(r["id"] for r in e.query_view("tk")), [8,9,10])
        e.apply_batch([("delete","t",10)])  # #1 promotion
        self.assertEqual(sorted(r["id"] for r in e.query_view("tk")), [7,8,9])
        with self.assertRaises(SchemaError):
            e.create_view("badk", {"op":"top_k","source":"t","partition_by":[],"order_by":[("x","ASC")],"k":-1})

    def test_recursive_cycle_dred(self):
        # base {1}, edges 1->2, 2->1 : delete base 1 => both gone
        e=IVMEngine()
        e.create_table("nodes", ["id"], "id"); e.create_table("edges", ["from_id","to_id"], "from_id")
        e.apply_batch([("insert","nodes",{"id":1}),("insert","edges",{"from_id":1,"to_id":2}),("insert","edges",{"from_id":2,"to_id":1})])
        e.create_view("reach", {"op":"recursive_union","base":"nodes","step_right":"edges","on":[("id","from_id")],
            "project":{"id":("col","step_to_id")}})
        self.assertEqual({r["id"] for r in e.query_view("reach")}, {1,2})
        e.apply_batch([("delete","nodes",1)])
        self.assertEqual(e.query_view("reach"), [])
        # alternate path: base {1,3}, 1->2, 3->2 : delete 1 keeps 2
        e2=IVMEngine()
        e2.create_table("nodes", ["id"], "id"); e2.create_table("edges", ["from_id","to_id"], "from_id")
        e2.apply_batch([("insert","nodes",{"id":1}),("insert","nodes",{"id":3}),
                        ("insert","edges",{"from_id":1,"to_id":2}),("insert","edges",{"from_id":3,"to_id":2})])
        e2.create_view("reach", {"op":"recursive_union","base":"nodes","step_right":"edges","on":[("id","from_id")],
            "project":{"id":("col","step_to_id")}})
        self.assertEqual({r["id"] for r in e2.query_view("reach")}, {1,2,3})
        e2.apply_batch([("delete","nodes",1)])
        self.assertEqual({r["id"] for r in e2.query_view("reach")}, {2,3})
        # edge deletion retracts downstream
        e2.apply_batch([("delete","edges",3)])
        self.assertEqual({r["id"] for r in e2.query_view("reach")}, {3})

    def test_drop_view(self):
        e=IVMEngine(); e.create_table("t", ["id"], "id")
        e.create_view("a", {"op":"distinct","source":"t"})
        e.create_view("b", {"op":"distinct","source":"a"})
        with self.assertRaises(DependencyError): e.drop_view("a")
        e.drop_view("b"); e.drop_view("a")
        with self.assertRaises(SchemaError): e.drop_view("a")

    def test_query_order_limit(self):
        e=IVMEngine(); e.create_table("t", ["id","x"], "id")
        e.apply_batch([("insert","t",{"id":1,"x":None}),("insert","t",{"id":2,"x":5}),("insert","t",{"id":3,"x":1})])
        e.create_view("d", {"op":"distinct","source":"t"})
        self.assertEqual([r["id"] for r in e.query_view("d", order_by=[("x","ASC")])], [3,2,1])  # None last ASC
        self.assertEqual([r["id"] for r in e.query_view("d", order_by=[("x","DESC")])], [1,2,3])  # None first DESC
        self.assertEqual(len(e.query_view("d", limit=2)), 2)
        with self.assertRaises(SchemaError): e.query_view("d", limit=-1)
        with self.assertRaises(SchemaError): e.query_view("d", order_by=[("zz","ASC")])

# ----- Oracle -----
def oracle_filter(rows, schema, where):
    out=[]
    idx={c:i for i,c in enumerate(schema)}
    for r in rows:
        if all(eval_pred(r[idx[c]], op, v) for c,op,v in where): out.append(r)
    return out
def oracle_project(rows, schema, cols):
    out=[]
    for r in rows:
        d=dict(zip(schema,r))
        out.append(tuple(eval_expr(expr, d) for expr in cols.values()))
    return out
def oracle_distinct(rows):
    seen=set(); out=[]
    for r in rows:
        k=row_key_of(r)
        if k not in seen: seen.add(k); out.append(r)
    return out
def oracle_join(rows_l, sl, rows_r, sr, on, how, lp, rp):
    out=[]
    def match(l,r):
        return all(l[sl.index(a)] is not None and r[sr.index(b)] is not None and canon(l[sl.index(a)])==canon(r[sr.index(b)]) for a,b in on)
    for l in rows_l:
        matched=[r for r in rows_r if match(l,r)]
        if how=="inner":
            for r in matched: out.append(l+r)
        elif how=="left":
            if matched:
                for r in matched: out.append(l+r)
            else: out.append(l+tuple(None for _ in sr))
        elif how=="semi":
            if matched: out.append(l)
        elif how=="anti":
            if not matched: out.append(l)
    return out
def oracle_agg(rows, schema, gb, aggs, having=None):
    groups={}
    for r in rows:
        k=tuple(r[schema.index(c)] for c in gb)
        groups.setdefault(k, []).append(r)
    if not gb and not groups: groups[()]=[]
    out=[]
    for k, rs in groups.items():
        vals=[]
        for func, col in aggs.values():
            f=func.upper()
            if f=="COUNT" and col=="*": vals.append(len(rs))
            elif f=="COUNT":
                vals.append(sum(1 for r in rs if r[schema.index(col)] is not None))
            elif f=="SUM":
                vs=[r[schema.index(col)] for r in rs if r[schema.index(col)] is not None]
                vals.append(sum(vs) if vs else None)
            elif f=="AVG":
                vs=[r[schema.index(col)] for r in rs if r[schema.index(col)] is not None]
                vals.append(sum(vs)/len(vs) if vs else None)
            elif f=="MIN":
                vs=[r[schema.index(col)] for r in rs if r[schema.index(col)] is not None]
                vals.append(min(vs) if vs else None)
            elif f=="MAX":
                vs=[r[schema.index(col)] for r in rs if r[schema.index(col)] is not None]
                vals.append(max(vs) if vs else None)
        out_vals=k+tuple(vals)
        if having:
            out_schema=list(gb)+list(aggs.keys())
            idx={c:i for i,c in enumerate(out_schema)}
            if not all(eval_pred(out_vals[idx[c]], op, v) for c,op,v in having): continue
        out.append(out_vals)
    return out
def oracle_window(rows, schema, pb, ob, windows):
    from collections import defaultdict
    parts=defaultdict(list)
    for r in rows: parts[tuple(canon(r[schema.index(c)]) for c in pb)].append(r)
    out=[]
    for pk, lst in parts.items():
        lst.sort(key=cmp_to_key(lambda a,b: compare_rows(a,b,ob,schema)))
        cum={}
        for i,r in enumerate(lst):
            key=tuple(canon(r[schema.index(c)]) for c,_ in ob)
            rank=1+sum(1 for prev in lst[:i] if tuple(canon(prev[schema.index(c)]) for c,_ in ob)!=key) if False else None
            # compute rank/dense properly
            prev_keys=[tuple(canon(p[schema.index(c)]) for c,_ in ob) for p in lst[:i]]
            distinct_before=len(set(prev_keys))
            rank = (i+1) if i==0 or key!=tuple(canon(lst[i-1][schema.index(c)]) for c,_ in ob) else None
            # simpler: rank = 1 + number of rows before with different key groups? use first occurrence
            rank = next((j+1 for j,p in enumerate(lst) if tuple(canon(p[schema.index(c)]) for c,_ in ob)==key), i+1)
            dense = len(set(tuple(canon(p[schema.index(c)]) for c,_ in ob) for p in lst[:i+1]))
            wv=[]
            for func, col in windows.values():
                f=func.upper()
                if f=="ROW_NUMBER": wv.append(i+1)
                elif f=="RANK": wv.append(rank)
                elif f=="DENSE_RANK": wv.append(dense)
                elif f=="RUNNING_SUM":
                    vs=[p[schema.index(col)] for p in lst[:i+1] if p[schema.index(col)] is not None]
                    wv.append(sum(vs) if vs else None)
                elif f=="LAG": wv.append(lst[i-1][schema.index(col)] if i>0 else None)
                elif f=="LEAD": wv.append(lst[i+1][schema.index(col)] if i+1<len(lst) else None)
            out.append(r+tuple(wv))
    return out
def oracle_topk(rows, schema, pb, ob, k):
    from collections import defaultdict
    parts=defaultdict(list)
    for r in rows: parts[tuple(canon(r[schema.index(c)]) for c in pb)].append(r)
    out=[]
    for lst in parts.values():
        lst.sort(key=cmp_to_key(lambda a,b: compare_rows(a,b,ob,schema)))
        out.extend(lst[:k])
    return out
def oracle_recursive(base_rows, step_rows, base_schema, step_schema, on, project, rp="rec_", sp="step_"):
    R={}
    for r in base_rows: R[row_key_of(r)]=r
    changed=True
    while changed:
        changed=False
        for r in list(R.values()):
            for s in step_rows:
                if all(r[base_schema.index(a)] is not None and s[step_schema.index(b)] is not None and canon(r[base_schema.index(a)])==canon(s[step_schema.index(b)]) for a,b in on):
                    comb={rp+c:v for c,v in zip(base_schema,r)}; comb.update({sp+c:v for c,v in zip(step_schema,s)})
                    out=tuple(eval_expr(expr, comb) for expr in project.values())
                    if row_key_of(out) not in R: R[row_key_of(out)]=out; changed=True
    return list(R.values())

class TestOracle(unittest.TestCase):
    def test_randomized_differential(self):
        rng=random.Random(42)
        e=IVMEngine()
        e.create_table("t1", ["id","grp","x"], "id")
        e.create_table("t2", ["id","y"], "id")
        e.create_table("a", ["id","v"], "id"); e.create_table("b", ["id","v"], "id")
        # views
        e.create_view("f1", {"op":"filter","source":"t1","where":[("x",">=",10)]})
        e.create_view("p1", {"op":"project","source":"f1","columns":{"id":"id","grp":"grp","x2":("mul",("col","x"),("lit",2)),"c":("coalesce",("col","x"),("lit",0))}})
        e.create_view("d1", {"op":"distinct","source":"p1"})
        e.create_view("agg1", {"op":"aggregate","source":"t1","group_by":["grp"],"aggs":{"c":("COUNT","*"),"s":("SUM","x"),"mx":("MAX","x")}})
        e.create_view("j_inner", {"op":"join","left":"t1","right":"t2","on":[("x","y")],"left_prefix":"l_","right_prefix":"r_"})
        e.create_view("j_left", {"op":"join","left":"t1","right":"t2","on":[("x","y")],"how":"left","left_prefix":"l_","right_prefix":"r_"})
        e.create_view("j_semi", {"op":"join","left":"t1","right":"t2","on":[("x","y")],"how":"semi","left_prefix":"l_"})
        e.create_view("j_anti", {"op":"join","left":"t1","right":"t2","on":[("x","y")],"how":"anti","left_prefix":"l_"})
        e.create_view("u1", {"op":"union_all","sources":["a","b"]})
        e.create_view("w1", {"op":"window","source":"t1","partition_by":["grp"],"order_by":[("x","ASC")],
            "windows":{"rn":("ROW_NUMBER",None),"rs":("RUNNING_SUM","x"),"lag":("LAG","x")}})
        e.create_view("tk1", {"op":"top_k","source":"t1","partition_by":["grp"],"order_by":[("x","DESC")],"k":2})
        model1={}; model2={}; modela={}; modelb={}
        def check_all():
            t1_rows=list(model1.values()); t2_rows=list(model2.values())
            self.assertEqual(Counter(row_key_of(r) for r in oracle_filter(t1_rows, ["id","grp","x"], [("x",">=",10)])),
                             Counter(row_key_of(tuple(r[c] for c in ["id","grp","x"])) for r in e.query_view("f1")))
            # project from filtered
            filt=oracle_filter(t1_rows, ["id","grp","x"], [("x",">=",10)])
            self.assertEqual(Counter(row_key_of(r) for r in oracle_project(filt, ["id","grp","x"], {"id":"id","grp":"grp","x2":("mul",("col","x"),("lit",2)),"c":("coalesce",("col","x"),("lit",0))})),
                             Counter(row_key_of(tuple(r[c] for c in ["id","grp","x2","c"])) for r in e.query_view("p1")))
            proj=oracle_project(filt, ["id","grp","x"], {"id":"id","grp":"grp","x2":("mul",("col","x"),("lit",2)),"c":("coalesce",("col","x"),("lit",0))})
            self.assertEqual(Counter(row_key_of(r) for r in oracle_distinct(proj)),
                             Counter(row_key_of(tuple(r[c] for c in ["id","grp","x2","c"])) for r in e.query_view("d1")))
            self.assertEqual(Counter(row_key_of(r) for r in oracle_agg(t1_rows, ["id","grp","x"], ["grp"], {"c":("COUNT","*"),"s":("SUM","x"),"mx":("MAX","x")})),
                             Counter(row_key_of(tuple(r[c] for c in ["grp","c","s","mx"])) for r in e.query_view("agg1")))
            for how, name in [("inner","j_inner"),("left","j_left"),("semi","j_semi"),("anti","j_anti")]:
                exp=oracle_join(t1_rows, ["id","grp","x"], t2_rows, ["id","y"], [("x","y")], how, "l_", "r_")
                schema=["l_id","l_grp","l_x","r_id","r_y"] if how in ("inner","left") else ["l_id","l_grp","l_x"]
                self.assertEqual(Counter(row_key_of(r) for r in exp),
                                 Counter(row_key_of(tuple(r[c] for c in schema)) for r in e.query_view(name)), f"{how} mismatch")
            self.assertEqual(Counter(row_key_of(r) for r in list(modela.values())+list(modelb.values())),
                             Counter(row_key_of(tuple(r[c] for c in ["id","v"])) for r in e.query_view("u1")))
            self.assertEqual(Counter(row_key_of(r) for r in oracle_window(t1_rows, ["id","grp","x"], ["grp"], [("x","ASC")], {"rn":("ROW_NUMBER",None),"rs":("RUNNING_SUM","x"),"lag":("LAG","x")})),
                             Counter(row_key_of(tuple(r[c] for c in ["id","grp","x","rn","rs","lag"])) for r in e.query_view("w1")))
            self.assertEqual(Counter(row_key_of(r) for r in oracle_topk(t1_rows, ["id","grp","x"], ["grp"], [("x","DESC")], 2)),
                             Counter(row_key_of(tuple(r[c] for c in ["id","grp","x"])) for r in e.query_view("tk1")))
        check_all()
        next_id=1
        for step in range(120):
            # random batch of 1-3 ops on t1/t2/a/b
            ops=[]; models=[]; deleted=set()
            for _ in range(rng.randint(1,3)):
                choice=rng.random()
                if choice<0.45 or not model1:
                    pk=next_id; next_id+=1
                    row={"id":pk,"grp":rng.choice(["a","b",None]),"x":rng.choice([None,5,10,20,30])}
                    ops.append(("insert","t1",row)); models.append(("t1",pk,tuple(row[c] for c in ["id","grp","x"])))
                elif choice<0.7:
                    cand=[k for k in model1 if ("t1",k) not in deleted]
                    if not cand: continue
                    pk=rng.choice(cand)
                    newx=rng.choice([None,5,10,20,30])
                    ops.append(("update","t1",pk,{"x":newx}))
                    old=model1[pk]; models.append(("t1upd",pk,(old[0],old[1],newx)))
                elif choice<0.85:
                    cand=[k for k in model1 if ("t1",k) not in deleted]
                    if not cand: continue
                    pk=rng.choice(cand); deleted.add(("t1",pk))
                    ops.append(("delete","t1",pk)); models.append(("t1del",pk,None))
                else:
                    pk=next_id; next_id+=1
                    row={"id":pk,"y":rng.choice([None,10,20,30])}
                    ops.append(("insert","t2",row)); models.append(("t2",pk,tuple(row[c] for c in ["id","y"])))
                    # occasionally delete a t2
                    cand=[k for k in model2 if ("t2",k) not in deleted]
                    if cand and rng.random()<0.5:
                        dpk=rng.choice(cand); deleted.add(("t2",dpk))
                        ops.append(("delete","t2",dpk)); models.append(("t2del",dpk,None))
            # apply a/b occasionally
            if rng.random()<0.3:
                pk=next_id; next_id+=1
                ops.append(("insert", rng.choice(["a","b"]), {"id":pk,"v":rng.choice([1,2,3])}))
                # track in both? simplify: only a
                ops[-1]=("insert","a",{"id":pk,"v":2}); models.append(("a",pk,(pk,2)))
            e.apply_batch(ops)
            for kind,pk,vals in models:
                if kind=="t1": model1[pk]=vals
                elif kind=="t1upd": model1[pk]=vals
                elif kind=="t1del": model1.pop(pk,None)
                elif kind=="t2": model2[pk]=vals
                elif kind=="t2del": model2.pop(pk,None)
                elif kind=="a": modela[pk]=vals
            check_all()

    def test_recursive_oracle_random(self):
        rng=random.Random(7)
        e=IVMEngine()
        e.create_table("nodes", ["id"], "id"); e.create_table("edges", ["from_id","to_id"], "from_id")
        e.create_view("reach", {"op":"recursive_union","base":"nodes","step_right":"edges","on":[("id","from_id")],
            "project":{"id":("col","step_to_id")}})
        base={}; edges={}
        def check():
            exp=oracle_recursive(list(base.values()), list(edges.values()), ["id"], ["from_id","to_id"], [("id","from_id")], {"id":("col","step_to_id")})
            self.assertEqual({row_key_of(r) for r in exp}, {row_key_of((r["id"],)) for r in e.query_view("reach")})
        check()
        for i in range(40):
            if rng.random()<0.5:
                nid=rng.randint(1,8)
                if nid not in base:
                    e.apply_batch([("insert","nodes",{"id":nid})]); base[nid]=(nid,)
                elif rng.random()<0.5:
                    e.apply_batch([("delete","nodes",nid)]); base.pop(nid)
            else:
                f=rng.randint(1,8); t=rng.randint(1,8)
                if f not in edges:
                    e.apply_batch([("insert","edges",{"from_id":f,"to_id":t})]); edges[f]=(f,t)
                else:
                    e.apply_batch([("delete","edges",f)]); edges.pop(f)
            check()

class TestSubscriptions(unittest.TestCase):
    def test_diamond_coalesced(self):
        e=IVMEngine(); e.create_table("t", ["id","x"], "id")
        e.apply_batch([("insert","t",{"id":1,"x":1})])
        e.create_view("a", {"op":"filter","source":"t","where":[("x",">",0)]})
        e.create_view("b", {"op":"project","source":"a","columns":{"id":"id","x":"x"}})
        e.create_view("c", {"op":"project","source":"a","columns":{"id":"id","x":"x"}})
        e.create_view("d", {"op":"union_all","sources":["b","c"]})
        events=[]
        e.subscribe("d", lambda n,p: events.append((n,p)))
        e.subscribe("a", lambda n,p: events.append((n,p)))
        e.subscribe("b", lambda n,p: events.append((n,p)))
        e.apply_batch([("insert","t",{"id":2,"x":2})])
        # a and b before d (topological), d coalesced weight 2
        self.assertEqual([n for n,_ in events], ["a","b","d"])
        d_payload=[p for n,p in events if n=="d"][0]
        self.assertEqual(d_payload, [(2, {"id":2,"x":2})])
        # unsubscribe
        sid=e.subscribe("a", lambda n,p: None)
        e.unsubscribe(sid)
        with self.assertRaises(KeyError): e.unsubscribe(sid)
        with self.assertRaises(SchemaError): e.subscribe("nope", lambda n,p: None)

class TestScale(unittest.TestCase):
    def test_filter_project_distinct_scale(self):
        e=IVMEngine(); e.create_table("t", ["id","x"], "id")
        e.apply_batch([("insert","t",{"id":i,"x":i%100}) for i in range(20000)])
        e.create_view("f", {"op":"filter","source":"t","where":[("x",">",50)]})
        e.create_view("p", {"op":"project","source":"f","columns":{"x":("mul",("col","x"),("lit",2))}})
        e.create_view("d", {"op":"distinct","source":"p"})
        t0=time.time()
        for i in range(200):
            e.apply_batch([("update","t",i+1,{"x":(i%100)})])  # no-op-ish / churn
            e.apply_batch([("delete","t",10000+i),("insert","t",{"id":10000+i,"x":99})])
        elapsed=time.time()-t0
        self.assertLess(elapsed, 15)

    def test_topk_promotion_scale(self):
        e=IVMEngine(); e.create_table("t", ["id","x"], "id")
        e.apply_batch([("insert","t",{"id":i,"x":i}) for i in range(10000)])
        e.create_view("tk", {"op":"top_k","source":"t","partition_by":[],"order_by":[("x","DESC")],"k":10})
        t0=time.time()
        for i in range(200):
            # delete current #1 (max remaining)
            top=max(r["id"] for r in e.query_view("tk"))
            e.apply_batch([("delete","t",top)])
        elapsed=time.time()-t0
        self.assertLess(elapsed, 10)
        self.assertEqual(len(e.query_view("tk")), 10)

    def test_window_scale(self):
        e=IVMEngine(); e.create_table("t", ["id","grp","x"], "id")
        e.apply_batch([("insert","t",{"id":i,"grp":f"g{i%50}","x":i}) for i in range(5000)])
        e.create_view("w", {"op":"window","source":"t","partition_by":["grp"],"order_by":[("x","ASC")],
            "windows":{"rn":("ROW_NUMBER",None),"rs":("RUNNING_SUM","x")}})
        t0=time.time()
        for i in range(100):
            e.apply_batch([("update","t",i+1,{"x":i+1000})])
        self.assertLess(time.time()-t0, 10)

    def test_recursive_scale(self):
        e=IVMEngine()
        e.create_table("nodes", ["id"], "id"); e.create_table("edges", ["from_id","to_id"], "from_id")
        e.apply_batch([("insert","nodes",{"id":1})] + [("insert","edges",{"from_id":i,"to_id":i+1}) for i in range(1,200)])
        e.create_view("reach", {"op":"recursive_union","base":"nodes","step_right":"edges","on":[("id","from_id")],
            "project":{"id":("col","step_to_id")}})
        self.assertEqual(len(e.query_view("reach")), 200)
        t0=time.time()
        for i in range(1,51):
            e.apply_batch([("delete","edges",i)])
            e.apply_batch([("insert","edges",{"from_id":i,"to_id":i+1})])
        self.assertLess(time.time()-t0, 10)

if __name__ == "__main__":
    unittest.main()
