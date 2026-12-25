import unittest, time, random, copy
from ivm_engine import IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError

def sorted_rows(rows):
    # sort by repr for determinism in comparisons as multiset
    return sorted(rows, key=lambda r: tuple((str(k), repr(v)) for k,v in sorted(r.items())))

class TestBasic(unittest.TestCase):
    def test_table_and_batch_version(self):
        e=IVMEngine()
        e.create_table("t",["id","v"],"id")
        self.assertEqual(e.apply_batch([]),1)
        self.assertEqual(e.apply_batch([("insert","t",{"id":1,"v":10})]),2)
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert","t",{"id":1,"v":99})])
        self.assertEqual(e.version if hasattr(e,'version') else 2,2)  # version unchanged conceptually via next return
        self.assertEqual(e.apply_batch([]),3)
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert","t",{"id":None,"v":1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert","t",{"v":1})])
        with self.assertRaises(SchemaError):
            e.apply_batch([("insert","t",{"id":2,"zz":1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update","t",99,{"v":1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("update","t",1,{"id":2})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("delete","t",99)])
        with self.assertRaises(SchemaError):
            e.apply_batch([("bogus","t")])

    def test_atomic_rollback(self):
        e=IVMEngine()
        e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"v":10})])
        e.create_view("allv",{"op":"filter","source":"t","where":[]})
        calls=[]
        e.subscribe("allv", lambda name,delta: calls.append((name,delta)))
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert","t",{"id":2,"v":20}),("insert","t",{"id":1,"v":99})])
        self.assertEqual(calls,[])
        self.assertEqual(sorted_rows(e.query_view("allv")), [{"id":1,"v":10}])
        # empty where allowed? filter all
        e.apply_batch([("insert","t",{"id":2,"v":20})])
        self.assertEqual(len(calls),1)
        # insert+delete same pk net zero, no notification
        calls.clear()
        e.apply_batch([("insert","t",{"id":3,"v":30}),("delete","t",3)])
        self.assertEqual(calls,[])

    def test_filter_null_and_bool(self):
        e=IVMEngine()
        e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"v":True}),("insert","t",{"id":2,"v":1}),("insert","t",{"id":3,"v":None}),("insert","t",{"id":4,"v":2})])
        e.create_view("eq1",{"op":"filter","source":"t","where":[("v","=",1)]})
        self.assertEqual([r["id"] for r in e.query_view("eq1")],[2])  # True !=1
        e.create_view("neq",{"op":"filter","source":"t","where":[("v","!=",1)]})
        self.assertEqual(sorted([r["id"] for r in e.query_view("neq")]),[1,4])  # None excluded
        e.create_view("isnull",{"op":"filter","source":"t","where":[("v","IS NULL",None)]})
        self.assertEqual([r["id"] for r in e.query_view("isnull")],[3])
        e.create_view("inview",{"op":"filter","source":"t","where":[("v","IN",[1,2])]})
        self.assertEqual(sorted([r["id"] for r in e.query_view("inview")]),[2,4])

    def test_project(self):
        e=IVMEngine()
        e.create_table("t",["id","a","b"],"id")
        e.apply_batch([("insert","t",{"id":1,"a":10,"b":2}),("insert","t",{"id":2,"a":None,"b":3})])
        e.create_view("p",{"op":"project","source":"t","columns":{"id":"id","sum":("add","a","b"),"ratio":("div","a","b"),"c":("coalesce","a","b"),"lit":("lit",42)}})
        rows=sorted_rows(e.query_view("p"))
        self.assertIn({"id":1,"sum":12,"ratio":5.0,"c":10,"lit":42}, rows)
        self.assertIn({"id":2,"sum":None,"ratio":None,"c":3,"lit":42}, rows)
        e.apply_batch([("update","t",1,{"b":0})])
        r=[x for x in e.query_view("p") if x["id"]==1][0]
        self.assertIsNone(r["ratio"])

    def test_distinct(self):
        e=IVMEngine()
        e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"v":10}),("insert","t",{"id":2,"v":10}),("insert","t",{"id":3,"v":20})])
        e.create_view("d",{"op":"distinct","source":"t"})
        # distinct over t: rows differ by id, so all 3 distinct. Use project first
        e.create_view("pv",{"op":"project","source":"t","columns":{"v":"v"}})
        e.create_view("dv",{"op":"distinct","source":"pv"})
        self.assertEqual(sorted_rows(e.query_view("dv")), [{"v":10},{"v":20}])
        e.apply_batch([("delete","t",1)])
        self.assertEqual(sorted_rows(e.query_view("dv")), [{"v":10},{"v":20}])  # id2 still 10
        e.apply_batch([("delete","t",2)])
        self.assertEqual(sorted_rows(e.query_view("dv")), [{"v":20}])

    def test_join_inner_left_semi_anti(self):
        e=IVMEngine()
        e.create_table("l",["id","k","lv"],"id")
        e.create_table("r",["id","k","rv"],"id")
        e.apply_batch([("insert","l",{"id":1,"k":1,"lv":"a"}),("insert","l",{"id":2,"k":2,"lv":"b"}),("insert","l",{"id":3,"k":None,"lv":"c"}),
                       ("insert","r",{"id":10,"k":1,"rv":"x"}),("insert","r",{"id":11,"k":1,"rv":"y"}),("insert","r",{"id":12,"k":3,"rv":"z"})])
        e.create_view("inner",{"op":"join","left":"l","right":"r","on":[("k","k")],"left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(sorted_rows(e.query_view("inner")), [
            {"l_id":1,"l_k":1,"l_lv":"a","r_id":10,"r_k":1,"r_rv":"x"},
            {"l_id":1,"l_k":1,"l_lv":"a","r_id":11,"r_k":1,"r_rv":"y"},
        ])
        e.create_view("leftj",{"op":"join","left":"l","right":"r","on":[("k","k")],"how":"left","left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("leftj")),4)  # 2 matched + 2 padded (k2, None)
        e.create_view("semi",{"op":"join","left":"l","right":"r","on":[("k","k")],"how":"semi","left_prefix":"l_"})
        self.assertEqual([r["l_id"] for r in e.query_view("semi")],[1])
        e.create_view("anti",{"op":"join","left":"l","right":"r","on":[("k","k")],"how":"anti","left_prefix":"l_"})
        self.assertEqual(sorted([r["l_id"] for r in e.query_view("anti")]),[2,3])
        # delete r k=1 rows -> semi empty, anti includes 1
        e.apply_batch([("delete","r",10),("delete","r",11)])
        self.assertEqual(e.query_view("semi"),[])
        self.assertEqual(sorted([r["l_id"] for r in e.query_view("anti")]),[1,2,3])
        self.assertEqual(len(e.query_view("leftj")),3)  # all padded

    def test_self_join(self):
        e=IVMEngine()
        e.create_table("t",["id","k","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"k":1,"v":"a"}),("insert","t",{"id":2,"k":1,"v":"b"})])
        e.create_view("sj",{"op":"join","left":"t","right":"t","on":[("k","k")],"left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("sj")),4)
        e.apply_batch([("insert","t",{"id":3,"k":1,"v":"c"})])
        self.assertEqual(len(e.query_view("sj")),9)

    def test_aggregate(self):
        e=IVMEngine()
        e.create_table("t",["id","g","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"g":"a","v":10}),("insert","t",{"id":2,"g":"a","v":20}),("insert","t",{"id":3,"g":"b","v":None}),("insert","t",{"id":4,"g":None,"v":5})])
        e.create_view("agg",{"op":"aggregate","source":"t","group_by":["g"],"aggs":{"cnt":("COUNT","*"),"c2":("COUNT","v"),"s":("SUM","v"),"avg":("AVG","v"),"mn":("MIN","v"),"mx":("MAX","v")}})
        rows={r["g"]:r for r in e.query_view("agg")}
        self.assertEqual(rows["a"],{"g":"a","cnt":2,"c2":2,"s":30,"avg":15.0,"mn":10,"mx":20})
        self.assertEqual(rows["b"],{"g":"b","cnt":1,"c2":0,"s":None,"avg":None,"mn":None,"mx":None})
        self.assertEqual(rows[None],{"g":None,"cnt":1,"c2":1,"s":5,"avg":5.0,"mn":5,"mx":5})
        # delete max
        e.apply_batch([("delete","t",2)])
        rows={r["g"]:r for r in e.query_view("agg")}
        self.assertEqual(rows["a"]["mx"],10)
        # global empty
        e.create_view("gagg",{"op":"aggregate","source":"t","group_by":[],"aggs":{"cnt":("COUNT","*"),"s":("SUM","v")}})
        self.assertEqual(e.query_view("gagg")[0]["cnt"],3)
        e2=IVMEngine(); e2.create_table("x",["id","v"],"id")
        e2.create_view("ga",{"op":"aggregate","source":"x","group_by":[],"aggs":{"cnt":("COUNT","*"),"s":("SUM","v")}})
        self.assertEqual(e2.query_view("ga"),[{"cnt":0,"s":None}])
        # having
        e.create_view("hav",{"op":"aggregate","source":"t","group_by":["g"],"aggs":{"cnt":("COUNT","*")},"having":[("cnt",">",1)]})
        self.assertEqual(e.query_view("hav"),[])

    def test_union_all(self):
        e=IVMEngine()
        e.create_table("a",["id","v"],"id"); e.create_table("b",["id","v"],"id")
        e.apply_batch([("insert","a",{"id":1,"v":10}),("insert","b",{"id":1,"v":10}),("insert","b",{"id":2,"v":20})])
        e.create_view("u",{"op":"union_all","sources":["a","b"]})
        self.assertEqual(sorted_rows(e.query_view("u")), [{"id":1,"v":10},{"id":1,"v":10},{"id":2,"v":20}])
        e.apply_batch([("delete","b",1)])
        self.assertEqual(len(e.query_view("u")),2)

    def test_window(self):
        e=IVMEngine()
        e.create_table("t",["id","g","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"g":"a","v":10}),("insert","t",{"id":2,"g":"a","v":20}),("insert","t",{"id":3,"g":"a","v":20}),("insert","t",{"id":4,"g":"a","v":30}),("insert","t",{"id":5,"g":"b","v":5})])
        e.create_view("w",{"op":"window","source":"t","partition_by":["g"],"order_by":[("v","ASC")],"windows":{"rn":("ROW_NUMBER",None),"rk":("RANK",None),"dr":("DENSE_RANK",None),"rs":("RUNNING_SUM","v"),"lagv":("LAG","v"),"leadv":("LEAD","v")}})
        rows=sorted(e.query_view("w"), key=lambda r:(r["g"],r["rn"]))
        # partition a sorted by v then tie-break id asc: 1(v10),2(v20),3(v20),4(v30)
        self.assertEqual(rows[0],{"id":1,"g":"a","v":10,"rn":1,"rk":1,"dr":1,"rs":10,"lagv":None,"leadv":20})
        self.assertEqual(rows[1]["rk"],2); self.assertEqual(rows[2]["rk"],2); self.assertEqual(rows[3]["rk"],4)
        self.assertEqual(rows[1]["dr"],2); self.assertEqual(rows[3]["dr"],3)
        self.assertEqual(rows[3]["rs"],80); self.assertIsNone(rows[3]["leadv"])
        self.assertEqual(rows[1]["lagv"],10)
        # delete id1 -> partition a reshuffles
        e.apply_batch([("delete","t",1)])
        rows=sorted(e.query_view("w"), key=lambda r:(r["g"],r["rn"]))
        self.assertEqual(rows[0]["id"],2); self.assertEqual(rows[0]["rn"],1); self.assertIsNone(rows[0]["lagv"]); self.assertEqual(rows[0]["rs"],20)

    def test_topk(self):
        e=IVMEngine()
        e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"v":i*10}) for i in range(1,11)])
        e.create_view("tk",{"op":"top_k","source":"t","partition_by":[],"order_by":[("v","DESC")],"k":3})
        self.assertEqual(sorted([r["id"] for r in e.query_view("tk")]),[8,9,10])
        # delete #1 (id10)
        e.apply_batch([("delete","t",10)])
        self.assertEqual(sorted([r["id"] for r in e.query_view("tk")]),[7,8,9])
        e.apply_batch([("insert","t",{"id":11,"v":200})])
        self.assertEqual(sorted([r["id"] for r in e.query_view("tk")]),[8,9,11])

    def test_recursive_chain_and_cycle(self):
        e=IVMEngine()
        e.create_table("base",["node"],"node")
        e.create_table("edges",["from_","to_"],"from_")  # pk from_ only? need unique from - use from as pk, to unique
        # Actually edges pk from_, one outgoing per node in this test
        e.apply_batch([("insert","base",{"node":"A"}),("insert","edges",{"from_":"A","to_":"B"}),("insert","edges",{"from_":"B","to_":"C"}),("insert","edges",{"from_":"C","to_":"A"})])
        e.create_view("reach",{"op":"recursive_union","base":"base","step_right":"edges","on":[("node","from_")],"project":{"node":("col","step_to_")},"rec_prefix":"rec_","step_prefix":"step_"})
        self.assertEqual(sorted([r["node"] for r in e.query_view("reach")]),["A","B","C"])
        # delete base A: cycle A->B->C->A self-supporting, all should retract
        e.apply_batch([("delete","base","A")])
        self.assertEqual(e.query_view("reach"),[])
        # reinsert base B, alternate path reaches all
        e.apply_batch([("insert","base",{"node":"B"})])
        self.assertEqual(sorted([r["node"] for r in e.query_view("reach")]),["A","B","C"])
        # delete edge B->C, C should retract but A reachable via C? Wait B->C gone, C->A gone reachable, A via? B->? no. So only B
        e.apply_batch([("delete","edges","B")])
        self.assertEqual(sorted([r["node"] for r in e.query_view("reach")]),["B"])

    def test_recursive_alternate_path(self):
        e=IVMEngine()
        e.create_table("base",["node"],"node")
        e.create_table("edges",["eid","frm","to"],"eid")
        e.apply_batch([("insert","base",{"node":"A"}),
                       ("insert","edges",{"eid":1,"frm":"A","to":"B"}),
                       ("insert","edges",{"eid":2,"frm":"A","to":"C"}),
                       ("insert","edges",{"eid":3,"frm":"C","to":"B"})])
        e.create_view("reach",{"op":"recursive_union","base":"base","step_right":"edges","on":[("node","frm")],"project":{"node":("col","step_to")},"rec_prefix":"rec_","step_prefix":"step_"})
        self.assertEqual(sorted([r["node"] for r in e.query_view("reach")]),["A","B","C"])
        # delete direct A->B, B still reachable via A->C->B
        e.apply_batch([("delete","edges",1)])
        self.assertEqual(sorted([r["node"] for r in e.query_view("reach")]),["A","B","C"])
        # delete C->B as well, B retracts
        e.apply_batch([("delete","edges",3)])
        self.assertEqual(sorted([r["node"] for r in e.query_view("reach")]),["A","C"])

    def test_diamond_notifications(self):
        e=IVMEngine()
        e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"v":10})])
        e.create_view("f1",{"op":"filter","source":"t","where":[("v",">",5)]})
        e.create_view("f2",{"op":"filter","source":"t","where":[("v",">",5)]})
        e.create_view("u",{"op":"union_all","sources":["f1","f2"]})
        order=[]
        e.subscribe("f1", lambda n,d: order.append((n,d)))
        e.subscribe("f2", lambda n,d: order.append((n,d)))
        e.subscribe("u", lambda n,d: order.append((n,d)))
        e.apply_batch([("insert","t",{"id":2,"v":20})])
        self.assertEqual([n for n,_ in order],["f1","f2","u"])
        # u delta should be coalesced: two copies of same row from f1+f2 => weight 2 single entry
        ud=[d for n,d in order if n=="u"][0]
        self.assertEqual(ud,[(2,{"id":2,"v":20})])

    def test_drop_and_errors(self):
        e=IVMEngine()
        e.create_table("t",["id","v"],"id")
        e.create_view("f",{"op":"filter","source":"t","where":[]})
        e.create_view("g",{"op":"filter","source":"f","where":[]})
        with self.assertRaises(DependencyError):
            e.drop_view("f")
        e.drop_view("g"); e.drop_view("f")
        with self.assertRaises(SchemaError):
            e.drop_view("f")
        with self.assertRaises(SchemaError):
            e.create_view("bad",{"op":"join","left":"t","right":"t","on":[("id","id")],"left_prefix":"x_","right_prefix":"x_"})  # collision
        with self.assertRaises(SchemaError):
            e.create_view("bad2",{"op":"top_k","source":"t","partition_by":[],"order_by":[("v","ASC")],"k":-1})

    def test_query_order_limit(self):
        e=IVMEngine()
        e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"v":None}),("insert","t",{"id":2,"v":2}),("insert","t",{"id":3,"v":1})])
        e.create_view("allv",{"op":"filter","source":"t","where":[]})
        self.assertEqual([r["id"] for r in e.query_view("allv", order_by=[("v","ASC")])],[3,2,1])  # None last ASC
        self.assertEqual([r["id"] for r in e.query_view("allv", order_by=[("v","DESC")])],[1,2,3])  # None first DESC
        self.assertEqual(len(e.query_view("allv", limit=2)),2)
        with self.assertRaises(SchemaError):
            e.query_view("allv", limit=-1)
        with self.assertRaises(SchemaError):
            e.query_view("allv", order_by=[("zz","ASC")])

    def test_defensive_copy(self):
        e=IVMEngine()
        e.create_table("t",["id","v"],"id")
        row={"id":1,"v":10}
        e.apply_batch([("insert","t",row)])
        row["v"]=999
        e.create_view("allv",{"op":"filter","source":"t","where":[]})
        self.assertEqual(e.query_view("allv")[0]["v"],10)
        q=e.query_view("allv"); q[0]["v"]=999
        self.assertEqual(e.query_view("allv")[0]["v"],10)

# ---------- Oracle helpers (independent naive recomputation) ----------

def _eq(a,b):
    if isinstance(a,bool) or isinstance(b,bool):
        return isinstance(a,bool) and isinstance(b,bool) and a==b
    if isinstance(a,(int,float)) and isinstance(b,(int,float)):
        return a==b
    return type(a)==type(b) and a==b

def _pred(v,op,val):
    if op=="IS NULL": return v is None
    if op=="IS NOT NULL": return v is not None
    if v is None or (op!="IN" and val is None): return False
    if op=="IN": return any(_eq(v,x) for x in val if x is not None)
    if op=="=": return _eq(v,val)
    if op=="!=": return not _eq(v,val)
    try:
        if isinstance(v,bool) or isinstance(val,bool): return False
        if type(v)!=type(val) and not (isinstance(v,(int,float)) and isinstance(val,(int,float))): return False
        return {"<":v<val,"<=":v<=val,">":v>val,">=":v>=val}[op]
    except Exception:
        return False

def _eval_expr(expr, m):
    if isinstance(expr,str): return m[expr]
    tag=expr[0]
    if tag=="col": return m[expr[1]]
    if tag=="lit": return expr[1]
    if tag=="coalesce":
        for a in expr[1:]:
            v=_eval_expr(a,m)
            if v is not None: return v
        return None
    a=_eval_expr(expr[1],m); b=_eval_expr(expr[2],m)
    if a is None or b is None or isinstance(a,bool) or isinstance(b,bool) or not isinstance(a,(int,float)) or not isinstance(b,(int,float)): return None
    if tag=="add": return a+b
    if tag=="sub": return a-b
    if tag=="mul": return a*b
    if tag=="div": return None if b==0 else a/b
    raise AssertionError(tag)

def _cmp_vals(a,b):
    # ordering cmp for non-None: return -1,0,1
    if isinstance(a,bool) and isinstance(b,bool): return (a>b)-(a<b)
    if isinstance(a,(int,float)) and isinstance(b,(int,float)) and not isinstance(a,bool) and not isinstance(b,bool): return (a>b)-(a<b)
    if isinstance(a,str) and isinstance(b,str): return (a>b)-(a<b)
    return (repr(a)>repr(b))-(repr(a)<repr(b))

def _sort_key_cmp(rows, cols, order_by):
    import functools
    def cmp(r1,r2):
        for col,dir_ in order_by:
            a=r1[col]; b=r2[col]
            if a is None and b is None: continue
            if a is None: return -1 if dir_.upper()=="DESC" else 1
            if b is None: return 1 if dir_.upper()=="DESC" else -1
            c=_cmp_vals(a,b)
            if c: return -c if dir_.upper()=="DESC" else c
        for col in cols:
            if col in [c for c,_ in order_by]: continue
            a=r1[col]; b=r2[col]
            if a is None and b is None: continue
            if a is None: return 1
            if b is None: return -1
            c=_cmp_vals(a,b)
            if c: return c
        return 0
    return functools.cmp_to_key(cmp)

def _multiset(rows):
    return sorted(rows, key=lambda r: repr(sorted(r.items())))

def _bag_from_table(state, cols):
    return [ {c: row[c] for c in cols} for row in state.values() ]

class OracleTests(unittest.TestCase):
    def _check(self, e, view, expected):
        got = e.query_view(view)
        self.assertEqual(_multiset(got), _multiset(expected), f"view {view}: got {_multiset(got)} expected {_multiset(expected)}")
    def test_random_filter_project_distinct(self):
        rng=random.Random(42)
        e=IVMEngine(); e.create_table("t",["id","k","v"],"id")
        state={}
        def apply_ops(ops):
            for op in ops:
                if op[0]=="insert": state[op[2]["id"]]=dict(op[2])
                elif op[0]=="update": state[op[2]].update(op[3])
                elif op[0]=="delete": del state[op[2]]
            e.apply_batch(ops)
        # initial
        ops=[]
        for i in range(1,21):
            row={"id":i,"k":rng.choice([1,2,None]),"v":rng.choice([None,0,1,2,3,10])}
            state[i]=dict(row); ops.append(("insert","t",row))
        e.apply_batch(ops)
        e.create_view("f",{"op":"filter","source":"t","where":[("v",">=",2),("k","!=",2)]})
        e.create_view("p",{"op":"project","source":"t","columns":{"id":"id","k":"k","dbl":("mul","v",("lit",2)),"co":("coalesce","v",("lit",99))}})
        e.create_view("pk",{"op":"project","source":"p","columns":{"k":"k"}})
        e.create_view("d",{"op":"distinct","source":"pk"})
        for _ in range(60):
            ops=[]
            for _ in range(rng.randint(1,3)):
                r=rng.random()
                if r<0.4 and len(state)<30:
                    nid=max(state)+1 if state else 1
                    row={"id":nid,"k":rng.choice([1,2,None,3]),"v":rng.choice([None,0,1,2,3,10])}
                    ops.append(("insert","t",row))
                elif r<0.7 and state:
                    pk=rng.choice(list(state)); ops.append(("update","t",pk,{"v":rng.choice([None,0,1,2,3,10])}))
                elif state:
                    pk=rng.choice(list(state)); ops.append(("delete","t",pk))
            # ensure ops valid sequentially: regenerate if duplicate delete etc - use simple: only apply if simulation in state tracking works; we tracked after, but ops may delete then update same pk etc. To avoid invalid, restrict to one op per batch for random test
            ops=ops[:1]
            if not ops: continue
            # check validity against current state before apply
            op=ops[0]
            if op[0]=="insert" and op[2]["id"] in state: continue
            if op[0] in ("update","delete") and op[2] not in state: continue
            apply_ops(ops)
            # oracle filter
            exp_f=[row for row in state.values() if _pred(row["v"],">=",2) and _pred(row["k"],"!=",2)]
            self._check(e,"f",exp_f)
            exp_p=[{"id":r["id"],"k":r["k"],"dbl":_eval_expr(("mul","v",("lit",2)),r),"co":_eval_expr(("coalesce","v",("lit",99)),r)} for r in state.values()]
            self._check(e,"p",exp_p)
            exp_d=[]
            seen=set()
            for r in state.values():
                key=repr(r["k"])
                if key not in seen: seen.add(key); exp_d.append({"k":r["k"]})
            self._check(e,"d",exp_d)
    def test_random_join(self):
        rng=random.Random(7)
        e=IVMEngine()
        e.create_table("l",["id","k","lv"],"id"); e.create_table("r",["id","k","rv"],"id")
        L={}; R={}
        for i in range(1,11):
            L[i]={"id":i,"k":rng.choice([1,2,3,None]),"lv":i*10}; R[i]={"id":i,"k":rng.choice([1,2,3,None]),"rv":i*100}
        e.apply_batch([("insert","l",v) for v in L.values()]+[("insert","r",v) for v in R.values()])
        e.create_view("inner",{"op":"join","left":"l","right":"r","on":[("k","k")],"left_prefix":"l_","right_prefix":"r_"})
        e.create_view("leftj",{"op":"join","left":"l","right":"r","on":[("k","k")],"how":"left","left_prefix":"l_","right_prefix":"r_"})
        e.create_view("semi",{"op":"join","left":"l","right":"r","on":[("k","k")],"how":"semi","left_prefix":"l_"})
        e.create_view("anti",{"op":"join","left":"l","right":"r","on":[("k","k")],"how":"anti","left_prefix":"l_"})
        def oracle(how):
            out=[]
            for l in L.values():
                matches=[r for r in R.values() if l["k"] is not None and r["k"] is not None and _eq(l["k"],r["k"])]
                if how=="inner":
                    for r in matches: out.append({"l_id":l["id"],"l_k":l["k"],"l_lv":l["lv"],"r_id":r["id"],"r_k":r["k"],"r_rv":r["rv"]})
                elif how=="left":
                    if matches:
                        for r in matches: out.append({"l_id":l["id"],"l_k":l["k"],"l_lv":l["lv"],"r_id":r["id"],"r_k":r["k"],"r_rv":r["rv"]})
                    else: out.append({"l_id":l["id"],"l_k":l["k"],"l_lv":l["lv"],"r_id":None,"r_k":None,"r_rv":None})
                elif how=="semi":
                    if matches: out.append({"l_id":l["id"],"l_k":l["k"],"l_lv":l["lv"]})
                elif how=="anti":
                    if not matches: out.append({"l_id":l["id"],"l_k":l["k"],"l_lv":l["lv"]})
            return out
        for _ in range(50):
            # mutate one side
            if rng.random()<0.5:
                pk=rng.choice(list(L)); del L[pk]; e.apply_batch([("delete","l",pk)])
                nid=max(L)+1 if L else 1; row={"id":nid,"k":rng.choice([1,2,3,None]),"lv":nid*10}; L[nid]=row; e.apply_batch([("insert","l",row)])
            else:
                pk=rng.choice(list(R)); del R[pk]; e.apply_batch([("delete","r",pk)])
                nid=max(R)+1 if R else 1; row={"id":nid,"" if False else "k":rng.choice([1,2,3,None]),"rv":nid*100}; R[nid]=row; e.apply_batch([("insert","r",row)])
            self._check(e,"inner",oracle("inner"))
            self._check(e,"leftj",oracle("left"))
            self._check(e,"semi",oracle("semi"))
            self._check(e,"anti",oracle("anti"))
    def test_random_aggregate_window_topk(self):
        rng=random.Random(123)
        e=IVMEngine(); e.create_table("t",["id","g","v"],"id")
        state={}
        for i in range(1,16):
            row={"id":i,"g":rng.choice(["a","b",None]),"v":rng.choice([None,1,2,3,4])}; state[i]=row
        e.apply_batch([("insert","t",v) for v in state.values()])
        e.create_view("agg",{"op":"aggregate","source":"t","group_by":["g"],"aggs":{"cnt":("COUNT","*"),"c2":("COUNT","v"),"s":("SUM","v"),"avg":("AVG","v"),"mn":("MIN","v"),"mx":("MAX","v")}})
        e.create_view("w",{"op":"window","source":"t","partition_by":["g"],"order_by":[("v","ASC")],"windows":{"rn":("ROW_NUMBER",None),"rk":("RANK",None),"rs":("RUNNING_SUM","v"),"lagv":("LAG","v")}})
        e.create_view("tk",{"op":"top_k","source":"t","partition_by":["g"],"order_by":[("v","DESC")],"k":2})
        def oracle_agg():
            groups={}
            for r in state.values(): groups.setdefault(r["g"],[]).append(r)
            out=[]
            for g,rows in groups.items():
                vals=[r["v"] for r in rows if r["v"] is not None]
                out.append({"g":g,"cnt":len(rows),"c2":len(vals),"s":sum(vals) if vals else None,"avg":(sum(vals)/len(vals) if vals else None),"mn":min(vals) if vals else None,"mx":max(vals) if vals else None})
            return out
        def oracle_window():
            parts={}
            for r in state.values(): parts.setdefault(r["g"],[]).append(r)
            out=[]
            for rows in parts.values():
                s=sorted(rows, key=_sort_key_cmp(rows,["id","g","v"],[("v","ASC")]))
                run=0; cnt=0; prev_rank=None
                for i,r in enumerate(s):
                    if i==0 or r["v"]!=s[i-1]["v"] or (r["v"] is None)!=(s[i-1]["v"] is None):
                        # peer check using _eq / None
                        if i==0 or not (r["v"] is not None and s[i-1]["v"] is not None and _eq(r["v"],s[i-1]["v"])):
                            prev_rank=i+1
                    if r["v"] is not None: run+=r["v"]; cnt+=1
                    out.append({"id":r["id"],"g":r["g"],"v":r["v"],"rn":i+1,"rk":prev_rank,"rs":run if cnt else None,"lagv":s[i-1]["v"] if i else None})
            return out
        def oracle_tk():
            parts={}
            for r in state.values(): parts.setdefault(r["g"],[]).append(r)
            out=[]
            for rows in parts.values():
                s=sorted(rows, key=_sort_key_cmp(rows,["id","g","v"],[("v","DESC")]))
                out.extend(s[:2])
            return out
        for _ in range(40):
            pk=rng.choice(list(state))
            # update v
            state[pk]["v"]=rng.choice([None,1,2,3,4,5])
            e.apply_batch([("update","t",pk,{"v":state[pk]["v"]})])
            self._check(e,"agg",oracle_agg())
            self._check(e,"w",oracle_window())
            self._check(e,"tk",oracle_tk())
    def test_random_recursive(self):
        rng=random.Random(99)
        e=IVMEngine()
        e.create_table("base",["node"],"node"); e.create_table("edges",["eid","frm","to"],"eid")
        base={"A"}; edges={}  # eid->(frm,to)
        eid=1
        ops=[("insert","base",{"node":"A"})]
        for frm,to in [("A","B"),("B","C"),("C","A"),("A","D"),("D","B")]:
            ops.append(("insert","edges",{"eid":eid,"frm":frm,"to":to})); edges[eid]=(frm,to); eid+=1
        e.apply_batch(ops)
        e.create_view("reach",{"op":"recursive_union","base":"base","step_right":"edges","on":[("node","frm")],"project":{"node":("col","step_to")}})
        def oracle():
            R=set(base)
            changed=True
            while changed:
                changed=False
                for frm,to in edges.values():
                    if frm in R and to not in R: R.add(to); changed=True
            return [{"node":x} for x in R]
        self._check(e,"reach",oracle())
        for _ in range(30):
            if rng.random()<0.5 and edges:
                k=rng.choice(list(edges)); del edges[k]; e.apply_batch([("delete","edges",k)])
            else:
                frm=rng.choice(["A","B","C","D","E"]); to=rng.choice(["A","B","C","D","E"])
                edges[eid]=(frm,to); e.apply_batch([("insert","edges",{"eid":eid,"frm":frm,"to":to})]); eid+=1
            self._check(e,"reach",oracle())

class ScaleTests(unittest.TestCase):
    def test_scale_filter_project_distinct_and_agg_extremes(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        t0=time.time()
        e.apply_batch([("insert","t",{"id":i,"v":i%1000}) for i in range(50000)])
        e.create_view("f",{"op":"filter","source":"t","where":[("v",">=",500)]})
        e.create_view("p",{"op":"project","source":"f","columns":{"id":"id","v2":("mul","v",("lit",2))}})
        e.create_view("d",{"op":"distinct","source":"p"})
        e.create_view("agg",{"op":"aggregate","source":"t","group_by":[],"aggs":{"mn":("MIN","v"),"mx":("MAX","v"),"cnt":("COUNT","*"),"s":("SUM","v")}})
        # delete extremes repeatedly (v=0 is id 0,1000,... v=999 id 999 etc)
        for pk in range(0,500,10):
            e.apply_batch([("delete","t",pk)])
        elapsed=time.time()-t0
        print(f"scale filter/project/distinct+agg elapsed={elapsed:.2f}s")
        self.assertLess(elapsed, 15)
        self.assertEqual(e.query_view("agg")[0]["cnt"], 50000-50)
    def test_scale_topk_deletions(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"v":i}) for i in range(30000)])
        e.create_view("tk",{"op":"top_k","source":"t","partition_by":[],"order_by":[("v","DESC")],"k":10})
        t0=time.time()
        # delete current #1 (max v) 200 times
        for _ in range(200):
            rows=e.query_view("tk", order_by=[("v","DESC")])
            top_id=rows[0]["id"]
            e.apply_batch([("delete","t",top_id)])
        elapsed=time.time()-t0
        print(f"scale topk 200 #1 deletions elapsed={elapsed:.2f}s")
        self.assertLess(elapsed, 10)
        self.assertEqual(len(e.query_view("tk")),10)
    def test_scale_join(self):
        e=IVMEngine(); e.create_table("l",["id","k"],"id"); e.create_table("r",["id","k"],"id")
        e.apply_batch([("insert","l",{"id":i,"k":i%1000}) for i in range(30000)]+[("insert","r",{"id":i,"k":i%1000}) for i in range(30000)])
        t0=time.time()
        e.create_view("j",{"op":"join","left":"l","right":"r","on":[("k","k")],"left_prefix":"l_","right_prefix":"r_"})
        # single row mutations on right
        for i in range(100):
            e.apply_batch([("update","r",i,{"k":(i+1)%1000})])
        print(f"scale join elapsed={time.time()-t0:.2f}s")
        self.assertLess(time.time()-t0, 10)
    def test_scale_window_partitions(self):
        e=IVMEngine(); e.create_table("t",["id","g","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"g":i%500,"v":i}) for i in range(20000)])
        e.create_view("w",{"op":"window","source":"t","partition_by":["g"],"order_by":[("v","ASC")],"windows":{"rn":("ROW_NUMBER",None)}})
        t0=time.time()
        for i in range(200):
            e.apply_batch([("update","t",i,{"v":i+100000})])
        print(f"scale window elapsed={time.time()-t0:.2f}s")
        self.assertLess(time.time()-t0, 10)
    def test_scale_recursive(self):
        e=IVMEngine(); e.create_table("base",["node"],"node"); e.create_table("edges",["eid","frm","to"],"eid")
        ops=[("insert","base",{"node":0})]
        for i in range(2000):
            ops.append(("insert","edges",{"eid":i,"frm":i,"to":i+1}))
        e.apply_batch(ops)
        e.create_view("reach",{"op":"recursive_union","base":"base","step_right":"edges","on":[("node","frm")],"project":{"node":("col","step_to")}})
        self.assertEqual(len(e.query_view("reach")),2001)  # base 0 plus 1..2000
        t0=time.time()
        for i in range(100):
            e.apply_batch([("delete","edges",i),("insert","edges",{"eid":2000+i,"frm":i,"to":i+1})])
        print(f"scale recursive elapsed={time.time()-t0:.2f}s")
        self.assertLess(time.time()-t0, 10)

if __name__=="__main__":
    unittest.main()
