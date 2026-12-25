import unittest, random, time
from collections import Counter
from ivm_engine import IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError

def multiset(rows):
    return Counter(tuple(sorted(r.items())) for r in rows)  # not used much

def canon_rows(rows):
    return Counter(tuple(r.values()) for r in rows)

class TestBasics(unittest.TestCase):
    def test_create_table_errors(self):
        e=IVMEngine()
        with self.assertRaises(SchemaError): e.create_table("", ["id"], "id")
        e.create_table("t", ["id","v"], "id")
        with self.assertRaises(SchemaError): e.create_table("t", ["id"], "id")
        with self.assertRaises(SchemaError): e.create_table("u", [], "id")
        with self.assertRaises(SchemaError): e.create_table("u", ["id","id"], "id")
        with self.assertRaises(SchemaError): e.create_table("u", ["id"], "nope")
        self.assertEqual(e.table_columns("t"), ["id","v"])
        with self.assertRaises(SchemaError): e.table_columns("nope")

    def test_batch_versions_and_atomicity(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        self.assertEqual(e.apply_batch([]),1)
        self.assertEqual(e.apply_batch([("insert","t",{"id":1,"v":10})]),2)
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"id":1,"v":99}),("insert","t",{"id":2,"v":2})])
        # version unchanged, id2 not inserted
        self.assertEqual(e.apply_batch([]),3)
        with self.assertRaises(ConstraintError): e.apply_batch([("delete","t",99)])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"v":1})])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"id":None,"v":1})])
        with self.assertRaises(SchemaError): e.apply_batch([("insert","t",{"id":5,"zz":1})])
        with self.assertRaises(SchemaError): e.apply_batch([("bogus","t",1)])
        with self.assertRaises(ConstraintError): e.apply_batch([("update","t",1,{"id":2})])
        e.create_view("f",{"op":"filter","source":"t","where":[("v",">",5)]})
        self.assertEqual(e.query_view("f"),[{"id":1,"v":10}])
        # insert+delete same pk in one batch = no change, version increments
        self.assertEqual(e.apply_batch([("insert","t",{"id":9,"v":99}),("delete","t",9)]),4)
        self.assertEqual(e.query_view("f"),[{"id":1,"v":10}])
        # defensive copy
        rows=e.query_view("f"); rows[0]["v"]=999
        self.assertEqual(e.query_view("f"),[{"id":1,"v":10}])
        # missing non-pk defaults None
        e.apply_batch([("insert","t",{"id":3})])
        e.create_view("allv",{"op":"project","source":"t","columns":{"id":"id","v":"v"}})
        self.assertIn({"id":3,"v":None}, e.query_view("allv"))

    def test_filter_null_semantics(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"v":None}),("insert","t",{"id":2,"v":5}),("insert","t",{"id":3,"v":10})])
        e.create_view("neq",{"op":"filter","source":"t","where":[("v","!=",5)]})
        self.assertEqual([r["id"] for r in e.query_view("neq")],[3])  # None excluded, =5 excluded
        e.create_view("isnull",{"op":"filter","source":"t","where":[("v","IS NULL",None)]})
        self.assertEqual([r["id"] for r in e.query_view("isnull")],[1])
        e.create_view("in_",{"op":"filter","source":"t","where":[("v","IN",[5,10])]})
        self.assertEqual(sorted(r["id"] for r in e.query_view("in_")),[2,3])
        with self.assertRaises(SchemaError): e.create_view("bad",{"op":"filter","source":"t","where":[("v","IN",5)]})
        with self.assertRaises(SchemaError): e.create_view("bad2",{"op":"filter","source":"t","where":[("v","~",5)]})

    def test_project_exprs(self):
        e=IVMEngine(); e.create_table("t",["id","a","b"],"id")
        e.apply_batch([("insert","t",{"id":1,"a":10,"b":0}),("insert","t",{"id":2,"a":None,"b":2}),("insert","t",{"id":3,"a":7,"b":2})])
        e.create_view("p",{"op":"project","source":"t","columns":{"id":"id","s":("add","a","b"),"d":("div","a","b"),"c":("coalesce","a","b"),"lit":("lit",42)}})
        rows={r["id"]:r for r in e.query_view("p")}
        self.assertEqual(rows[1]["d"],None)  # div by 0
        self.assertEqual(rows[1]["s"],10)
        self.assertEqual(rows[2]["s"],None); self.assertEqual(rows[2]["c"],2)
        self.assertEqual(rows[3]["d"],3.5)
        with self.assertRaises(SchemaError): e.create_view("bad",{"op":"project","source":"t","columns":{"x":"nope"}})

    def test_distinct_and_bool_int(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"v":1}),("insert","t",{"id":2,"v":1.0}),("insert","t",{"id":3,"v":True})])
        e.create_view("d",{"op":"project","source":"t","columns":{"v":"v"}})
        e.create_view("dist",{"op":"distinct","source":"d"})
        # 1 and 1.0 collapse, True distinct
        self.assertEqual(len(e.query_view("dist")),2)
        e.apply_batch([("delete","t",1)])
        # 1.0 still present
        self.assertEqual(len(e.query_view("dist")),2)
        e.apply_batch([("delete","t",2)])
        self.assertEqual(len(e.query_view("dist")),1)

    def test_join_all_hows(self):
        e=IVMEngine()
        e.create_table("l",["id","k","x"],"id"); e.create_table("r",["id","k","y"],"id")
        e.apply_batch([("insert","l",{"id":1,"k":1,"x":10}),("insert","l",{"id":2,"k":None,"x":20}),("insert","l",{"id":3,"k":2,"x":30})])
        e.apply_batch([("insert","r",{"id":1,"k":1,"y":100}),("insert","r",{"id":2,"k":2,"y":200}),("insert","r",{"id":3,"k":2,"y":300})])
        for how in ("inner","left","semi","anti"):
            e.create_view("j_"+how,{"op":"join","left":"l","right":"r","on":[("k","k")],"how":how,"left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("j_inner")),3)  # 1*1 + 1*2
        self.assertEqual(len(e.query_view("j_left")),4)   # + None padding
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("j_semi")),[1,3])
        self.assertEqual([r["l_id"] for r in e.query_view("j_anti")],[2])  # None key emitted
        # insert matching right flips anti/semi and left padding
        e.apply_batch([("insert","r",{"id":4,"k":None,"y":999})])
        self.assertEqual([r["l_id"] for r in e.query_view("j_anti")],[2])
        e.apply_batch([("delete","r",1)])
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("j_semi")),[3])
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("j_anti")),[1,2])
        with self.assertRaises(SchemaError):
            e.create_view("coll",{"op":"join","left":"l","right":"r","on":[("k","k")]})  # id collision
        # self-join
        e.create_view("sj",{"op":"join","left":"l","right":"l","on":[("k","k")],"left_prefix":"a_","right_prefix":"b_"})
        self.assertEqual(len(e.query_view("sj")),2)

    def test_aggregate(self):
        e=IVMEngine(); e.create_table("t",["id","g","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"g":"a","v":10}),("insert","t",{"id":2,"g":"a","v":None}),("insert","t",{"id":3,"g":"b","v":30})])
        e.create_view("agg",{"op":"aggregate","source":"t","group_by":["g"],"aggs":{"c":("COUNT","*"),"cv":("COUNT","v"),"s":("SUM","v"),"av":("AVG","v"),"mn":("MIN","v"),"mx":("MAX","v")},"having":[("c",">",1)]})
        rows={r["g"]:r for r in e.query_view("agg")}
        self.assertEqual(set(rows),{"a"})
        self.assertEqual(rows["a"]["cv"],1); self.assertEqual(rows["a"]["s"],10)
        # global aggregate on empty
        e.create_table("empty",["id","v"],"id")
        e.create_view("gagg",{"op":"aggregate","source":"empty","group_by":[],"aggs":{"c":("COUNT","*"),"s":("SUM","v"),"mn":("MIN","v")}})
        self.assertEqual(e.query_view("gagg"),[{"c":0,"s":None,"mn":None}])
        e.apply_batch([("delete","t",3)])
        self.assertEqual(len(e.query_view("agg")),1)

    def test_union_all(self):
        e=IVMEngine(); e.create_table("a",["id","v"],"id"); e.create_table("b",["id","v"],"id")
        e.apply_batch([("insert","a",{"id":1,"v":1}),("insert","b",{"id":1,"v":1}),("insert","b",{"id":2,"v":2})])
        e.create_view("u",{"op":"union_all","sources":["a","b"]})
        self.assertEqual(len(e.query_view("u")),3)
        e.apply_batch([("delete","b",1)])
        self.assertEqual(len(e.query_view("u")),2)
        e.create_table("c",["id","w"],"id")
        with self.assertRaises(SchemaError): e.create_view("bad",{"op":"union_all","sources":["a","c"]})

    def test_window(self):
        e=IVMEngine(); e.create_table("t",["id","g","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"g":"a","v":10}),("insert","t",{"id":2,"g":"a","v":10}),("insert","t",{"id":3,"g":"a","v":30}),("insert","t",{"id":4,"g":"b","v":5})])
        e.create_view("w",{"op":"window","source":"t","partition_by":["g"],"order_by":[("v","ASC")],"windows":{"rn":("ROW_NUMBER",None),"rk":("RANK",None),"dr":("DENSE_RANK",None),"rs":("RUNNING_SUM","v"),"lag":("LAG","v"),"lead":("LEAD","v")}})
        rows=sorted(e.query_view("w"), key=lambda r:(r["g"],r["rn"]))
        self.assertEqual([r["rk"] for r in rows if r["g"]=="a"],[1,1,3])
        self.assertEqual([r["dr"] for r in rows if r["g"]=="a"],[1,1,2])
        self.assertEqual([r["rs"] for r in rows if r["g"]=="a"],[10,20,50])
        self.assertEqual(rows[0]["lag"],None); self.assertEqual(rows[0]["lead"],10)
        e.apply_batch([("update","t",4,{"g":"a","v":20})])
        rows=sorted(e.query_view("w"), key=lambda r:(r["g"],r["rn"]))
        self.assertEqual(len([r for r in rows if r["g"]=="a"]),4)
        self.assertEqual(len([r for r in rows if r["g"]=="b"]),0)

    def test_topk_promotion(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"v":i}) for i in range(1,21)])
        e.create_view("tk",{"op":"top_k","source":"t","partition_by":[],"order_by":[("v","DESC")],"k":3})
        self.assertEqual([r["id"] for r in e.query_view("tk",order_by=[("v","DESC")])],[20,19,18])
        e.apply_batch([("delete","t",20)])
        self.assertEqual([r["id"] for r in e.query_view("tk",order_by=[("v","DESC")])],[19,18,17])
        with self.assertRaises(SchemaError): e.create_view("bad",{"op":"top_k","source":"t","partition_by":[],"order_by":[("v","DESC")],"k":-1})

    def test_recursive_cycle_dred(self):
        e=IVMEngine(); e.create_table("base",["id"],"id"); e.create_table("edges",["id","a","b"],"id")
        e.apply_batch([("insert","base",{"id":"A"}),("insert","edges",{"id":1,"a":"A","b":"B"}),("insert","edges",{"id":2,"a":"B","b":"A"}),("insert","edges",{"id":3,"a":"B","b":"C"})])
        e.create_view("reach",{"op":"recursive_union","base":"base","step_right":"edges","on":[("id","a")],"project":{"id":("col","step_b")},"rec_prefix":"rec_","step_prefix":"step_"})
        self.assertEqual({r["id"] for r in e.query_view("reach")},{"A","B","C"})
        # alternate path: add base B as well, delete A -> B,C remain
        e.apply_batch([("insert","base",{"id":"B"})])
        e.apply_batch([("delete","base","A")])
        self.assertEqual({r["id"] for r in e.query_view("reach")},{"B","C","A"})  # B->A via edge
        e.apply_batch([("delete","edges",2),("delete","edges",3)])
        # only B remains
        self.assertEqual({r["id"] for r in e.query_view("reach")},{"B"})
        # self-loop
        e.create_table("base2",["id"],"id"); e.create_table("e2",["a","b"],"a")
        e.apply_batch([("insert","base2",{"id":"X"}),("insert","e2",{"a":"X","b":"X"})])
        e.create_view("r2",{"op":"recursive_union","base":"base2","step_right":"e2","on":[("id","a")],"project":{"id":("col","step_b")}})
        self.assertEqual({r["id"] for r in e.query_view("r2")},{"X"})
        e.apply_batch([("delete","base2","X")])
        self.assertEqual(e.query_view("r2"),[])

    def test_subscriptions_diamond_and_atomicity(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"v":10}),("insert","t",{"id":2,"v":20})])
        e.create_view("a",{"op":"filter","source":"t","where":[("v",">",5)]})
        e.create_view("b",{"op":"project","source":"t","columns":{"id":"id","v":"v"}})
        e.create_view("u",{"op":"union_all","sources":["a","b"]})
        events=[]
        e.subscribe("a", lambda name,pairs: events.append((name,pairs)))
        e.subscribe("u", lambda name,pairs: events.append((name,pairs)))
        e.apply_batch([("insert","t",{"id":3,"v":30})])
        names=[n for n,_ in events]
        self.assertIn("a",names); self.assertIn("u",names)
        self.assertLess(names.index("a"), names.index("u"))
        # coalesced: insert+delete net zero -> no event
        events.clear()
        e.apply_batch([("insert","t",{"id":9,"v":99}),("delete","t",9)])
        self.assertEqual(events,[])
        # failed batch -> no events
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"id":3,"v":1})])
        self.assertEqual(events,[])
        sid=e.subscribe("a", lambda n,p: None)
        e.unsubscribe(sid)
        with self.assertRaises(KeyError): e.unsubscribe(sid)

    def test_drop_view(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.create_view("a",{"op":"filter","source":"t","where":[("v",">",0)]})
        e.create_view("b",{"op":"project","source":"a","columns":{"id":"id"}})
        with self.assertRaises(DependencyError): e.drop_view("a")
        with self.assertRaises(SchemaError): e.drop_view("nope")
        e.drop_view("b"); e.drop_view("a")

    def test_query_order_and_limit(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"v":None}),("insert","t",{"id":2,"v":5}),("insert","t",{"id":3,"v":10})])
        e.create_view("f",{"op":"filter","source":"t","where":[]})
        # ASC None last
        self.assertEqual([r["id"] for r in e.query_view("f",order_by=[("v","ASC")])],[2,3,1])
        self.assertEqual([r["id"] for r in e.query_view("f",order_by=[("v","DESC")])],[1,3,2])
        self.assertEqual(len(e.query_view("f",limit=2)),2)
        with self.assertRaises(SchemaError): e.query_view("f",limit=-1)
        with self.assertRaises(SchemaError): e.query_view("f",order_by=[("nope","ASC")])

class TestOracle(unittest.TestCase):
    # Naive recompute for filter/project/distinct/join/aggregate/union/window/top_k from base state tracked in test
    def naive(self, spec, tables, views):
        # tables: name->list of dict rows ; views computed recursively via spec map
        def get_rows(name):
            if name in tables: return [dict(r) for r in tables[name]]
            return self.naive(self._specs[name], tables, views)
        op=spec["op"]
        if op=="filter":
            cols=self._cols(spec["source"])
            return [r for r in get_rows(spec["source"]) if all(self._pred(r[c],o,v) for c,o,v in spec["where"])]
        if op=="project":
            out=[]
            for r in get_rows(spec["source"]):
                out.append({k:self._expr(e,r) for k,e in spec["columns"].items()})
            return out
        if op=="distinct":
            seen=[]; 
            for r in get_rows(spec["source"]):
                if r not in seen: seen.append(r)
            return seen
        if op=="join":
            L=get_rows(spec["left"]); R=get_rows(spec["right"]); how=spec.get("how","inner")
            lp=spec.get("left_prefix",""); rp=spec.get("right_prefix","")
            out=[]
            for l in L:
                matched=[r for r in R if all(l[lc] is not None and r[rc] is not None and self._eq(l[lc],r[rc]) for lc,rc in spec["on"])]
                if how=="inner":
                    for r in matched: out.append({lp+k:v for k,v in l.items()} | {rp+k:v for k,v in r.items()})
                elif how=="left":
                    if matched:
                        for r in matched: out.append({lp+k:v for k,v in l.items()} | {rp+k:v for k,v in r.items()})
                    else: out.append({lp+k:v for k,v in l.items()} | {rp+k:None for k in get_rows(spec["right"])[0].keys()} if get_rows(spec["right"]) else {lp+k:v for k,v in l.items()})
                elif how=="semi":
                    if matched: out.append({lp+k:v for k,v in l.items()})
                elif how=="anti":
                    if not matched: out.append({lp+k:v for k,v in l.items()})
            # fix left when right empty: need r cols
            if how=="left" and not get_rows(spec["right"]):
                pass
            return out
        if op=="aggregate":
            rows=get_rows(spec["source"]); gb=spec.get("group_by",[])
            groups={}
            for r in rows: groups.setdefault(tuple(r[c] for c in gb),[]).append(r)
            if not gb and not groups: groups[()]=[]
            out=[]
            for gk,gr in groups.items():
                if gb and not gr: continue
                row={c:gk[i] for i,c in enumerate(gb)}
                for outc,(func,col) in spec["aggs"].items():
                    if func=="COUNT" and col=="*": row[outc]=len(gr)
                    elif func=="COUNT": row[outc]=sum(1 for r in gr if r[col] is not None)
                    elif func=="SUM": vals=[r[col] for r in gr if r[col] is not None]; row[outc]=sum(vals) if vals else None
                    elif func=="AVG": vals=[r[col] for r in gr if r[col] is not None]; row[outc]=sum(vals)/len(vals) if vals else None
                    elif func=="MIN": vals=[r[col] for r in gr if r[col] is not None]; row[outc]=min(vals) if vals else None
                    elif func=="MAX": vals=[r[col] for r in gr if r[col] is not None]; row[outc]=max(vals) if vals else None
                if spec.get("having") and not all(self._pred(row[c],o,v) for c,o,v in spec["having"]): continue
                out.append(row)
            return out
        if op=="union_all":
            out=[]
            for s in spec["sources"]: out+=get_rows(s)
            return out
        if op=="window":
            rows=get_rows(spec["source"]); cols=self._cols(spec["source"])
            parts={}
            for r in rows: parts.setdefault(tuple(r[c] for c in spec["partition_by"]),[]).append(r)
            out=[]
            for pk,pr in parts.items():
                pr=sorted(pr, key=lambda r: tuple(self._sort_key(r[c],d) for c,d in spec["order_by"]) + tuple(self._sort_key(r[c],"ASC") for c in cols if c not in [x for x,_ in spec["order_by"]]))
                # This sort key approximation only for our test data (numeric/str, None handled crudely) - use engine ordering via sorted with custom? Accept numeric only in oracle test
                for i,r in enumerate(pr):
                    nr=dict(r)
                    for oc,(func,col) in spec["windows"].items():
                        if func=="ROW_NUMBER": nr[oc]=i+1
                        elif func=="RANK":
                            # competition rank: first index with this order key, +1
                            key=tuple(r[c] for c,_ in spec["order_by"])
                            first=next(j for j,x in enumerate(pr) if tuple(x[c] for c,_ in spec["order_by"])==key)
                            nr[oc]=first+1
                        elif func=="DENSE_RANK":
                            keys=set(tuple(x[c] for c,_ in spec["order_by"]) for x in pr[:i+1]); nr[oc]=len(keys)
                        elif func=="RUNNING_SUM":
                            vals=[x[col] for x in pr[:i+1] if x[col] is not None]; nr[oc]=sum(vals) if vals else None
                        elif func=="LAG": nr[oc]=pr[i-1][col] if i>0 else None
                        elif func=="LEAD": nr[oc]=pr[i+1][col] if i+1<len(pr) else None
                    out.append(nr)
            return out
        if op=="top_k":
            rows=get_rows(spec["source"]); parts={}
            for r in rows: parts.setdefault(tuple(r[c] for c in spec["partition_by"]),[]).append(r)
            out=[]
            for pr in parts.values():
                # sort by order_by only (test data unique enough)
                pr=sorted(pr, key=lambda r: tuple(self._sort_key(r[c],d) for c,d in spec["order_by"]))
                out+=pr[:spec["k"]]
            return out
        raise AssertionError(op)
    def _cols(self,name):
        return self._table_cols[name] if name in self._table_cols else self._view_cols[name]
    def _eq(self,a,b):
        if isinstance(a,bool) or isinstance(b,bool): return isinstance(a,bool) and isinstance(b,bool) and a==b
        if isinstance(a,(int,float)) and isinstance(b,(int,float)): return a==b
        return a==b
    def _pred(self,v,op,val):
        if op=="IS NULL": return v is None
        if op=="IS NOT NULL": return v is not None
        if v is None or val is None: return False
        if op=="IN": return any(self._eq(v,e) for e in val)
        if op=="=": return self._eq(v,val)
        if op=="!=": return not self._eq(v,val)
        if isinstance(v,bool) or isinstance(val,bool): return False
        return {"<":v<val,"<=":v<=val,">":v>val,">=":v>=val}[op]
    def _expr(self,e,r):
        if isinstance(e,str): return r[e]
        if e[0]=="col": return r[e[1]]
        if e[0]=="lit": return e[1]
        if e[0] in ("add","sub","mul","div"):
            a=self._expr(e[1],r); b=self._expr(e[2],r)
            if a is None or b is None: return None
            if e[0]=="add": return a+b
            if e[0]=="sub": return a-b
            if e[0]=="mul": return a*b
            return None if b==0 else a/b
        if e[0]=="coalesce":
            for x in e[1:]:
                v=self._expr(x,r)
                if v is not None: return v
            return None
    def _sort_key(self,v,d):
        # numeric only in oracle tests; None last ASC first DESC handled by sentinel
        if v is None: return (1,0) if d=="ASC" else (-1,0)
        return (0,-v) if d=="DESC" else (0,v)

    def test_randomized_oracle(self):
        rng=random.Random(42)
        e=IVMEngine()
        e.create_table("t1",["id","g","v"],"id"); e.create_table("t2",["id","k","v"],"id")
        self._table_cols={"t1":["id","g","v"],"t2":["id","k","v"]}
        tables={"t1":{},"t2":{}}
        def insert(table,row):
            tables[table][row["id"]]=dict(row)
            e.apply_batch([("insert",table,dict(row))])
        # initial data
        for i in range(1,11):
            insert("t1",{"id":i,"g":rng.choice(["a","b","c"]),"v":rng.choice([None,1,2,3,10,20])})
        for i in range(1,7):
            insert("t2",{"id":i,"k":rng.choice([1,2,3,None]),"v":rng.randint(0,20)})
        specs={
            "f":{"op":"filter","source":"t1","where":[("v",">=",3)]},
            "p":{"op":"project","source":"t1","columns":{"id":"id","g":"g","v2":("add","v",("lit",1)),"c":("coalesce","v",("lit",99))}},
            "d":{"op":"distinct","source":"p"},
            "j":{"op":"join","left":"t1","right":"t2","on":[("id","k")],"how":"inner","left_prefix":"l_","right_prefix":"r_"},
            "jl":{"op":"join","left":"t1","right":"t2","on":[("id","k")],"how":"left","left_prefix":"l_","right_prefix":"r_"},
            "agg":{"op":"aggregate","source":"t1","group_by":["g"],"aggs":{"cnt":("COUNT","*"),"s":("SUM","v"),"mn":("MIN","v"),"mx":("MAX","v"),"av":("AVG","v")}},
            "u":{"op":"union_all","sources":["f","p"]},  # schemas differ! skip - replaced below
        }
        # union needs same schema: use two filters on t1
        specs["u"]={"op":"union_all","sources":["f","f2"]}
        specs["f2"]={"op":"filter","source":"t1","where":[("v","<",10)]}
        specs["w"]={"op":"window","source":"t1","partition_by":["g"],"order_by":[("v","ASC")],"windows":{"rn":("ROW_NUMBER",None),"rk":("RANK",None),"rs":("RUNNING_SUM","v"),"lag":("LAG","v"),"lead":("LEAD","v")}}
        specs["tk"]={"op":"top_k","source":"t1","partition_by":["g"],"order_by":[("v","DESC")],"k":2}
        # p columns differ, distinct on p fine. f2 before u creation order matters
        order=["f","f2","p","d","j","jl","agg","u","w","tk"]
        self._specs=specs; self._view_cols={}
        for name in order:
            e.create_view(name,specs[name])
            # compute view cols via engine
            self._view_cols[name]=e.view_columns(name)
        def check_all():
            for name in order:
                exp=self.naive(specs[name], {k:list(v.values()) for k,v in tables.items()}, None)
                got=e.query_view(name)
                # compare as multisets of tuples in view column order
                cols=e.view_columns(name)
                exp_t=Counter(tuple(r[c] for c in cols) for r in exp)
                got_t=Counter(tuple(r[c] for c in cols) for r in got)
                self.assertEqual(exp_t,got_t, f"mismatch {name}: exp={exp_t} got={got_t}")
        check_all()
        # random mutations
        next_id=100
        for _ in range(60):
            action=rng.choice(["insert","update","delete"])
            if action=="insert" or not tables["t1"]:
                row={"id":next_id,"g":rng.choice(["a","b","c"]),"v":rng.choice([None,1,2,3,10,20])}
                next_id+=1; insert("t1",row)
            elif action=="update":
                pk=rng.choice(list(tables["t1"].keys()))
                upd={"v":rng.choice([None,1,5,15])}
                e.apply_batch([("update","t1",pk,upd)]); tables["t1"][pk].update(upd)
            else:
                pk=rng.choice(list(tables["t1"].keys()))
                e.apply_batch([("delete","t1",pk)]); del tables["t1"][pk]
            check_all()

class TestScale(unittest.TestCase):
    def test_filter_project_distinct_scale(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"v":i%100}) for i in range(5000)])
        e.create_view("f",{"op":"filter","source":"t","where":[("v",">",50)]})
        e.create_view("p",{"op":"project","source":"f","columns":{"v":"v"}})
        e.create_view("d",{"op":"distinct","source":"p"})
        start=time.time()
        for i in range(200):
            e.apply_batch([("update","t",i,{"v":i%100})])
        elapsed=time.time()-start
        self.assertLess(elapsed, 5.0)
        self.assertEqual(len(e.query_view("d")),49)

    def test_global_min_max_extreme_deletion(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"v":i}) for i in range(5000)])
        e.create_view("agg",{"op":"aggregate","source":"t","group_by":[],"aggs":{"mn":("MIN","v"),"mx":("MAX","v"),"c":("COUNT","*")}})
        start=time.time()
        for i in range(200):
            e.apply_batch([("delete","t",i)])
        elapsed=time.time()-start
        self.assertLess(elapsed,5.0)
        row=e.query_view("agg")[0]
        self.assertEqual(row["mn"],200); self.assertEqual(row["mx"],4999); self.assertEqual(row["c"],4800)

    def test_topk_1_deletion_promotion_scale(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"v":i}) for i in range(3000)])
        e.create_view("tk",{"op":"top_k","source":"t","partition_by":[],"order_by":[("v","DESC")],"k":10})
        start=time.time()
        for i in range(2999,2899,-1):
            e.apply_batch([("delete","t",i)])
        elapsed=time.time()-start
        self.assertLess(elapsed,5.0)
        self.assertEqual([r["id"] for r in e.query_view("tk",order_by=[("v","DESC")])],list(range(2899,2889,-1)))

    def test_window_partitioned_scale(self):
        e=IVMEngine(); e.create_table("t",["id","g","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"g":i%100,"v":i}) for i in range(2000)])
        e.create_view("w",{"op":"window","source":"t","partition_by":["g"],"order_by":[("v","ASC")],"windows":{"rn":("ROW_NUMBER",None)}})
        start=time.time()
        for i in range(100):
            e.apply_batch([("update","t",i,{"v":i+10000})])
        self.assertLess(time.time()-start,5.0)

if __name__=="__main__":
    unittest.main()
