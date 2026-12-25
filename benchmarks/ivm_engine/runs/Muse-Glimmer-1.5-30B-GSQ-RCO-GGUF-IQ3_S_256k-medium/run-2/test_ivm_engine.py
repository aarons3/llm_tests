import unittest, random, time, copy
from collections import Counter, defaultdict
from ivm_engine import *

def norm(rows):
    # canonical multiset ignoring int/float distinction? Use repr-based but bool distinct
    def ck(v):
        if isinstance(v,bool): return ('b',v)
        if isinstance(v,(int,float)): return ('n', float(v))
        return (type(v).__name__, v)
    return Counter(tuple(ck(v) for v in r.values()) for r in rows)

def rows_as_tuples(rows, cols): return Counter(tuple(r[c] for c in cols) for r in rows)

# ---- brute force helpers (independent oracle) ----
def pred_ok(v, op, ref):
    if op=="IS NULL": return v is None
    if op=="IS NOT NULL": return v is not None
    if v is None or ref is None: return False
    if op=="IN": return any(v==x and type(v)==type(x) or (isinstance(v,(int,float)) and not isinstance(v,bool) and isinstance(x,(int,float)) and not isinstance(x,bool) and v==x) for x in ref)
    if op=="=": return v==ref and (isinstance(v,bool)==isinstance(ref,bool))
    if op=="!=": return not (v==ref and (isinstance(v,bool)==isinstance(ref,bool)))
    if op=="<": return v<ref
    if op=="<=": return v<=ref
    if op==">": return v>ref
    if op==">=": return v>=ref

class TestBasics(unittest.TestCase):
    def test_versions_atomicity(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        self.assertEqual(e.apply_batch([]),1)
        e.apply_batch([("insert","t",{"id":1,"x":1})])
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert","t",{"id":2,"x":2}),("insert","t",{"id":1,"x":9})])
        # version unchanged, row 2 absent
        self.assertEqual(e.apply_batch([]),3)  # was 2, failed batch didn't increment
        with self.assertRaises(ConstraintError): e.apply_batch([("delete","t",99)])
        with self.assertRaises(SchemaError): e.apply_batch([("bogus","t",1)])
        with self.assertRaises(SchemaError): e.apply_batch([("insert","t",{"id":3,"nope":1})])
    def test_schema_errors(self):
        e=IVMEngine()
        with self.assertRaises(SchemaError): e.create_table("",["id"],"id")
        with self.assertRaises(SchemaError): e.create_table("t",[],"id")
        with self.assertRaises(SchemaError): e.create_table("t",["id","id"],"id")
        e.create_table("t",["id"],"id")
        with self.assertRaises(SchemaError): e.create_table("t",["id"],"id")
        with self.assertRaises(SchemaError): e.table_columns("nope")
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{})])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"id":None})])
    def test_update_pk_and_defensive(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        row={"id":1,"x":1}; e.apply_batch([("insert","t",row)])
        row["x"]=999
        e.create_view("v",{"op":"filter","source":"t","where":[("x",">",0)]})
        self.assertEqual(e.query_view("v")[0]["x"],1)
        with self.assertRaises(ConstraintError): e.apply_batch([("update","t",1,{"id":2})])
        e.apply_batch([("update","t",1,{"x":5})])
        self.assertEqual(e.query_view("v")[0]["x"],5)
        out=e.query_view("v"); out[0]["x"]=0
        self.assertEqual(e.query_view("v")[0]["x"],5)

class TestOperators(unittest.TestCase):
    def setUp(self):
        self.e=IVMEngine()
        self.e.create_table("t",["id","x","g"],"id")
        self.e.apply_batch([("insert","t",{"id":1,"x":10,"g":"A"}),("insert","t",{"id":2,"x":10,"g":"A"}),
                            ("insert","t",{"id":3,"x":None,"g":"B"}),("insert","t",{"id":4,"x":20,"g":"B"})])
    def test_filter_project_distinct(self):
        e=self.e
        e.create_view("f",{"op":"filter","source":"t","where":[("x","IS NOT NULL",None),("x",">=",10)]})
        self.assertEqual(len(e.query_view("f")),3)
        e.create_view("p",{"op":"project","source":"t","columns":{"id":"id","y":("add",("col","x"),("lit",1)),"z":("coalesce",("col","x"),("lit",0))}})
        rows=e.query_view("p"); self.assertIn({"id":3,"y":None,"z":0}, rows)
        e.create_view("p2",{"op":"project","source":"t","columns":{"y":("add",("col","x"),("lit",1)),"g":"g"}})
        e.create_view("d",{"op":"distinct","source":"p2"})
        # (11,A),(11,A),(None,B),(21,B) -> distinct 3
        self.assertEqual(len(e.query_view("d")),3)
    def test_aggregate_global_and_having(self):
        e=self.e
        e.create_view("ag",{"op":"aggregate","source":"t","group_by":[],"aggs":{"n":("COUNT","*"),"s":("SUM","x"),"mn":("MIN","x"),"av":("AVG","x")}})
        r=e.query_view("ag"); self.assertEqual(r[0]["n"],4); self.assertEqual(r[0]["s"],40)
        e.create_view("ag2",{"op":"aggregate","source":"t","group_by":["g"],"aggs":{"n":("COUNT","*")},"having":[("n",">",1)]})
        self.assertEqual(len(e.query_view("ag2")),2)
        e.apply_batch([("delete","t",1),("delete","t",2)])
        self.assertEqual(len(e.query_view("ag2")),1)  # only B remains with n=2
        self.assertEqual(e.query_view("ag")[0]["n"],2)
    def test_union(self):
        e=self.e
        e.create_view("u",{"op":"union_all","sources":["t","t"]})
        self.assertEqual(len(e.query_view("u")),8)
    def test_window_topk(self):
        e=self.e
        e.create_view("w",{"op":"window","source":"t","partition_by":["g"],"order_by":[("x","ASC")],
            "windows":{"rn":("ROW_NUMBER",None),"rk":("RANK",None),"rs":("RUNNING_SUM","x"),"lag":("LAG","x")}})
        rows=e.query_view("w", order_by=[("g","ASC"),("id","ASC")])
        # A: ids1,2 x=10 tie
        self.assertEqual(rows[0]["rn"],1); self.assertEqual(rows[1]["rk"],1); self.assertEqual(rows[1]["rs"],20)
        e.create_view("tk",{"op":"top_k","source":"t","partition_by":[],"order_by":[("x","DESC")],"k":1})
        self.assertEqual(len(e.query_view("tk")),1)
        e.apply_batch([("delete","t",4)])  # delete #1
        # None sorts FIRST in DESC, so id 3 (x=None) is #1 after deleting id 4
        self.assertEqual(e.query_view("tk", order_by=[("x","DESC")])[0]["id"],3)

class TestJoins(unittest.TestCase):
    def test_semi_anti_left(self):
        e=IVMEngine(); e.create_table("L",["id","k"],"id"); e.create_table("R",["id","k"],"id")
        for how in ["semi","anti","left","inner"]:
            e.create_view(how,{"op":"join","left":"L","right":"R","on":[("k","k")],"how":how,"left_prefix":"l_","right_prefix":"r_"})
        e.apply_batch([("insert","L",{"id":1,"k":1}),("insert","L",{"id":2,"k":None}),("insert","R",{"id":9,"k":1})])
        self.assertEqual(len(e.query_view("semi")),1); self.assertEqual(len(e.query_view("anti")),1)
        self.assertEqual(len(e.query_view("left")),2); self.assertEqual(len(e.query_view("inner")),1)
        e.apply_batch([("delete","R",9)])
        self.assertEqual(e.query_view("semi"),[]); self.assertEqual(len(e.query_view("anti")),2)

class TestRecursive(unittest.TestCase):
    def _setup(self):
        e=IVMEngine(); e.create_table("nodes",["id"],"id"); e.create_table("edges",["id","src","dst"],"id")
        e.create_view("reach",{"op":"recursive_union","base":"nodes","step_right":"edges","on":[("id","src")],
            "project":{"id":("col","step_dst")}})
        return e
    def test_cycle_dred(self):
        e=self._setup()
        e.apply_batch([("insert","nodes",{"id":"A"}),("insert","edges",{"id":1,"src":"A","dst":"B"}),("insert","edges",{"id":2,"src":"B","dst":"A"})])
        self.assertEqual({r["id"] for r in e.query_view("reach")},{"A","B"})
        e.apply_batch([("delete","nodes","A")])
        self.assertEqual(e.query_view("reach"),[])
    def test_alt_path_keeps(self):
        e=self._setup()
        e.apply_batch([("insert","nodes",{"id":"A"}),("insert","nodes",{"id":"C"}),
            ("insert","edges",{"id":1,"src":"A","dst":"B"}),("insert","edges",{"id":2,"src":"B","dst":"A"}),
            ("insert","edges",{"id":3,"src":"C","dst":"B"})])
        e.apply_batch([("delete","nodes","A")])
        self.assertEqual({r["id"] for r in e.query_view("reach")},{"C","B","A"})  # B via C, A via B
        e.apply_batch([("delete","edges",3)])
        self.assertEqual({r["id"] for r in e.query_view("reach")},{"C"})

class TestSubscribeDiamond(unittest.TestCase):
    def test_diamond_coalesced(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.create_view("a",{"op":"filter","source":"t","where":[("x",">",0)]})
        e.create_view("b",{"op":"filter","source":"t","where":[("x",">",0)]})
        e.create_view("u",{"op":"union_all","sources":["a","b"]})
        events=[]
        e.subscribe("u", lambda name,pairs: events.append((name,pairs)))
        e.apply_batch([("insert","t",{"id":1,"x":1}),("insert","t",{"id":2,"x":-1})])
        self.assertEqual(len(events),1)
        # coalesced: row id1 weight 2 (from both branches)
        self.assertEqual(events[0][1],[(2,{"id":1,"x":1})])
        e.apply_batch([("insert","t",{"id":3,"x":2}),("delete","t",1)])
        self.assertEqual(len(events),2)
        self.assertEqual(sorted(events[1][1]), sorted([(2,{"id":3,"x":2}),(-2,{"id":1,"x":1})]))

class TestRandomOracle(unittest.TestCase):
    def test_random_filter_project_join_agg(self):
        rng=random.Random(42)
        e=IVMEngine(); e.create_table("t",["id","x","g"],"id"); e.create_table("r",["id","g","y"],"id")
        e.create_view("f",{"op":"filter","source":"t","where":[("x",">=",10),("x","IS NOT NULL",None)]})
        e.create_view("p",{"op":"project","source":"t","columns":{"id":"id","x2":("mul",("col","x"),("lit",2)),"g":"g"}})
        e.create_view("j",{"op":"join","left":"t","right":"r","on":[("g","g")],"how":"inner","left_prefix":"l_","right_prefix":"r_"})
        e.create_view("ag",{"op":"aggregate","source":"t","group_by":["g"],"aggs":{"n":("COUNT","*"),"s":("SUM","x"),"mn":("MIN","x"),"mx":("MAX","x")}})
        # oracle state
        T={}; R={}
        def oracle():
            f=[v for v in T.values() if v["x"] is not None and v["x"]>=10]
            p=[{"id":v["id"],"x2":(v["x"]*2 if v["x"] is not None else None),"g":v["g"]} for v in T.values()]
            j=[]
            for a in T.values():
                for b in R.values():
                    if a["g"] is not None and a["g"]==b["g"]:
                        j.append({"l_id":a["id"],"l_x":a["x"],"l_g":a["g"],"r_id":b["id"],"r_g":b["g"],"r_y":b["y"]})
            groups={}
            for v in T.values(): groups.setdefault(v["g"],[]).append(v)
            ag=[]
            for g,rows in groups.items():
                xs=[r["x"] for r in rows if r["x"] is not None]
                ag.append({"g":g,"n":len(rows),"s":sum(xs) if xs else None,"mn":min(xs) if xs else None,"mx":max(xs) if xs else None})
            return f,p,j,ag
        for step in range(60):
            ops=[]
            for _ in range(rng.randint(1,3)):
                kind=rng.choice(["insert","delete","update"])
                if kind=="insert":
                    id_=rng.randint(1,12)
                    if id_ in T: continue
                    row={"id":id_,"x":rng.choice([None,5,10,15,20]),"g":rng.choice(["A","B",None])}
                    ops.append(("insert","t",row)); T[id_]=row
                elif kind=="delete" and T:
                    id_=rng.choice(list(T)); ops.append(("delete","t",id_)); del T[id_]
                elif kind=="update" and T:
                    id_=rng.choice(list(T)); nx=rng.choice([None,5,15])
                    ops.append(("update","t",id_,{"x":nx})); T[id_]["x"]=nx
                if rng.random()<0.5:
                    rid=rng.randint(100,105)
                    if rid not in R:
                        row={"id":rid,"g":rng.choice(["A","B",None]),"y":rng.randint(1,9)}
                        ops.append(("insert","r",row)); R[rid]=row
                    elif rng.random()<0.5:
                        ops.append(("delete","r",rid)); del R[rid]
            if ops:
                e.apply_batch(ops)
                of,op_,oj,oag=oracle()
                self.assertEqual(norm(e.query_view("f")), norm(of), f"filter step {step}")
                self.assertEqual(norm(e.query_view("p")), norm(op_), f"project step {step}")
                self.assertEqual(norm(e.query_view("j")), norm(oj), f"join step {step}")
                self.assertEqual(norm(e.query_view("ag")), norm(oag), f"agg step {step}")

class TestPerf(unittest.TestCase):
    def test_topk_deletions_fast(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.apply_batch([("insert","t",{"id":i,"x":i}) for i in range(3000)])
        e.create_view("tk",{"op":"top_k","source":"t","partition_by":[],"order_by":[("x","DESC")],"k":10})
        t0=time.time()
        for i in range(2999,2899,-1):
            e.apply_batch([("delete","t",i)])
        self.assertLess(time.time()-t0, 5.0)
        self.assertEqual(e.query_view("tk")[0]["id"],2899)
    def test_filter_agg_mutations_fast(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.apply_batch([("insert","t",{"id":i,"x":i}) for i in range(5000)])
        e.create_view("f",{"op":"filter","source":"t","where":[("x",">=",2500)]})
        e.create_view("ag",{"op":"aggregate","source":"t","group_by":[],"aggs":{"mn":("MIN","x"),"mx":("MAX","x"),"n":("COUNT","*")}})
        t0=time.time()
        for i in range(500):
            e.apply_batch([("update","t",i,{"x":i+100000})])
        self.assertLess(time.time()-t0, 5.0)

if __name__=="__main__": unittest.main(verbosity=2)
