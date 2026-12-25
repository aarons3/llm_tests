import unittest, random, time
from ivm_engine import IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError

def canon_rows(rows):
    # sort by repr for comparison (multiset)
    return sorted([tuple(sorted(r.items())) for r in rows], key=repr)

class TestBasics(unittest.TestCase):
    def test_version_and_atomic(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        self.assertEqual(e.apply_batch([]),1)
        self.assertEqual(e.apply_batch([("insert","t",{"id":1,"x":5})]),2)
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"id":2}),("insert","t",{"id":1})])
        self.assertEqual(e.version,2)
        e.create_view("v",{"op":"filter","source":"t","where":[("x",">",0)]})
        self.assertEqual(e.query_view("v"),[{"id":1,"x":5}])
        with self.assertRaises(ConstraintError): e.apply_batch([("delete","t",99)])
        self.assertEqual(e.query_view("v"),[{"id":1,"x":5}])
        with self.assertRaises(SchemaError): e.apply_batch([("bogus","t",1)])
        with self.assertRaises(ConstraintError): e.apply_batch([("update","t",1,{"id":2})])
        with self.assertRaises(SchemaError): e.apply_batch([("insert","t",{"id":9,"zz":1})])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"x":1})])
    def test_schema_errors(self):
        e=IVMEngine()
        with self.assertRaises(SchemaError): e.create_table("",["id"],"id")
        e.create_table("t",["id","x"],"id")
        with self.assertRaises(SchemaError): e.create_table("t",["id"],"id")
        with self.assertRaises(SchemaError): e.create_table("u",["id","id"],"id")
        self.assertEqual(e.table_columns("t"),["id","x"])
        with self.assertRaises(SchemaError): e.table_columns("nope")
    def test_filter_null_semantics(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.apply_batch([("insert","t",{"id":1,"x":None}),("insert","t",{"id":2,"x":1}),("insert","t",{"id":3,"x":2})])
        e.create_view("ne",{"op":"filter","source":"t","where":[("x","!=",1)]})
        self.assertEqual([r["id"] for r in e.query_view("ne")],[3])
        e.create_view("isnull",{"op":"filter","source":"t","where":[("x","IS NULL",None)]})
        self.assertEqual([r["id"] for r in e.query_view("isnull")],[1])
        e.create_view("inn",{"op":"filter","source":"t","where":[("x","IN",[1,2])]})
        self.assertEqual(sorted(r["id"] for r in e.query_view("inn")),[2,3])
        # bool distinct from int
        e.create_table("b",["id","v"],"id")
        e.apply_batch([("insert","b",{"id":1,"v":True}),("insert","b",{"id":2,"v":1})])
        e.create_view("eq1",{"op":"filter","source":"b","where":[("v","=",1)]})
        self.assertEqual([r["id"] for r in e.query_view("eq1")],[2])
    def test_project(self):
        e=IVMEngine(); e.create_table("t",["id","x","y"],"id")
        e.apply_batch([("insert","t",{"id":1,"x":10,"y":None}),("insert","t",{"id":2,"x":4,"y":2})])
        e.create_view("p",{"op":"project","source":"t","columns":{"id":"id","d":("div",("col","x"),("col","y")),"c":("coalesce",("col","y"),("lit",99)),"s":("add",("col","x"),("lit",1))}})
        rows={r["id"]:r for r in e.query_view("p")}
        self.assertIsNone(rows[1]["d"]); self.assertEqual(rows[1]["c"],99); self.assertEqual(rows[2]["d"],2.0)
    def test_distinct_and_union(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.apply_batch([("insert","t",{"id":1,"x":1}),("insert","t",{"id":2,"x":1}),("insert","t",{"id":3,"x":2})])
        e.create_view("d",{"op":"distinct","source":"t"})
        self.assertEqual(len(e.query_view("d")),3)
        e.create_view("px",{"op":"project","source":"t","columns":{"x":"x"}})
        e.create_view("dd",{"op":"distinct","source":"px"})
        self.assertEqual(len(e.query_view("dd")),2)
        e.apply_batch([("delete","t",1)])
        self.assertEqual(len(e.query_view("dd")),2)
        e.apply_batch([("delete","t",2)])
        self.assertEqual(len(e.query_view("dd")),1)
        e.create_view("u",{"op":"union_all","sources":["px","px"]})
        self.assertEqual(len(e.query_view("u")),2) 
    def test_union_count(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.apply_batch([("insert","t",{"id":1,"x":1}),("insert","t",{"id":2,"x":1})])
        e.create_view("px",{"op":"project","source":"t","columns":{"x":"x"}})
        e.create_view("u",{"op":"union_all","sources":["px","px"]})
        self.assertEqual(len(e.query_view("u")),4)

class TestJoins(unittest.TestCase):
    def setup(self):
        e=IVMEngine(); e.create_table("a",["id","k","v"],"id"); e.create_table("b",["id","k","w"],"id")
        e.apply_batch([("insert","a",{"id":1,"k":1,"v":10}),("insert","a",{"id":2,"k":2,"v":20}),("insert","a",{"id":3,"k":None,"v":30}),("insert","b",{"id":1,"k":1,"w":100}),("insert","b",{"id":2,"k":1,"w":101})])
        return e
    def test_all_hows(self):
        e=self.setup()
        e.create_view("inner",{"op":"join","left":"a","right":"b","on":[("k","k")],"how":"inner","left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("inner")),2)
        e.create_view("left",{"op":"join","left":"a","right":"b","on":[("k","k")],"how":"left","left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("left")),4)
        e.create_view("semi",{"op":"join","left":"a","right":"b","on":[("k","k")],"how":"semi","left_prefix":"l_"})
        self.assertEqual([r["l_id"] for r in e.query_view("semi")],[1])
        e.create_view("anti",{"op":"join","left":"a","right":"b","on":[("k","k")],"how":"anti","left_prefix":"l_"})
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("anti")),[2,3])
        e.apply_batch([("insert","b",{"id":3,"k":2,"w":200})])
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("semi")),[1,2])
        self.assertEqual([r["l_id"] for r in e.query_view("anti")],[3])
        e.apply_batch([("delete","b",1),("delete","b",2)])
        self.assertEqual([r["l_id"] for r in e.query_view("semi")],[2])
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("anti")),[1,3])
    def test_self_join(self):
        e=IVMEngine(); e.create_table("t",["id","k"],"id")
        e.apply_batch([("insert","t",{"id":1,"k":1}),("insert","t",{"id":2,"k":1})])
        e.create_view("sj",{"op":"join","left":"t","right":"t","on":[("k","k")],"left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("sj")),4)

class TestAggregateWindowTopK(unittest.TestCase):
    def test_aggregate_global_empty_and_extremes(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.create_view("ag",{"op":"aggregate","source":"t","group_by":[],"aggs":{"c":("COUNT","*"),"mn":("MIN","x"),"mx":("MAX","x"),"s":("SUM","x"),"av":("AVG","x")}})
        self.assertEqual(e.query_view("ag"),[{"c":0,"mn":None,"mx":None,"s":None,"av":None}])
        e.apply_batch([("insert","t",{"id":1,"x":5}),("insert","t",{"id":2,"x":1}),("insert","t",{"id":3,"x":9})])
        self.assertEqual(e.query_view("ag"),[{"c":3,"mn":1,"mx":9,"s":15,"av":5.0}])
        e.apply_batch([("delete","t",3)])
        self.assertEqual(e.query_view("ag")[0]["mx"],5)
        e.apply_batch([("delete","t",2)])
        self.assertEqual(e.query_view("ag")[0]["mn"],5)
    def test_window(self):
        e=IVMEngine(); e.create_table("s",["id","g","x"],"id")
        e.apply_batch([("insert","s",{"id":i,"g":1,"x":x}) for i,x in enumerate([10,20,20,40],1)])
        e.create_view("w",{"op":"window","source":"s","partition_by":["g"],"order_by":[("x","ASC")],"windows":{"rn":("ROW_NUMBER",None),"rk":("RANK",None),"dr":("DENSE_RANK",None),"rs":("RUNNING_SUM","x"),"lagx":("LAG","x"),"leadx":("LEAD","x")}})
        rows=e.query_view("w",order_by=[("x","ASC"),("id","ASC")])
        self.assertEqual([r["rk"] for r in rows],[1,2,2,4]); self.assertEqual([r["dr"] for r in rows],[1,2,2,3]); self.assertEqual([r["rs"] for r in rows],[10,30,50,90])
        e.apply_batch([("delete","s",4)])
        self.assertEqual(len(e.query_view("w")),3)
    def test_topk_promotion(self):
        e=IVMEngine(); e.create_table("s",["id","x"],"id")
        e.apply_batch([("insert","s",{"id":i,"x":i*10}) for i in range(1,11)])
        e.create_view("tk",{"op":"top_k","source":"s","partition_by":[],"order_by":[("x","DESC")],"k":2})
        self.assertEqual([r["id"] for r in e.query_view("tk")],[10,9])
        e.apply_batch([("delete","s",10)])
        self.assertEqual([r["id"] for r in e.query_view("tk")],[9,8])

class TestRecursive(unittest.TestCase):
    def make(self):
        e=IVMEngine(); e.create_table("nodes",["id"],"id"); e.create_table("edges",["id","frm","to"],"id")
        e.create_view("reach",{"op":"recursive_union","base":"nodes","step_right":"edges","on":[("id","frm")],"project":{"id":("col","step_to")}})
        return e
    def test_cycle_dred(self):
        e=self.make()
        e.apply_batch([("insert","nodes",{"id":"A"}),("insert","edges",{"id":1,"frm":"A","to":"B"}),("insert","edges",{"id":2,"frm":"B","to":"A"}),("insert","edges",{"id":3,"frm":"B","to":"C"})])
        self.assertEqual(sorted(r["id"] for r in e.query_view("reach")),["A","B","C"])
        e.apply_batch([("delete","nodes","A")])
        self.assertEqual(e.query_view("reach"),[])
    def test_alt_path(self):
        e=self.make()
        e.apply_batch([("insert","nodes",{"id":"A"}),("insert","nodes",{"id":"X"}),("insert","edges",{"id":1,"frm":"A","to":"B"}),("insert","edges",{"id":2,"frm":"B","to":"A"}),("insert","edges",{"id":3,"frm":"X","to":"B"})])
        e.apply_batch([("delete","nodes","A")])
        # X->B->A so all reachable
        self.assertEqual(sorted(r["id"] for r in e.query_view("reach")),["A","B","X"])

class TestDiamondAndSubs(unittest.TestCase):
    def test_diamond_coalesced(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.apply_batch([("insert","t",{"id":1,"x":1})])
        e.create_view("a",{"op":"filter","source":"t","where":[("x",">",0)]})
        e.create_view("b",{"op":"filter","source":"t","where":[("x",">",0)]})
        e.create_view("u",{"op":"union_all","sources":["a","b"]})
        ev=[]
        e.subscribe("u",lambda n,p: ev.append((n,p)))
        e.apply_batch([("insert","t",{"id":2,"x":2}),("delete","t",1)])
        self.assertEqual(len(ev),1)
        # net: -1 for id1, +2 for id2 (union of two branches)
        d={r["id"]:w for w,r in ev[0][1]}
        self.assertEqual(d, {1:-2, 2:2})
        self.assertEqual(len(e.query_view("u")),2)
    def test_drop_dependency(self):
        e=IVMEngine(); e.create_table("t",["id"],"id")
        e.create_view("a",{"op":"filter","source":"t","where":[]})
        e.create_view("b",{"op":"filter","source":"a","where":[]})
        with self.assertRaises(DependencyError): e.drop_view("a")
        e.drop_view("b"); e.drop_view("a")

class TestDifferential(unittest.TestCase):
    def test_random_filter_project_join_agg(self):
        rng=random.Random(42)
        e=IVMEngine(); e.create_table("t",["id","g","x"],"id"); e.create_table("u",["id","g","y"],"id")
        base_t={}; base_u={}
        e.create_view("f",{"op":"filter","source":"t","where":[("x",">=",10)]})
        e.create_view("p",{"op":"project","source":"f","columns":{"id":"id","x2":("mul",("col","x"),("lit",2))}})
        e.create_view("ag",{"op":"aggregate","source":"t","group_by":["g"],"aggs":{"c":("COUNT","*"),"s":("SUM","x")}})
        e.create_view("j",{"op":"join","left":"t","right":"u","on":[("g","g")],"how":"inner","left_prefix":"l_","right_prefix":"r_"})
        nid=1; nuid=1
        for step in range(60):
            ops=[]; 
            for _ in range(rng.randint(1,3)):
                if rng.random()<0.6:
                    row={"id":nid,"g":rng.choice(["a","b",None]),"x":rng.choice([5,10,15,20,None])}; nid+=1
                    if row["id"] in base_t: continue
                    base_t[row["id"]]=row; ops.append(("insert","t",dict(row)))
                elif base_t:
                    pk=rng.choice(list(base_t)); del base_t[pk]; ops.append(("delete","t",pk))
                if rng.random()<0.4:
                    row={"id":nuid,"g":rng.choice(["a","b",None]),"y":rng.randint(1,5)}; nuid+=1
                    if row["id"] in base_u: continue
                    base_u[row["id"]]=row; ops.append(("insert","u",dict(row)))
            if not ops: continue
            e.apply_batch(ops)
            # oracle f/p
            exp_f=[r for r in base_t.values() if r["x"] is not None and r["x"]>=10]
            self.assertEqual(canon_rows(e.query_view("f")), canon_rows(exp_f))
            exp_p=[{"id":r["id"],"x2":r["x"]*2} for r in exp_f]
            self.assertEqual(canon_rows(e.query_view("p")), canon_rows(exp_p))
            # agg oracle
            groups={}
            for r in base_t.values(): groups.setdefault(r["g"],[]).append(r)
            exp_ag=[{"g":g,"c":len(v),"s":sum(r["x"] for r in v if r["x"] is not None) if any(r["x"] is not None for r in v) else None} for g,v in groups.items()]
            self.assertEqual(canon_rows(e.query_view("ag")), canon_rows(exp_ag))
            # join oracle
            exp_j=[]
            for a in base_t.values():
                for b in base_u.values():
                    if a["g"] is not None and b["g"] is not None and a["g"]==b["g"]:
                        exp_j.append({"l_id":a["id"],"l_g":a["g"],"l_x":a["x"],"r_id":b["id"],"r_g":b["g"],"r_y":b["y"]})
            self.assertEqual(canon_rows(e.query_view("j")), canon_rows(exp_j))

class TestScale(unittest.TestCase):
    def test_filter_project_distinct_50k(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.apply_batch([("insert","t",{"id":i,"x":i}) for i in range(50000)])
        e.create_view("f",{"op":"filter","source":"t","where":[("x",">=",0)]})
        e.create_view("p",{"op":"project","source":"f","columns":{"id":"id","x2":("mul",("col","x"),("lit",2))}})
        t0=time.time()
        for i in range(200): e.apply_batch([("insert","t",{"id":50000+i,"x":50000+i})])
        self.assertLess(time.time()-t0, 5.0)
    def test_topk_30k_deletions(self):
        e=IVMEngine(); e.create_table("s",["id","x"],"id")
        e.apply_batch([("insert","s",{"id":i,"x":i}) for i in range(30000)])
        e.create_view("tk",{"op":"top_k","source":"s","partition_by":[],"order_by":[("x","DESC")],"k":10})
        self.assertEqual(e.query_view("tk")[0]["id"],29999)
        t0=time.time()
        for _ in range(20):
            top=e.query_view("tk")[0]["id"]; e.apply_batch([("delete","s",top)])
        self.assertLess(time.time()-t0, 5.0)
        self.assertEqual(e.query_view("tk")[0]["id"],29979)

if __name__=="__main__": unittest.main()
