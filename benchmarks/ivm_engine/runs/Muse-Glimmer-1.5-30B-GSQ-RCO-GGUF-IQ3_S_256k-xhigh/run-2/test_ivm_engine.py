import unittest, random, time, copy
from collections import Counter
from fractions import Fraction
from functools import cmp_to_key
from ivm_engine import IVMEngine, IVMError, SchemaError, ConstraintError, DependencyError

# ---------- oracle helpers (independent brute-force) ----------
def oc(v):
    if v is None: return ('N',)
    if isinstance(v, bool): return ('B', v)
    if isinstance(v, (int, float)): return ('Num', Fraction(v))
    if isinstance(v, str): return ('S', v)
    return ('Other', repr(v))

def bag_counter(rows, cols):
    return Counter(tuple(oc(r[c]) for c in cols) for r in rows)

def view_bag(engine, name):
    cols = engine.view_columns(name)
    return bag_counter(engine.query_view(name), cols)

def pred_oracle(v, op, val):
    if op == "IS NULL": return v is None
    if op == "IS NOT NULL": return v is not None
    if v is None: return False
    if op == "IN": return any(oc(v) == oc(x) for x in val)
    if val is None: return False
    if op == "=": return oc(v) == oc(val)
    if op == "!=": return oc(v) != oc(val)
    if isinstance(v, (int, float)) and not isinstance(v, bool) and isinstance(val, (int, float)) and not isinstance(val, bool):
        return {"<": v < val, "<=": v <= val, ">": v > val, ">=": v >= val}[op]
    if isinstance(v, str) and isinstance(val, str):
        return {"<": v < val, "<=": v <= val, ">": v > val, ">=": v >= val}[op]
    return False

def eval_expr_oracle(expr, rd):
    if isinstance(expr, str): return rd.get(expr)
    op = expr[0]
    if op == "col": return rd.get(expr[1])
    if op == "lit": return copy.deepcopy(expr[1])
    if op in ("add","sub","mul","div"):
        a = eval_expr_oracle(expr[1], rd); b = eval_expr_oracle(expr[2], rd)
        if a is None or b is None: return None
        if isinstance(a, bool) or isinstance(b, bool) or not isinstance(a,(int,float)) or not isinstance(b,(int,float)): return None
        if op=="add": return a+b
        if op=="sub": return a-b
        if op=="mul": return a*b
        if op=="div": return None if b==0 else float(a)/float(b)
    if op == "coalesce":
        for s in expr[1:]:
            v = eval_expr_oracle(s, rd)
            if v is not None: return v
        return None
    raise AssertionError(op)

def cmp_values(a, b, direction):
    # return -1 if a before b, 1 if after, 0 equal (for one criterion)
    if a is None and b is None: return 0
    if a is None: return -1 if direction=="DESC" else 1  # None first DESC, last ASC
    if b is None: return 1 if direction=="DESC" else -1
    # both non-None
    def rank(v):
        if isinstance(v,bool): return 0
        if isinstance(v,(int,float)): return 1
        if isinstance(v,str): return 2
        return 3
    if rank(a)!=rank(b):
        c = -1 if rank(a)<rank(b) else 1
    elif isinstance(a,bool): c = (int(a)>int(b))-(int(a)<int(b))
    elif isinstance(a,(int,float)): c = (a>b)-(a<b)
    elif isinstance(a,str): c = (a>b)-(a<b)
    else: c = (repr(a)>repr(b))-(repr(a)<repr(b))
    return -c if direction=="DESC" else c

def make_cmp(cols, order_by):
    used = [c for c,_ in order_by]
    tie = [c for c in cols if c not in used]
    def cmp(r1, r2):
        for c,d in order_by:
            cc = cmp_values(r1[c], r2[c], d.upper())
            if cc: return cc
        for c in tie:
            cc = cmp_values(r1[c], r2[c], "ASC")
            if cc: return cc
        return 0
    return cmp

# ---------- random batch generation ----------
def gen_batch(model, rng, pk_col="id", fields=("k","v"), new_id_start=1000):
    # model: dict pk -> row dict
    ops = []
    tmp = dict(model)
    for _ in range(rng.randint(1,3)):
        action = rng.choice(["insert","insert","update","delete"]) if tmp else "insert"
        if action == "insert":
            nid = rng.randint(new_id_start, new_id_start+500)
            if nid in tmp: continue
            row = {"id": nid}
            for f in fields:
                row[f] = rng.choice([None, 0, 1, 2, 3, 5, 10, 20, 1.0, 2.5])
            ops.append(("insert", None, row))  # table filled by caller via placeholder? handled outside
            tmp[nid] = dict(row)
        elif action == "update":
            pk = rng.choice(list(tmp.keys()))
            upd = {rng.choice(fields): rng.choice([None, 0, 1, 2, 5, 10, 20])}
            ops.append(("update", None, pk, upd))
            tmp[pk] = {**tmp[pk], **upd}
        else:
            pk = rng.choice(list(tmp.keys()))
            ops.append(("delete", None, pk))
            del tmp[pk]
    return ops, tmp

def apply_ops_to_engine(engine, table, ops):
    fixed = []
    for op in ops:
        if op[0]=="insert": fixed.append(("insert", table, op[2]))
        elif op[0]=="update": fixed.append(("update", table, op[2], op[3]))
        else: fixed.append(("delete", table, op[2]))
    return engine.apply_batch(fixed)

class TestBasics(unittest.TestCase):
    def test_create_table_errors_and_columns(self):
        e=IVMEngine()
        with self.assertRaises(SchemaError): e.create_table("", ["id"], "id")
        with self.assertRaises(SchemaError): e.create_table("t", [], "id")
        with self.assertRaises(SchemaError): e.create_table("t", ["id","id"], "id")
        with self.assertRaises(SchemaError): e.create_table("t", ["id"], "x")
        e.create_table("t", ["id","x"], "id")
        self.assertEqual(e.table_columns("t"), ["id","x"])
        with self.assertRaises(SchemaError): e.table_columns("nope")
        with self.assertRaises(SchemaError): e.view_columns("t")
        with self.assertRaises(SchemaError): e.create_table("t", ["id"], "id")

    def test_version_and_atomicity(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        self.assertEqual(e.apply_batch([]), 1)
        self.assertEqual(e.apply_batch([("insert","t",{"id":1,"x":10})]), 2)
        e.create_view("f", {"op":"filter","source":"t","where":[("x",">",0)]})
        notes=[]
        e.subscribe("f", lambda n,p: notes.append((n,p)))
        with self.assertRaises(ConstraintError):
            e.apply_batch([("insert","t",{"id":2,"x":5}), ("insert","t",{"id":1,"x":99})])
        self.assertEqual(e.query_view("f"), [{"id":1,"x":10}])
        self.assertEqual(notes, [])
        # version unchanged: next good batch should be 3
        self.assertEqual(e.apply_batch([("insert","t",{"id":2,"x":5})]), 3)
        self.assertEqual(len(notes), 1)
        # insert+delete same pk net zero
        notes.clear()
        e.apply_batch([("insert","t",{"id":9,"x":1}), ("delete","t",9)])
        self.assertEqual(notes, [])
        self.assertEqual(e.query_view("f"), [{"id":1,"x":10},{"id":2,"x":5}])

    def test_constraint_and_schema_errors(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"x":1})])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"id":None,"x":1})])
        with self.assertRaises(SchemaError): e.apply_batch([("insert","t",{"id":1,"bad":1})])
        with self.assertRaises(SchemaError): e.apply_batch([("insert","nope",{"id":1})])
        with self.assertRaises(SchemaError): e.apply_batch([("bogus","t",1)])
        e.apply_batch([("insert","t",{"id":1,"x":1})])
        with self.assertRaises(ConstraintError): e.apply_batch([("insert","t",{"id":1,"x":2})])
        with self.assertRaises(ConstraintError): e.apply_batch([("update","t",99,{"x":2})])
        with self.assertRaises(ConstraintError): e.apply_batch([("update","t",1,{"id":2})])
        with self.assertRaises(ConstraintError): e.apply_batch([("delete","t",99)])
        with self.assertRaises(SchemaError): e.apply_batch([("update","t",1,{"bad":1})])
        # missing non-PK defaults None
        e.apply_batch([("insert","t",{"id":2})])
        e.create_view("all", {"op":"filter","source":"t","where":[]})
        self.assertIn({"id":2,"x":None}, e.query_view("all"))

    def test_defensive_copying(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        row={"id":1,"x":10}
        e.apply_batch([("insert","t",row)])
        row["x"]=999
        e.create_view("f", {"op":"filter","source":"t","where":[]})
        self.assertEqual(e.query_view("f"), [{"id":1,"x":10}])
        out=e.query_view("f"); out[0]["x"]=12345
        self.assertEqual(e.query_view("f"), [{"id":1,"x":10}])

    def test_drop_and_dependency(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.create_view("f", {"op":"filter","source":"t","where":[]})
        e.create_view("g", {"op":"filter","source":"f","where":[]})
        with self.assertRaises(DependencyError): e.drop_view("f")
        with self.assertRaises(SchemaError): e.drop_view("nope")
        e.drop_view("g"); e.drop_view("f")
        with self.assertRaises(SchemaError): e.query_view("f")

    def test_query_order_limit(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.apply_batch([("insert","t",{"id":1,"x":None}),("insert","t",{"id":2,"x":10}),("insert","t",{"id":3,"x":5})])
        e.create_view("f", {"op":"filter","source":"t","where":[]})
        self.assertEqual([r["id"] for r in e.query_view("f", order_by=[("x","ASC")])], [3,2,1]) # None last
        self.assertEqual([r["id"] for r in e.query_view("f", order_by=[("x","DESC")])], [1,2,3]) # None first
        self.assertEqual(len(e.query_view("f", limit=2)), 2)
        self.assertEqual(e.query_view("f", limit=0), [])
        with self.assertRaises(SchemaError): e.query_view("f", limit=-1)
        with self.assertRaises(SchemaError): e.query_view("f", order_by=[("bad","ASC")])
        with self.assertRaises(SchemaError): e.query_view("f", order_by=[("x","sideways")])

    def test_bool_distinct_from_int(self):
        e=IVMEngine(); e.create_table("b",["id","flag"],"id")
        e.apply_batch([("insert","b",{"id":1,"flag":True}),("insert","b",{"id":2,"flag":1}),("insert","b",{"id":3,"flag":1.0})])
        e.create_view("f1", {"op":"filter","source":"b","where":[("flag","=",1)]})
        self.assertEqual({r["id"] for r in e.query_view("f1")}, {2,3})
        e.create_view("fT", {"op":"filter","source":"b","where":[("flag","=",True)]})
        self.assertEqual({r["id"] for r in e.query_view("fT")}, {1})

    def test_subscribe_unsubscribe(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.create_view("f", {"op":"filter","source":"t","where":[("x",">",0)]})
        with self.assertRaises(SchemaError): e.subscribe("nope", lambda a,b: None)
        sid=e.subscribe("f", lambda a,b: None)
        e.unsubscribe(sid)
        with self.assertRaises(KeyError): e.unsubscribe(sid)

class TestOperators(unittest.TestCase):
    def test_filter_null_and_in(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"v":None}),("insert","t",{"id":2,"v":10}),("insert","t",{"id":3,"v":5})])
        e.create_view("isnull", {"op":"filter","source":"t","where":[("v","IS NULL")]})
        self.assertEqual(e.query_view("isnull"), [{"id":1,"v":None}])
        e.create_view("ne", {"op":"filter","source":"t","where":[("v","!=",10)]})
        self.assertEqual(e.query_view("ne"), [{"id":3,"v":5}])
        e.create_view("eqnone", {"op":"filter","source":"t","where":[("v","=",None)]})
        self.assertEqual(e.query_view("eqnone"), [])
        e.create_view("in", {"op":"filter","source":"t","where":[("v","IN",[10,5])]})
        self.assertEqual(len(e.query_view("in")), 2)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op":"filter","source":"t","where":[("v","IN",42)]})

    def test_project_expressions(self):
        e=IVMEngine(); e.create_table("t",["id","a","b"],"id")
        e.apply_batch([("insert","t",{"id":1,"a":10,"b":0}),("insert","t",{"id":2,"a":None,"b":2})])
        e.create_view("p", {"op":"project","source":"t","columns":{
            "id":("col","id"), "sum":("add",("col","a"),("lit",5)), "div":("div",("col","a"),("col","b")),
            "coal":("coalesce",("col","a"),("lit",99)), "mul":("mul",("col","a"),("lit",2))}})
        rows={r["id"]:r for r in e.query_view("p")}
        self.assertEqual(rows[1], {"id":1,"sum":15,"div":None,"coal":10,"mul":20})
        self.assertEqual(rows[2], {"id":2,"sum":None,"div":None,"coal":99,"mul":None})
        with self.assertRaises(SchemaError):
            e.create_view("badp", {"op":"project","source":"t","columns":{}})

    def test_distinct(self):
        e=IVMEngine(); e.create_table("t",["id","k"],"id")
        e.apply_batch([("insert","t",{"id":1,"k":1}),("insert","t",{"id":2,"k":1}),("insert","t",{"id":3,"k":2})])
        e.create_view("pk", {"op":"project","source":"t","columns":{"k":("col","k")}})
        e.create_view("d", {"op":"distinct","source":"pk"})
        self.assertEqual(len(e.query_view("d")), 2)
        e.apply_batch([("delete","t",1)])
        self.assertEqual(len(e.query_view("d")), 2) # still one k=1 from id2
        e.apply_batch([("delete","t",2)])
        self.assertEqual(e.query_view("d"), [{"k":2}])

    def _join_setup(self):
        e=IVMEngine()
        e.create_table("a",["id","k","v"],"id"); e.create_table("b",["id","k","w"],"id")
        e.apply_batch([("insert","a",{"id":1,"k":1,"v":10}),("insert","a",{"id":2,"k":2,"v":20}),("insert","a",{"id":3,"k":None,"v":30})])
        e.apply_batch([("insert","b",{"id":1,"k":1,"w":100}),("insert","b",{"id":2,"k":1,"w":101}),("insert","b",{"id":3,"k":3,"w":300})])
        return e
    def test_joins_all_hows(self):
        e=self._join_setup()
        e.create_view("inner", {"op":"join","left":"a","right":"b","on":[("k","k")],"how":"inner","left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("inner")), 2)
        e.create_view("left", {"op":"join","left":"a","right":"b","on":[("k","k")],"how":"left","left_prefix":"l_","right_prefix":"r_"})
        self.assertEqual(len(e.query_view("left")), 4)
        e.create_view("semi", {"op":"join","left":"a","right":"b","on":[("k","k")],"how":"semi","left_prefix":"l_"})
        self.assertEqual([r["l_id"] for r in e.query_view("semi")], [1])
        e.create_view("anti", {"op":"join","left":"a","right":"b","on":[("k","k")],"how":"anti","left_prefix":"l_"})
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("anti")), [2,3])
        # left join flip: insert matching b for k=2
        e.apply_batch([("insert","b",{"id":4,"k":2,"w":200})])
        left_rows=e.query_view("left")
        self.assertTrue(any(r["l_id"]==2 and r["r_w"]==200 for r in left_rows))
        self.assertFalse(any(r["l_id"]==2 and r["r_w"] is None for r in left_rows))
        self.assertEqual(sorted(r["l_id"] for r in e.query_view("semi")), [1,2])
        self.assertEqual([r["l_id"] for r in e.query_view("anti")], [3])
        # both sides in one batch
        e.apply_batch([("insert","a",{"id":4,"k":9,"v":40}),("insert","b",{"id":5,"k":9,"w":900})])
        self.assertTrue(any(r["l_id"]==4 and r["r_w"]==900 for r in e.query_view("inner")))

    def test_self_join(self):
        e=IVMEngine(); e.create_table("emp",["id","mgr","name"],"id")
        e.apply_batch([("insert","emp",{"id":1,"mgr":None,"name":"CEO"}),("insert","emp",{"id":2,"mgr":1,"name":"A"})])
        e.create_view("sj", {"op":"join","left":"emp","right":"emp","on":[("mgr","id")],"how":"inner","left_prefix":"e_","right_prefix":"m_"})
        self.assertEqual(len(e.query_view("sj")), 1)

    def test_aggregate(self):
        e=IVMEngine(); e.create_table("t",["id","g","v"],"id")
        e.create_view("gagg", {"op":"aggregate","source":"t","group_by":[],"aggs":{"cnt":("COUNT","*"),"c":("COUNT","v"),"s":("SUM","v"),"av":("AVG","v"),"mn":("MIN","v"),"mx":("MAX","v")}})
        self.assertEqual(e.query_view("gagg"), [{"cnt":0,"c":0,"s":None,"av":None,"mn":None,"mx":None}])
        e.apply_batch([("insert","t",{"id":1,"g":"a","v":None}),("insert","t",{"id":2,"g":"a","v":10}),("insert","t",{"id":3,"g":"b","v":5})])
        self.assertEqual(e.query_view("gagg"), [{"cnt":3,"c":2,"s":15,"av":7.5,"mn":5,"mx":10}])
        e.create_view("agg", {"op":"aggregate","source":"t","group_by":["g"],"aggs":{"cnt":("COUNT","*"),"s":("SUM","v")},"having":[("cnt",">=",2)]})
        self.assertEqual(e.query_view("agg"), [{"g":"a","cnt":2,"s":10}])
        # delete extreme
        e.apply_batch([("delete","t",2)])
        self.assertEqual(e.query_view("gagg"), [{"cnt":2,"c":1,"s":5,"av":5.0,"mn":5,"mx":5}])
        self.assertEqual(e.query_view("agg"), [])

    def test_union_all(self):
        e=IVMEngine()
        e.create_table("a",["id","x"],"id"); e.create_table("b",["id","x"],"id")
        e.apply_batch([("insert","a",{"id":1,"x":5}),("insert","b",{"id":1,"x":5})])
        e.create_view("u", {"op":"union_all","sources":["a","b"]})
        self.assertEqual(len(e.query_view("u")), 2)
        with self.assertRaises(SchemaError):
            e.create_view("bad", {"op":"union_all","sources":["a"]})

    def test_window_partitioned(self):
        e=IVMEngine(); e.create_table("t",["id","p","v"],"id")
        e.apply_batch([("insert","t",{"id":1,"p":"a","v":10}),("insert","t",{"id":2,"p":"a","v":20}),("insert","t",{"id":3,"p":"a","v":20}),("insert","t",{"id":4,"p":"b","v":5})])
        e.create_view("w", {"op":"window","source":"t","partition_by":["p"],"order_by":[("v","ASC")],
            "windows":{"rn":("ROW_NUMBER",None),"rk":("RANK",None),"dr":("DENSE_RANK",None),"rs":("RUNNING_SUM","v"),"lagv":("LAG","v"),"leadv":("LEAD","v")}})
        rows={r["id"]:r for r in e.query_view("w")}
        self.assertEqual((rows[1]["rn"],rows[1]["rk"],rows[1]["rs"],rows[1]["lagv"],rows[1]["leadv"]), (1,1,10,None,20))
        self.assertEqual((rows[2]["rn"],rows[2]["rk"],rows[2]["dr"]), (2,2,2))
        self.assertEqual(rows[3]["rk"], 2)  # tie with id2
        self.assertEqual(rows[3]["dr"], 2)
        self.assertEqual(rows[4]["rn"], 1)
        # mutate only partition a
        e.apply_batch([("delete","t",1)])
        rows={r["id"]:r for r in e.query_view("w")}
        self.assertEqual(rows[4], {"id":4,"p":"b","v":5,"rn":1,"rk":1,"dr":1,"rs":5,"lagv":None,"leadv":None})

    def test_topk_promotion(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"v":i}) for i in range(100)])
        e.create_view("top", {"op":"top_k","source":"t","partition_by":[],"order_by":[("v","DESC")],"k":3})
        self.assertEqual([r["id"] for r in e.query_view("top")], [97,98,99])
        e.apply_batch([("delete","t",99)])
        self.assertEqual([r["id"] for r in e.query_view("top")], [96,97,98])
        with self.assertRaises(SchemaError):
            e.create_view("badk", {"op":"top_k","source":"t","partition_by":[],"order_by":[("v","DESC")],"k":-1})

    def test_recursive_cyclic_dred(self):
        e=IVMEngine()
        e.create_table("base",["node"],"node"); e.create_table("edges",["eid","src","dst"],"eid")
        e.apply_batch([("insert","base",{"node":"A"})])
        e.apply_batch([("insert","edges",{"eid":1,"src":"A","dst":"B"}),("insert","edges",{"eid":2,"src":"B","dst":"A"}),("insert","edges",{"eid":3,"src":"B","dst":"C"})])
        e.create_view("reach", {"op":"recursive_union","base":"base","step_right":"edges","on":[("node","src")],"project":{"node":("col","step_dst")}})
        self.assertEqual({r["node"] for r in e.query_view("reach")}, {"A","B","C"})
        # self-supporting cycle: deleting A must retract B and C too
        e.apply_batch([("delete","base","A")])
        self.assertEqual(e.query_view("reach"), [])
        # alternate path: base B keeps A and C
        e.apply_batch([("insert","base",{"node":"B"})])
        self.assertEqual({r["node"] for r in e.query_view("reach")}, {"A","B","C"})
        e.apply_batch([("insert","base",{"node":"A"}),("delete","base","A")])  # net: A removed, B remains - use delete only below
        # (above batch: insert then delete A in same batch = net zero for A (not present), B stays)
        self.assertEqual({r["node"] for r in e.query_view("reach")}, {"A","B","C"})
        e.apply_batch([("delete","edges",3)])
        self.assertEqual({r["node"] for r in e.query_view("reach")}, {"A","B"})

    def test_recursive_chain_and_edge_delete(self):
        e=IVMEngine()
        e.create_table("base",["node"],"node"); e.create_table("edges",["eid","src","dst"],"eid")
        e.apply_batch([("insert","base",{"node":0})])
        e.apply_batch([("insert","edges",{"eid":i,"src":i,"dst":i+1}) for i in range(5)])
        e.create_view("reach", {"op":"recursive_union","base":"base","step_right":"edges","on":[("node","src")],"project":{"node":("col","step_dst")}, "max_iterations":100})
        self.assertEqual(len(e.query_view("reach")), 6)
        e.apply_batch([("delete","edges",2)])
        self.assertEqual({r["node"] for r in e.query_view("reach")}, {0,1,2})

    def test_diamond_coalesced_notifications(self):
        e=IVMEngine(); e.create_table("t",["id","x"],"id")
        e.create_view("f1", {"op":"filter","source":"t","where":[("x",">",5)]})
        e.create_view("f2", {"op":"filter","source":"t","where":[("x","<",20)]})
        e.create_view("uni", {"op":"union_all","sources":["f1","f2"]})
        events=[]
        for name in ["f1","f2","uni"]:
            e.subscribe(name, lambda n,p, _name=name: events.append((n, list(p))))
        e.apply_batch([("insert","t",{"id":1,"x":10})])
        # exactly one notification per view, upstream before downstream
        self.assertEqual([n for n,_ in events], ["f1","f2","uni"])
        self.assertEqual(events[-1][1], [(2, {"id":1,"x":10})])  # coalesced weight 2
        self.assertEqual(len(e.query_view("uni")), 2)

class TestRandomOracle(unittest.TestCase):
    def assert_bag(self, engine, view, expected_rows, cols):
        self.assertEqual(view_bag(engine, view), bag_counter(expected_rows, cols))

    def test_random_filter_project_distinct(self):
        rng=random.Random(42)
        e=IVMEngine(); e.create_table("t",["id","k","v"],"id")
        model={}
        for i in range(8):
            row={"id":i,"k":rng.choice([1,2,None]),"v":rng.choice([None,1,5,10])}
            model[i]=row; e.apply_batch([("insert","t",row)])
        e.create_view("f", {"op":"filter","source":"t","where":[("v",">=",5)]})
        e.create_view("p", {"op":"project","source":"f","columns":{"id":("col","id"),"v2":("mul",("col","v"),("lit",2))}})
        e.create_view("pk", {"op":"project","source":"t","columns":{"k":("col","k")}})
        e.create_view("d", {"op":"distinct","source":"pk"})
        for _ in range(25):
            ops, new_model = gen_batch(model, rng)
            if not ops: continue
            apply_ops_to_engine(e, "t", ops); model=new_model
            exp_f=[r for r in model.values() if pred_oracle(r["v"],">=",5)]
            self.assert_bag(e,"f", exp_f, ["id","k","v"])
            exp_p=[{"id":r["id"],"v2": (r["v"]*2 if r["v"] is not None else None)} for r in exp_f]
            self.assert_bag(e,"p", exp_p, ["id","v2"])
            exp_d=[{"k":r["k"]} for r in {oc(r["k"]):r for r in model.values()}.values()]
            self.assert_bag(e,"d", exp_d, ["k"])

    def test_random_joins(self):
        rng=random.Random(7)
        e=IVMEngine()
        e.create_table("a",["id","k","v"],"id"); e.create_table("b",["id","k","w"],"id")
        model_a={}; model_b={}
        for i in range(6):
            r={"id":i,"k":rng.choice([1,2,None]),"v":i*10}; model_a[i]=r; e.apply_batch([("insert","a",r)])
            r2={"id":i,"k":rng.choice([1,2,3]),"w":i*100}; model_b[i]=r2; e.apply_batch([("insert","b",r2)])
        for how in ["inner","left","semi","anti"]:
            e.create_view(f"j_{how}", {"op":"join","left":"a","right":"b","on":[("k","k")],"how":how,"left_prefix":"l_","right_prefix":"r_"})
        for _ in range(20):
            ops, model_a = gen_batch(model_a, rng); 
            if ops: apply_ops_to_engine(e,"a",ops)
            ops2, model_b = gen_batch(model_b, rng, fields=("k","w"))
            # gen_batch uses id fields k,v by default; w handling: regenerate manually if needed - accept k updates only are fine (w unchanged in model? gen uses fields param)
            if ops2: apply_ops_to_engine(e,"b",ops2)
            # oracle
            def matches(a,b): return a["k"] is not None and b["k"] is not None and oc(a["k"])==oc(b["k"])
            exp_inner=[]; exp_left=[]; exp_semi=[]; exp_anti=[]
            for a in model_a.values():
                ms=[b for b in model_b.values() if matches(a,b)]
                if ms:
                    for b in ms:
                        exp_inner.append({"l_id":a["id"],"l_k":a["k"],"l_v":a["v"],"r_id":b["id"],"r_k":b["k"],"r_w":b["w"]})
                        exp_left.append({"l_id":a["id"],"l_k":a["k"],"l_v":a["v"],"r_id":b["id"],"r_k":b["k"],"r_w":b["w"]})
                    exp_semi.append({"l_id":a["id"],"l_k":a["k"],"l_v":a["v"]})
                else:
                    exp_left.append({"l_id":a["id"],"l_k":a["k"],"l_v":a["v"],"r_id":None,"r_k":None,"r_w":None})
                    exp_anti.append({"l_id":a["id"],"l_k":a["k"],"l_v":a["v"]})
            self.assert_bag(e,"j_inner", exp_inner, ["l_id","l_k","l_v","r_id","r_k","r_w"])
            self.assert_bag(e,"j_left", exp_left, ["l_id","l_k","l_v","r_id","r_k","r_w"])
            self.assert_bag(e,"j_semi", exp_semi, ["l_id","l_k","l_v"])
            self.assert_bag(e,"j_anti", exp_anti, ["l_id","l_k","l_v"])

    def test_random_aggregate_union_window_topk(self):
        rng=random.Random(99)
        e=IVMEngine(); e.create_table("t",["id","k","v"],"id"); e.create_table("u",["id","k","v"],"id")
        model={}; model_u={}
        for i in range(10):
            r={"id":i,"k":rng.choice([1,2]),"v":rng.choice([None,1,2,5])}; model[i]=r; e.apply_batch([("insert","t",r)])
            r2={"id":i,"k":rng.choice([1,2]),"v":rng.choice([1,3])}; model_u[i]=r2; e.apply_batch([("insert","u",r2)])
        e.create_view("agg", {"op":"aggregate","source":"t","group_by":["k"],"aggs":{"cnt":("COUNT","*"),"s":("SUM","v"),"mn":("MIN","v"),"mx":("MAX","v")}})
        e.create_view("gagg", {"op":"aggregate","source":"t","group_by":[],"aggs":{"cnt":("COUNT","*"),"s":("SUM","v")}})
        e.create_view("uni", {"op":"union_all","sources":["t","u"]})
        e.create_view("win", {"op":"window","source":"t","partition_by":["k"],"order_by":[("v","ASC")],"windows":{"rn":("ROW_NUMBER",None),"rk":("RANK",None),"rs":("RUNNING_SUM","v")}})
        e.create_view("top", {"op":"top_k","source":"t","partition_by":[],"order_by":[("v","DESC")],"k":3})
        for _ in range(20):
            ops, model = gen_batch(model, rng)
            if ops: apply_ops_to_engine(e,"t",ops)
            # aggregate oracle
            groups={}
            for r in model.values(): groups.setdefault(oc(r["k"]), []).append(r)
            exp=[]
            for rows in groups.values():
                vals=[r["v"] for r in rows if r["v"] is not None]
                exp.append({"k":rows[0]["k"],"cnt":len(rows),"s":sum(vals) if vals else None,"mn":min(vals) if vals else None,"mx":max(vals) if vals else None})
            self.assert_bag(e,"agg", exp, ["k","cnt","s","mn","mx"])
            vals=[r["v"] for r in model.values() if r["v"] is not None]
            self.assert_bag(e,"gagg", [{"cnt":len(model),"s":sum(vals) if vals else None}], ["cnt","s"])
            self.assert_bag(e,"uni", list(model.values())+list(model_u.values()), ["id","k","v"])
            # window oracle
            parts={}
            for r in model.values(): parts.setdefault(oc(r["k"]), []).append(dict(r))
            exp_w=[]
            for rows in parts.values():
                rows.sort(key=cmp_to_key(make_cmp(["id","k","v"], [("v","ASC")])))
                run=0; seen=False; prev_key=None; prev_rank=0
                for i,r in enumerate(rows):
                    if r["v"] is not None: run+=r["v"]; seen=True
                    key=oc(r["v"])
                    rank = prev_rank if (i>0 and key==prev_key) else i+1
                    exp_w.append({**r,"rn":i+1,"rk":rank,"rs":run if seen else None})
                    prev_key=key; prev_rank=rank
            self.assert_bag(e,"win", exp_w, ["id","k","v","rn","rk","rs"])
            # topk oracle
            rows=sorted(model.values(), key=cmp_to_key(make_cmp(["id","k","v"], [("v","DESC")])))[:3]
            self.assert_bag(e,"top", rows, ["id","k","v"])

    def test_random_recursive(self):
        rng=random.Random(5)
        e=IVMEngine()
        e.create_table("base",["node"],"node"); e.create_table("edges",["eid","src","dst"],"eid")
        base={0}; edges={}  # eid -> (src,dst)
        e.apply_batch([("insert","base",{"node":0})])
        for eid in range(5):
            src,dst=rng.randint(0,3), rng.randint(0,3)
            edges[eid]=(src,dst); e.apply_batch([("insert","edges",{"eid":eid,"src":src,"dst":dst})])
        e.create_view("reach", {"op":"recursive_union","base":"base","step_right":"edges","on":[("node","src")],"project":{"node":("col","step_dst")},"max_iterations":1000})
        def oracle():
            R=set(base); changed=True
            while changed:
                changed=False
                for src,dst in edges.values():
                    if src in R and dst not in R: R.add(dst); changed=True
            return [{"node":x} for x in R]
        self.assert_bag(e,"reach", oracle(), ["node"])
        for _ in range(25):
            action=rng.choice(["add_edge","del_edge","add_base","del_base"])
            if action=="add_edge":
                eid=rng.randint(100,500)
                if eid in edges: continue
                src,dst=rng.randint(0,3), rng.randint(0,3)
                edges[eid]=(src,dst); e.apply_batch([("insert","edges",{"eid":eid,"src":src,"dst":dst})])
            elif action=="del_edge" and edges:
                eid=rng.choice(list(edges)); del edges[eid]; e.apply_batch([("delete","edges",eid)])
            elif action=="add_base":
                n=rng.randint(0,3)
                if n in base: continue
                base.add(n); e.apply_batch([("insert","base",{"node":n})])
            elif action=="del_base" and base:
                n=rng.choice(list(base)); base.remove(n); e.apply_batch([("delete","base",n)])
            self.assert_bag(e,"reach", oracle(), ["node"])

class TestPerformance(unittest.TestCase):
    def test_aggregate_extremes_50k(self):
        e=IVMEngine(); e.create_table("t",["id","x","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"x":i%10,"v":i}) for i in range(50000)])
        e.create_view("agg", {"op":"aggregate","source":"t","group_by":[],"aggs":{"mn":("MIN","v"),"mx":("MAX","v"),"cnt":("COUNT","*")}})
        t0=time.time()
        for i in range(300): e.apply_batch([("delete","t",i)])
        for i in range(49999, 49700, -1): e.apply_batch([("delete","t",i)])
        self.assertLess(time.time()-t0, 5)
        self.assertEqual(e.query_view("agg"), [{"mn":300,"mx":49700,"cnt":49401}])

    def test_topk_30k_promotion(self):
        e=IVMEngine(); e.create_table("t",["id","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"v":i}) for i in range(30000)])
        e.create_view("top", {"op":"top_k","source":"t","partition_by":[],"order_by":[("v","DESC")],"k":10})
        t0=time.time()
        for _ in range(500):
            top1=e.query_view("top", order_by=[("v","DESC")], limit=1)[0]["id"]
            e.apply_batch([("delete","t", top1)])
        self.assertLess(time.time()-t0, 5)
        self.assertEqual(len(e.query_view("top")), 10)

    def test_join_30k(self):
        e=IVMEngine()
        e.create_table("a",["id","k","v"],"id"); e.create_table("b",["id","k","w"],"id")
        e.apply_batch([("insert","a",{"id":i,"k":i%100,"v":i}) for i in range(30000)])
        e.apply_batch([("insert","b",{"id":i,"k":i%100,"w":i}) for i in range(30000)])
        e.create_view("j", {"op":"join","left":"a","right":"b","on":[("k","k")],"how":"inner","left_prefix":"l_","right_prefix":"r_"})
        t0=time.time()
        for i in range(200): e.apply_batch([("delete","b",i)])
        self.assertLess(time.time()-t0, 5)

    def test_window_partitions(self):
        e=IVMEngine(); e.create_table("t",["id","p","v"],"id")
        e.apply_batch([("insert","t",{"id":i,"p":i%500,"v":i}) for i in range(20000)])
        e.create_view("win", {"op":"window","source":"t","partition_by":["p"],"order_by":[("v","ASC")],"windows":{"rn":("ROW_NUMBER",None),"rs":("RUNNING_SUM","v")}})
        t0=time.time()
        for i in range(500):
            e.apply_batch([("delete","t",i), ("insert","t",{"id":100000+i,"p":i%500,"v":i})])
        self.assertLess(time.time()-t0, 5)

    def test_recursive_1000(self):
        e=IVMEngine()
        e.create_table("base",["node"],"node"); e.create_table("edges",["eid","src","dst"],"eid")
        e.apply_batch([("insert","base",{"node":0})])
        e.apply_batch([("insert","edges",{"eid":i,"src":i,"dst":i+1}) for i in range(999)] + [("insert","edges",{"eid":999,"src":999,"dst":0})])
        e.create_view("reach", {"op":"recursive_union","base":"base","step_right":"edges","on":[("node","src")],"project":{"node":("col","step_dst")},"max_iterations":10000})
        self.assertEqual(len(e.query_view("reach")), 1000)
        t0=time.time()
        for i in range(100):
            e.apply_batch([("delete","edges",i), ("insert","edges",{"eid":5000+i,"src":i,"dst":i+1})])
        self.assertLess(time.time()-t0, 10)
        self.assertEqual(len(e.query_view("reach")), 1000)

if __name__ == "__main__":
    unittest.main()
