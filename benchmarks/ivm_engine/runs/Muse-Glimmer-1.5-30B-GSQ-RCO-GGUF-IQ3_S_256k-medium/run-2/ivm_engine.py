import copy, heapq
from collections import defaultdict

class IVMError(Exception): pass
class SchemaError(IVMError): pass
class ConstraintError(IVMError): pass
class DependencyError(IVMError): pass

# ---------- canonical / equality ----------
def canon(v):
    if v is None: return ('z',)
    if isinstance(v, bool): return ('b', v)
    if isinstance(v, (int, float)): return ('n', v)
    if isinstance(v, str): return ('s', v)
    try: hash(v)
    except Exception: return ('r', repr(v))
    return ('o', v)

def key_of(row): return tuple(canon(v) for v in row)

def val_eq(a, b):
    if a is None or b is None: return False
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    if type(a) != type(b):
        # str vs other etc.
        return False
    return a == b

def cmp_values(a, b):
    # assume comparable same-ish type; bool before numbers?
    if isinstance(a, bool) and isinstance(b, bool): return (a>b)-(a<b)
    if isinstance(a, bool) and not isinstance(b, bool): return -1
    if isinstance(b, bool) and not isinstance(a, bool): return 1
    try:
        return (a>b)-(a<b)
    except Exception:
        return (repr(a)>repr(b))-(repr(a)<repr(b))

PRED_OPS = {"=","!=","<","<=",">",">=","IN","IS NULL","IS NOT NULL"}

def eval_pred(val, op, ref):
    if op == "IS NULL": return val is None
    if op == "IS NOT NULL": return val is not None
    if val is None or ref is None: return False
    if op == "IN":
        return any(val_eq(val, x) for x in ref)
    if op == "=": return val_eq(val, ref)
    if op == "!=": 
        # only when both non-None (handled) and type-safe not equal
        return not val_eq(val, ref)
    try:
        if op == "<": return cmp_values(val, ref) < 0
        if op == "<=": return cmp_values(val, ref) <= 0
        if op == ">": return cmp_values(val, ref) > 0
        if op == ">=": return cmp_values(val, ref) >= 0
    except Exception:
        return False
    return False

def check_predicates(where, cols):
    if not isinstance(where, (list, tuple)): raise SchemaError("where must be list")
    out=[]
    for p in where:
        if not isinstance(p, (list, tuple)) or len(p)!=3: raise SchemaError("bad predicate")
        col, op, val = p
        if col not in cols: raise SchemaError(f"unknown column {col}")
        if op not in PRED_OPS: raise SchemaError(f"unknown pred op {op}")
        if op == "IN" and not isinstance(val, (list, tuple, set, frozenset)):
            raise SchemaError("IN requires iterable")
        out.append((col, op, val))
    return out

def eval_expr(expr, rowdict):
    if isinstance(expr, str):
        return rowdict[expr]
    tag = expr[0]
    if tag == "col": return rowdict[expr[1]]
    if tag == "lit": return copy.deepcopy(expr[1])
    if tag in ("add","sub","mul","div"):
        a = eval_expr(expr[1], rowdict); b = eval_expr(expr[2], rowdict)
        if a is None or b is None: return None
        if tag == "add": return a+b
        if tag == "sub": return a-b
        if tag == "mul": return a*b
        if tag == "div":
            if b == 0: return None
            return a / b
    if tag == "coalesce":
        for e in expr[1:]:
            v = eval_expr(e, rowdict)
            if v is not None: return v
        return None
    raise SchemaError("bad expr")

def validate_expr(expr, cols_set):
    if isinstance(expr, str):
        if expr not in cols_set: raise SchemaError(f"unknown column {expr}")
        return
    if not isinstance(expr, (list, tuple)) or len(expr)==0: raise SchemaError("bad expr")
    tag = expr[0]
    if tag == "col":
        if len(expr)!=2 or expr[1] not in cols_set: raise SchemaError("bad col expr")
    elif tag == "lit":
        if len(expr)!=2: raise SchemaError("bad lit expr")
    elif tag in ("add","sub","mul","div"):
        if len(expr)!=3: raise SchemaError("bad arithmetic expr")
        validate_expr(expr[1], cols_set); validate_expr(expr[2], cols_set)
    elif tag == "coalesce":
        if len(expr)<2: raise SchemaError("coalesce needs >=1 arg")
        for e in expr[1:]: validate_expr(e, cols_set)
    else: raise SchemaError(f"unknown expr {tag}")

def validate_order_by(ob, cols):
    if not isinstance(ob, (list, tuple)) or len(ob)==0: raise SchemaError("order_by must be non-empty list")
    out=[]
    for item in ob:
        if not isinstance(item, (list, tuple)) or len(item)!=2: raise SchemaError("bad order_by entry")
        col, d = item
        if col not in cols: raise SchemaError(f"unknown order col {col}")
        if not isinstance(d, str) or d.upper() not in ("ASC","DESC"): raise SchemaError("bad direction")
        out.append((col, d.upper()))
    return out

def make_cmp(order_by, all_cols, idx_of):
    order_idx = [(idx_of[c], d) for c,d in order_by]
    tie_idx = [i for i,c in enumerate(all_cols) if c not in {c for c,_ in order_by}]
    def cmp(a, b):
        for i,d in order_idx:
            va, vb = a[i], b[i]
            if va is None and vb is None: continue
            if va is None: return 1 if d=="ASC" else -1
            if vb is None: return -1 if d=="ASC" else 1
            c = cmp_values(va, vb)
            if c: return c if d=="ASC" else -c
        for i in tie_idx:
            va, vb = a[i], b[i]
            if va is None and vb is None: continue
            if va is None: return 1
            if vb is None: return -1
            c = cmp_values(va, vb)
            if c: return c
        return 0
    return cmp

def bisect_left_list(lst, x, cmp):
    lo, hi = 0, len(lst)
    while lo < hi:
        mid = (lo+hi)//2
        if cmp(lst[mid], x) < 0: lo = mid+1
        else: hi = mid
    return lo

# ---------- nodes ----------
class TableNode:
    def __init__(self, name, columns, pk):
        self.name=name; self.columns=list(columns); self.pk=pk
        self.pk_index={}  # canon(pk)->row tuple
        self.counts={}  # key -> [count,row]
    def get_counts_items(self):
        return [(k, v[0], v[1]) for k,v in self.counts.items()]

class ViewNode:
    def __init__(self, name, spec, schema, sources):
        self.name=name; self.spec=spec; self.schema=list(schema); self.sources=list(sources)
        self.counts={}  # key->[count,row]
        self.op=spec.get("op")
        self.state={}

class IVMEngine:
    def __init__(self):
        self.tables={}; self.views={}; self.view_order=[]
        self.version=0; self.subs={}; self.next_sub=1

    # helpers
    def _source_node(self, name):
        if name in self.tables: return self.tables[name]
        if name in self.views: return self.views[name]
        raise SchemaError(f"unknown source {name}")
    def _schema_of(self, name):
        n=self._source_node(name); return list(n.columns) if isinstance(n, TableNode) else list(n.schema)

    def create_table(self, name, columns, primary_key):
        if not isinstance(name, str) or not name: raise SchemaError("invalid table name")
        if name in self.tables or name in self.views: raise SchemaError("duplicate name")
        if not isinstance(columns, (list,tuple)) or len(columns)==0: raise SchemaError("columns empty")
        if len(set(columns))!=len(columns): raise SchemaError("duplicate columns")
        if primary_key not in columns: raise SchemaError("pk not in columns")
        self.tables[name]=TableNode(name, list(columns), primary_key)

    def table_columns(self, name):
        if name not in self.tables: raise SchemaError("unknown table")
        return list(self.tables[name].columns)
    def view_columns(self, name):
        if name not in self.views: raise SchemaError("unknown view")
        return list(self.views[name].schema)

    # ---------- apply_batch ----------
    def apply_batch(self, ops):
        if not isinstance(ops, (list, tuple)): raise SchemaError("ops must be list")
        # simulate on copies of pk_index (only for touched tables)
        sim={}; touched=set(); changed={}
        for op in ops:
            if not isinstance(op, (list, tuple)) or len(op)==0: raise SchemaError("bad op")
            tag=op[0]
            if tag=="insert":
                if len(op)!=3: raise SchemaError("bad insert")
                _, tname, row = op
                if tname not in self.tables: raise SchemaError("unknown table")
                if tname not in sim: sim[tname]=dict(self.tables[tname].pk_index)
                touched.add(tname)
                node=self.tables[tname]
                if not isinstance(row, dict): raise SchemaError("row must be dict")
                for k in row:
                    if k not in node.columns: raise SchemaError(f"unknown column {k}")
                if node.pk not in row or row[node.pk] is None: raise ConstraintError("missing pk")
                pkv=row[node.pk]
                if canon(pkv) in sim[tname]: raise ConstraintError("duplicate pk")
                full={c: copy.deepcopy(row.get(c, None)) for c in node.columns}
                changed.setdefault(tname,set()).add(canon(pkv))
                sim[tname][canon(pkv)]=tuple(full[c] for c in node.columns)
            elif tag=="update":
                if len(op)!=4: raise SchemaError("bad update")
                _, tname, pk, updates = op
                if tname not in self.tables: raise SchemaError("unknown table")
                if tname not in sim: sim[tname]=dict(self.tables[tname].pk_index)
                touched.add(tname)
                node=self.tables[tname]
                if not isinstance(updates, dict): raise SchemaError("updates must be dict")
                for k in updates:
                    if k not in node.columns: raise SchemaError(f"unknown column {k}")
                if canon(pk) not in sim[tname]: raise ConstraintError("pk not found")
                if node.pk in updates and not val_eq(updates[node.pk], pk) and not (updates[node.pk]==pk and type(updates[node.pk])==type(pk)):
                    # use type-safe: if not equal type-safely
                    if not val_eq(updates[node.pk], pk): raise ConstraintError("cannot modify pk")
                # also if pk value present but val_eq false handled above; if val_eq true ok
                old=sim[tname][canon(pk)]
                rowdict=dict(zip(node.columns, old))
                for k,v in updates.items(): rowdict[k]=copy.deepcopy(v)
                changed.setdefault(tname,set()).add(canon(pk))
                sim[tname][canon(pk)]=tuple(rowdict[c] for c in node.columns)
            elif tag=="delete":
                if len(op)!=3: raise SchemaError("bad delete")
                _, tname, pk = op
                if tname not in self.tables: raise SchemaError("unknown table")
                if tname not in sim: sim[tname]=dict(self.tables[tname].pk_index)
                touched.add(tname)
                if canon(pk) not in sim[tname]: raise ConstraintError("pk not found")
                changed.setdefault(tname,set()).add(canon(pk))
                del sim[tname][canon(pk)]
            else:
                raise SchemaError(f"unknown op {tag}")
        # commit: compute net deltas per table
        deltas={}  # tname -> {key:[delta,row]}
        for tname in touched:
            node=self.tables[tname]; old_pk=node.pk_index; new_pk=sim[tname]
            keys=changed.get(tname, set())
            d={}
            for ck in keys:
                if old_pk.get(ck)==new_pk.get(ck): continue
                if ck in old_pk:
                    k=key_of(old_pk[ck]); d[k]=[d.get(k,[0,old_pk[ck]])[0]-1, old_pk[ck]]
                if ck in new_pk:
                    k=key_of(new_pk[ck]); d[k]=[d.get(k,[0,new_pk[ck]])[0]+1, new_pk[ck]]
            d={k:v for k,v in d.items() if v[0]!=0}
            if d: deltas[tname]=d
        # apply to base tables
        for tname, d in deltas.items():
            node=self.tables[tname]; node.pk_index=sim[tname]
            for k,(delta,row) in d.items():
                if k in node.counts:
                    node.counts[k][0]+=delta
                    if node.counts[k][0]==0: del node.counts[k]
                    else: node.counts[k][1]=row
                else:
                    node.counts[k]=[delta, row]
        # propagate views in creation order
        view_deltas={}
        for vname in self.view_order:
            view=self.views[vname]
            src_deltas=[]
            for s in view.sources:
                if s in deltas: src_deltas.append(deltas[s])
                elif s in view_deltas: src_deltas.append(view_deltas[s])
                else: src_deltas.append({})
            out=self._update_view(view, src_deltas)
            if out: 
                view_deltas[vname]=out
                for k,(delta,row) in out.items():
                    if k in view.counts:
                        view.counts[k][0]+=delta
                        if view.counts[k][0]==0: del view.counts[k]
                        else: view.counts[k][1]=row
                    else:
                        view.counts[k]=[delta, row]
        self.version+=1
        # notify
        for vname in self.view_order:
            if vname not in view_deltas: continue
            d=view_deltas[vname]
            for sub_id,(vn,cb) in list(self.subs.items()):
                if vn!=vname: continue
                pairs=[(delta, {c: copy.deepcopy(row[i]) for i,c in enumerate(self.views[vname].schema)}) for k,(delta,row) in d.items() if delta!=0]
                cb(vname, pairs)
        return self.version

    # ---------- view creation ----------
    def create_view(self, name, spec):
        if not isinstance(name, str) or not name: raise SchemaError("invalid view name")
        if name in self.tables or name in self.views: raise SchemaError("duplicate name")
        if not isinstance(spec, dict) or "op" not in spec: raise SchemaError("bad spec")
        op=spec["op"]
        # parse, validate, compute schema & sources; may raise
        schema, sources = self._validate_spec(spec)
        view=ViewNode(name, spec, schema, sources)
        self.views[name]=view; self.view_order.append(name)
        try:
            self._init_view(view)
        except Exception:
            del self.views[name]; self.view_order.remove(name)
            raise
    def drop_view(self, name):
        if name not in self.views: raise SchemaError("unknown view")
        for vn in self.view_order:
            if vn==name: continue
            if name in self.views[vn].sources: raise DependencyError(f"{name} has dependents")
        del self.views[name]; self.view_order.remove(name)
        self.subs={sid:v for sid,v in self.subs.items() if v[0]!=name}

    def _validate_spec(self, spec):
        op=spec["op"]
        if op=="filter":
            if "source" not in spec or "where" not in spec: raise SchemaError("filter missing fields")
            cols=self._schema_of(spec["source"]); check_predicates(spec["where"], cols)
            return list(cols), [spec["source"]]
        if op=="project":
            if "source" not in spec or "columns" not in spec: raise SchemaError("project missing")
            cols=self._schema_of(spec["source"])
            if not isinstance(spec["columns"], dict) or len(spec["columns"])==0: raise SchemaError("project columns empty")
            cs=set(cols)
            for out,expr in spec["columns"].items(): validate_expr(expr, cs)
            return list(spec["columns"].keys()), [spec["source"]]
        if op=="distinct":
            cols=self._schema_of(spec["source"]); return list(cols), [spec["source"]]
        if op=="join":
            if "left" not in spec or "right" not in spec or "on" not in spec: raise SchemaError("join missing")
            lcols=self._schema_of(spec["left"]); rcols=self._schema_of(spec["right"])
            if not isinstance(spec["on"], (list,tuple)) or len(spec["on"])==0: raise SchemaError("join on empty")
            for pair in spec["on"]:
                if not isinstance(pair,(list,tuple)) or len(pair)!=2: raise SchemaError("bad on")
                if pair[0] not in lcols or pair[1] not in rcols: raise SchemaError("unknown join col")
            how=spec.get("how","inner")
            if how not in ("inner","left","semi","anti"): raise SchemaError("bad how")
            lp=spec.get("left_prefix",""); rp=spec.get("right_prefix","")
            if not isinstance(lp,str) or not isinstance(rp,str): raise SchemaError("bad prefix")
            if how in ("inner","left"):
                out=[lp+c for c in lcols]+[rp+c for c in rcols]
                if len(set(out))!=len(out): raise SchemaError("join column collision")
            else:
                out=[lp+c for c in lcols]
                if len(set(out))!=len(out): raise SchemaError("join column collision")
            return out, [spec["left"], spec["right"]]
        if op=="aggregate":
            if "source" not in spec or "group_by" not in spec or "aggs" not in spec: raise SchemaError("aggregate missing")
            cols=self._schema_of(spec["source"])
            gb=spec["group_by"]
            if not isinstance(gb,(list,tuple)): raise SchemaError("bad group_by")
            for c in gb:
                if c not in cols: raise SchemaError("unknown group col")
            if len(set(gb))!=len(gb): raise SchemaError("duplicate group_by")
            aggs=spec["aggs"]
            if not isinstance(aggs, dict) or len(aggs)==0: raise SchemaError("aggs empty")
            for out,(func,col) in aggs.items():
                if not isinstance(func,str) or func.upper() not in ("COUNT","SUM","AVG","MIN","MAX"): raise SchemaError("bad agg func")
                if func.upper()=="COUNT" and col=="*": pass
                elif col not in cols: raise SchemaError("unknown agg col")
            out=list(gb)+list(aggs.keys())
            if len(set(out))!=len(out): raise SchemaError("agg output collision")
            having=spec.get("having", None)
            if having is not None: check_predicates(having, out)
            return out, [spec["source"]]
        if op=="union_all":
            srcs=spec.get("sources")
            if not isinstance(srcs,(list,tuple)) or len(srcs)<2: raise SchemaError("union_all needs >=2")
            schemas=[self._schema_of(s) for s in srcs]
            if any(s!=schemas[0] for s in schemas): raise SchemaError("union_all schema mismatch")
            return list(schemas[0]), list(srcs)
        if op=="recursive_union":
            if "base" not in spec or "step_right" not in spec or "on" not in spec or "project" not in spec: raise SchemaError("recursive missing")
            bcols=self._schema_of(spec["base"]); scols=self._schema_of(spec["step_right"])
            if not isinstance(spec["on"],(list,tuple)) or len(spec["on"])==0: raise SchemaError("recursive on empty")
            for pair in spec["on"]:
                if not isinstance(pair,(list,tuple)) or len(pair)!=2: raise SchemaError("bad on")
                if pair[0] not in bcols or pair[1] not in scols: raise SchemaError("unknown recursive col")
            if not isinstance(spec["project"], dict) or len(spec["project"])==0: raise SchemaError("project empty")
            if list(spec["project"].keys())!=list(bcols): raise SchemaError("project must match base columns")
            rp=spec.get("rec_prefix","rec_"); sp=spec.get("step_prefix","step_")
            if not isinstance(rp,str) or not isinstance(sp,str): raise SchemaError("bad prefix")
            combined=[rp+c for c in bcols]+[sp+c for c in scols]
            if len(set(combined))!=len(combined): raise SchemaError("prefix collision")
            for expr in spec["project"].values(): validate_expr(expr, set(combined))
            mi=spec.get("max_iterations",1000)
            if not isinstance(mi,int) or isinstance(mi,bool) or mi<1: raise SchemaError("bad max_iterations")
            return list(bcols), [spec["base"], spec["step_right"]]
        if op=="window":
            if "source" not in spec or "partition_by" not in spec or "order_by" not in spec or "windows" not in spec: raise SchemaError("window missing")
            cols=self._schema_of(spec["source"])
            pb=spec["partition_by"]
            if not isinstance(pb,(list,tuple)): raise SchemaError("bad partition_by")
            for c in pb:
                if c not in cols: raise SchemaError("unknown partition col")
            validate_order_by(spec["order_by"], cols)
            wins=spec["windows"]
            if not isinstance(wins,dict) or len(wins)==0: raise SchemaError("windows empty")
            for out,(func,col) in wins.items():
                if not isinstance(func,str) or func.upper() not in ("ROW_NUMBER","RANK","DENSE_RANK","RUNNING_SUM","LAG","LEAD"): raise SchemaError("bad window func")
                if func.upper() in ("ROW_NUMBER","RANK","DENSE_RANK") and col is not None: raise SchemaError("window func requires None col")
                if func.upper() in ("RUNNING_SUM","LAG","LEAD") and col not in cols: raise SchemaError("unknown window col")
            out=list(cols)+list(wins.keys())
            if len(set(out))!=len(out): raise SchemaError("window output collision")
            return out, [spec["source"]]
        if op=="top_k":
            if "source" not in spec or "partition_by" not in spec or "order_by" not in spec or "k" not in spec: raise SchemaError("top_k missing")
            cols=self._schema_of(spec["source"])
            pb=spec["partition_by"]
            if not isinstance(pb,(list,tuple)): raise SchemaError("bad partition_by")
            for c in pb:
                if c not in cols: raise SchemaError("unknown partition col")
            validate_order_by(spec["order_by"], cols)
            k=spec["k"]
            if not isinstance(k,int) or isinstance(k,bool) or k<0: raise SchemaError("bad k")
            return list(cols), [spec["source"]]
        raise SchemaError(f"unknown op {op}")

    def _init_view(self, view):
        if view.op=="recursive_union":
            self._init_recursive(view)
            # counts built in _init_recursive
            return
        # build delta from all sources
        src_deltas=[]
        for s in view.sources:
            node=self._source_node(s)
            d={}
            if isinstance(node, TableNode):
                items=[(k,v[0],v[1]) for k,v in node.counts.items()]
            else:
                items=[(k,v[0],v[1]) for k,v in node.counts.items()]
            for k,c,row in items: d[k]=[c,row]
            src_deltas.append(d)
        out=self._update_view(view, src_deltas)
        for k,(delta,row) in out.items():
            if delta: view.counts[k]=[delta,row]

    # ---------- update dispatch ----------
    def _update_view(self, view, src_deltas):
        # src_deltas aligned with view.sources (dict key->[delta,row])
        if view.op=="filter": return self._upd_filter(view, src_deltas[0])
        if view.op=="project": return self._upd_project(view, src_deltas[0])
        if view.op=="distinct": return self._upd_distinct(view, src_deltas[0])
        if view.op=="join": return self._upd_join(view, src_deltas)
        if view.op=="aggregate": return self._upd_aggregate(view, src_deltas[0])
        if view.op=="union_all":
            out={}
            for d in src_deltas:
                for k,(delta,row) in d.items():
                    if k in out: out[k][0]+=delta
                    else: out[k]=[delta,row]
            return {k:v for k,v in out.items() if v[0]!=0}
        if view.op=="recursive_union": return self._upd_recursive(view, src_deltas)
        if view.op=="window": return self._upd_window(view, src_deltas[0])
        if view.op=="top_k": return self._upd_topk(view, src_deltas[0])
        return {}

    def _upd_filter(self, view, d):
        cols=view.spec["source"] and self._schema_of(view.spec["source"])
        # predicate indices precomputed? recompute cheap
        preds=[(cols.index(c), op, val) for c,op,val in view.spec["where"]]
        out={}
        for k,(delta,row) in d.items():
            if all(eval_pred(row[i], op, val) for i,op,val in preds):
                out[k]=[delta,row]
        return out
    def _upd_project(self, view, d):
        spec=view.spec; out={}
        for k,(delta,row) in d.items():
            rd=dict(zip(self._schema_of(spec["source"]), row))
            new=tuple(eval_expr(expr, rd) for expr in spec["columns"].values())
            nk=key_of(new)
            if nk in out: out[nk][0]+=delta
            else: out[nk]=[delta,new]
        return {k:v for k,v in out.items() if v[0]!=0}
    def _upd_distinct(self, view, d):
        src=self._source_node(view.spec["source"])
        counts = src.counts if isinstance(src, TableNode) else src.counts
        out={}
        for k,(delta,row) in d.items():
            after=counts.get(k,[0,None])[0]
            before=after-delta
            if before==0 and after>0: out[k]=[1,row]
            elif before>0 and after==0: out[k]=[-1,row]
        return out

    # aggregate state: groups dict gkey-> state dict
    def _agg_init_state(self, view):
        view.state['groups']={}
        view.state['prev_out']={}  # gkey -> key or None (output key)
    def _upd_aggregate(self, view, d):
        if 'groups' not in view.state: self._agg_init_state(view)
        spec=view.spec; gb=spec["group_by"]; aggs=spec["aggs"]
        agg_items=list(aggs.items())
        src_cols=self._schema_of(spec["source"])
        gb_idx=[src_cols.index(c) for c in gb]
        agg_idx=[]
        for out,(func,col) in agg_items:
            agg_idx.append((func.upper(), col, src_cols.index(col) if col!="*" else -1))
        affected=set()
        for k,(delta,row) in d.items():
            gkey=tuple(canon(row[i]) for i in gb_idx)
            st=view.state['groups'].get(gkey)
            if st is None:
                st={'row_count':0,'agg':[]}
                for func,col,_ in agg_idx:
                    st['agg'].append({'cnt_star':0,'cnt':0,'sum':0,'vals':{}})  # vals counter for min/max by canon
                view.state['groups'][gkey]=st
            st['row_count']+=delta
            for ai,(func,col,ci) in enumerate(agg_idx):
                a=st['agg'][ai]
                if func=="COUNT" and col=="*":
                    a['cnt_star']+=delta
                else:
                    v=row[ci]
                    if v is not None:
                        a['cnt']+=delta
                        if func in ("SUM","AVG"):
                            a['sum']+=delta*v
                        if func in ("MIN","MAX"):
                            ck=canon(v)
                            if ck in a['vals']:
                                a['vals'][ck][0]+=delta
                                if a['vals'][ck][0]==0: del a['vals'][ck]
                            elif delta>0:
                                a['vals'][ck]=[delta, v]
            affected.add(gkey)
            if st['row_count']==0:
                # remove group state (but keep prev_out handling)
                del view.state['groups'][gkey]
        out={}
        having=spec.get("having", None)
        for gkey in affected:
            # previous output
            prev_key=view.state['prev_out'].pop(gkey, None)
            new_key=None
            st=view.state['groups'].get(gkey)
            # global group always produce
            if gb or st is not None:
                # build group values: representative values from gkey? Need actual values.
                # Recover from gkey canon: store representative in affected processing? Use stored?
                # We stored group representative in state? Add: use first row? Instead maintain rep dict
                rep=view.state.get('rep',{}).get(gkey)
                if rep is None:
                    # derive from canon (lossy for numeric int/float but value preserved via canon numeric)
                    rep=tuple(c[1] if len(c)>1 else None for c in gkey)
                    # canon for 'z' has no value -> None handled above (len 1)
                    rep=tuple(None if c[0]=='z' else c[1] for c in gkey)
                vals=[]
                if st is None and gb:
                    if prev_key is not None:
                        out[prev_key]=[-1, view.state.get('prev_rows',{}).get(gkey)]
                    view.state.get('prev_rows',{}).pop(gkey, None)
                    continue
                if st is None:
                    # global empty group: st removed; create zero state
                    # compute from empty
                    agg_vals=[]
                    for func,col,_ in agg_idx:
                        if func=="COUNT": agg_vals.append(0)
                        else: agg_vals.append(None)
                    out_row=tuple(agg_vals)
                else:
                    agg_vals=[]
                    for ai,(func,col,ci) in enumerate(agg_idx):
                        a=st['agg'][ai]
                        if func=="COUNT" and col=="*": agg_vals.append(a['cnt_star'])
                        elif func=="COUNT": agg_vals.append(a['cnt'])
                        elif func=="SUM": agg_vals.append(a['sum'] if a['cnt']>0 else None)
                        elif func=="AVG": agg_vals.append((a['sum']/a['cnt']) if a['cnt']>0 else None)
                        elif func=="MIN":
                            agg_vals.append(min((v[1] for v in a['vals'].values()), key=lambda x: x, default=None) if a['vals'] else None)
                        elif func=="MAX":
                            agg_vals.append(max((v[1] for v in a['vals'].values()), key=lambda x: x, default=None) if a['vals'] else None)
                    out_row=tuple(rep)+tuple(agg_vals)
                # having
                if having:
                    rd=dict(zip(view.schema, out_row))
                    if not all(eval_pred(rd[c], op, val) for c,op,val in having):
                        new_key=None
                    else:
                        new_key=key_of(out_row)
                else:
                    new_key=key_of(out_row)
                if new_key is not None:
                    view.state['prev_out'][gkey]=new_key
                    if prev_key is not None and prev_key!=new_key:
                        # prev row need representative: stored in prev_rows
                        prow=view.state['prev_rows'].get(gkey)
                        out[prev_key]=[-1, prow]
                    if prev_key!=new_key:
                        out[new_key]=[out.get(new_key,[0,out_row])[0]+1, out_row]
                    # if prev_key == new_key no change
                else:
                    if prev_key is not None:
                        prow=view.state['prev_rows'].get(gkey)
                        out[prev_key]=[-1, prow]
                if new_key is not None:
                    view.state.setdefault('prev_rows',{})[gkey]=out_row if False else view.state['prev_rows'].get(gkey) if False else None
                    # store properly below
                # fix prev_rows storage
                if new_key is not None:
                    view.state.setdefault('prev_rows',{})[gkey]=out_row
                elif gkey in view.state.get('prev_rows',{}):
                    del view.state['prev_rows'][gkey]
            # rep update handled outside? need rep for future: store rep from current delta rows
        # update rep map from d rows
        repmap=view.state.setdefault('rep',{})
        for k,(delta,row) in d.items():
            gkey=tuple(canon(row[i]) for i in gb_idx)
            repmap[gkey]=tuple(row[i] for i in gb_idx)
        # clean rep for removed groups (non-global)
        if gb:
            for gk in list(repmap):
                if gk not in view.state['groups']:
                    # may still need? no, group gone
                    pass
        return {k:v for k,v in out.items() if v[0]!=0}

    # join
    def _join_key(self, view, row, side):
        # side left/right
        pairs=view.spec["on"]
        if side=="left":
            cols=self._schema_of(view.spec["left"])
        else:
            cols=self._schema_of(view.spec["right"])
        vals=[]
        for lc,rc in pairs:
            vals.append(row[cols.index(lc if side=="left" else rc)])
        if any(v is None for v in vals): return None
        return tuple(canon(v) for v in vals)
    def _upd_join(self, view, src_deltas):
        if 'Lidx' not in view.state:
            view.state['Lidx']={}; view.state['Ridx']={}
        how=view.spec.get("how","inner")
        lp=view.spec.get("left_prefix",""); rp=view.spec.get("right_prefix","")
        lcols=self._schema_of(view.spec["left"]); rcols=self._schema_of(view.spec["right"])
        out={}
        def add_out(k, delta, row):
            if k in out: out[k][0]+=delta
            else: out[k]=[delta,row]
        # left delta
        for k,(delta,row) in src_deltas[0].items():
            jk=self._join_key(view,row,"left")
            if how=="inner":
                if jk and jk in view.state['Ridx']:
                    for rk,(cnt,rrow) in view.state['Ridx'][jk].items():
                        comb=row+rrow; add_out(key_of(comb), delta*cnt, comb)
            elif how=="left":
                matched=False
                if jk and jk in view.state['Ridx'] and view.state['Ridx'][jk]:
                    matched=True
                    for rk,(cnt,rrow) in view.state['Ridx'][jk].items():
                        comb=row+rrow; add_out(key_of(comb), delta*cnt, comb)
                if not matched:
                    padded=row+tuple([None]*len(rcols)); add_out(key_of(padded), delta, padded)
            elif how=="semi":
                if jk and jk in view.state['Ridx'] and any(c>0 for c,_ in view.state['Ridx'][jk].values()):
                    add_out(k, delta, row)
            elif how=="anti":
                if not (jk and jk in view.state['Ridx'] and any(c>0 for c,_ in view.state['Ridx'][jk].values())):
                    add_out(k, delta, row)
            # update Lidx
            if jk:
                d=view.state['Lidx'].setdefault(jk,{})
                if k in d: d[k]=[d[k][0]+delta, row]
                else: d[k]=[delta,row]
                if d.get(k,[0])[0]==0: d.pop(k,None)
        # right delta
        for k,(delta,row) in src_deltas[1].items():
            jk=self._join_key(view,row,"right")
            if jk:
                before_total=sum(c for c,_ in view.state['Ridx'].get(jk,{}).values())
                # update Ridx first
                d=view.state['Ridx'].setdefault(jk,{})
                if k in d: d[k]=[d[k][0]+delta, row]
                else: d[k]=[delta,row]
                if d.get(k,[0])[0]==0: d.pop(k,None)
                after_total=before_total+delta
                left_rows=view.state['Lidx'].get(jk,{})
                if how=="inner":
                    for lk,(cnt,lrow) in left_rows.items():
                        comb=lrow+row; add_out(key_of(comb), delta*cnt, comb)
                elif how=="left":
                    for lk,(cnt,lrow) in left_rows.items():
                        comb=lrow+row; add_out(key_of(comb), delta*cnt, comb)
                        if before_total==0 and after_total>0:
                            padded=lrow+tuple([None]*len(rcols)); add_out(key_of(padded), -cnt, padded)
                        elif before_total>0 and after_total==0:
                            padded=lrow+tuple([None]*len(rcols)); add_out(key_of(padded), cnt, padded)
                elif how=="semi":
                    if before_total==0 and after_total>0:
                        for lk,(cnt,lrow) in left_rows.items(): add_out(lk, cnt, lrow)
                    elif before_total>0 and after_total==0:
                        for lk,(cnt,lrow) in left_rows.items(): add_out(lk, -cnt, lrow)
                elif how=="anti":
                    if before_total==0 and after_total>0:
                        for lk,(cnt,lrow) in left_rows.items(): add_out(lk, -cnt, lrow)
                    elif before_total>0 and after_total==0:
                        for lk,(cnt,lrow) in left_rows.items(): add_out(lk, cnt, lrow)
            else:
                # no match, nothing for any how (left rows unaffected)
                pass
        return {k:v for k,v in out.items() if v[0]!=0}

    # window / topk shared sorted partitions
    def _part_key(self, view, row):
        cols=self._schema_of(view.spec["source"])
        return tuple(canon(row[cols.index(c)]) for c in view.spec["partition_by"])
    def _window_init(self, view):
        view.state['parts']={}; view.state['part_out']={}
        view.state['cmp']=make_cmp(validate_order_by(view.spec["order_by"], self._schema_of(view.spec["source"])), self._schema_of(view.spec["source"]), {c:i for i,c in enumerate(self._schema_of(view.spec["source"]))})
    def _upd_window(self, view, d):
        if 'parts' not in view.state: self._window_init(view)
        cols=self._schema_of(view.spec["source"])
        affected=set()
        for k,(delta,row) in d.items():
            pk=self._part_key(view,row); affected.add(pk)
            lst=view.state['parts'].setdefault(pk,[])
            if delta>0:
                for _ in range(delta):
                    idx=bisect_left_list(lst, row, view.state['cmp']); lst.insert(idx,row)
            else:
                for _ in range(-delta):
                    idx=bisect_left_list(lst, row, view.state['cmp'])
                    # find exact row
                    while idx < len(lst) and view.state['cmp'](lst[idx], row)!=0: idx+=1
                    if idx < len(lst): del lst[idx]
        out={}
        # precompute order indices
        ob=validate_order_by(view.spec["order_by"], cols)
        ob_idx=[cols.index(c) for c,_ in ob]
        wins=list(view.spec["windows"].items())
        for pk in affected:
            lst=view.state['parts'].get(pk,[])
            new_counts={}
            # compute ranks
            ranks=[]; dense=0; prev_key=None; run_sum=None
            for i,row in enumerate(lst):
                for out_col,(func,col) in wins:
                    if func.upper()=="RUNNING_SUM":
                        v=row[cols.index(col)]
                        if v is not None: run_sum=(v if run_sum is None else run_sum+v)
                        break
                key=tuple(canon(row[j]) for j in ob_idx)
                if i==0 or key!=prev_key:
                    dense+=1
                    rank=i+1
                prev_key=key
                vals={}
                for out_col,(func,col) in wins:
                    if func.upper()=="ROW_NUMBER": vals[out_col]=i+1
                    elif func.upper()=="RANK": vals[out_col]=rank
                    elif func.upper()=="DENSE_RANK": vals[out_col]=dense
                    elif func.upper()=="RUNNING_SUM":
                        vals[out_col]=run_sum
                    elif func.upper()=="LAG":
                        vals[out_col]=lst[i-1][cols.index(col)] if i>0 else None
                    elif func.upper()=="LEAD":
                        vals[out_col]=lst[i+1][cols.index(col)] if i+1<len(lst) else None
                out_row=row+tuple(vals[out_col] for out_col,_ in wins)
                ok=key_of(out_row)
                if ok in new_counts: new_counts[ok][0]+=1
                else: new_counts[ok]=[1,out_row]
            old=view.state['part_out'].get(pk,{})
            for ok,(cnt,row) in new_counts.items():
                if old.get(ok,[0])[0]!=cnt: out[ok]=[cnt-old.get(ok,[0])[0], row]
            for ok,(cnt,row) in old.items():
                if ok not in new_counts: out[ok]=[-cnt,row]
            view.state['part_out'][pk]=new_counts
        return {k:v for k,v in out.items() if v[0]!=0}
    def _upd_topk(self, view, d):
        if 'parts' not in view.state:
            view.state['parts']={}; view.state['part_top']={}
            view.state['cmp']=make_cmp(validate_order_by(view.spec["order_by"], self._schema_of(view.spec["source"])), self._schema_of(view.spec["source"]), {c:i for i,c in enumerate(self._schema_of(view.spec["source"]))})
        k=view.spec["k"]; affected=set()
        for kk,(delta,row) in d.items():
            pk=self._part_key(view,row); affected.add(pk)
            lst=view.state['parts'].setdefault(pk,[])
            if delta>0:
                for _ in range(delta):
                    idx=bisect_left_list(lst,row,view.state['cmp']); lst.insert(idx,row)
            else:
                for _ in range(-delta):
                    idx=bisect_left_list(lst,row,view.state['cmp'])
                    while idx < len(lst) and view.state['cmp'](lst[idx],row)!=0: idx+=1
                    if idx < len(lst): del lst[idx]
        out={}
        for pk in affected:
            lst=view.state['parts'].get(pk,[])[:k]
            new={}
            for row in lst:
                kk=key_of(row)
                if kk in new: new[kk][0]+=1
                else: new[kk]=[1,row]
            old=view.state['part_top'].get(pk,{})
            for kk,(cnt,row) in new.items():
                if old.get(kk,[0])[0]!=cnt: out[kk]=[cnt-old.get(kk,[0])[0], row]
            for kk,(cnt,row) in old.items():
                if kk not in new: out[kk]=[-cnt,row]
            view.state['part_top'][pk]=new
        return {k:v for k,v in out.items() if v[0]!=0}

    # recursive
    def _rec_derive(self, view, r, s):
        spec=view.spec; bcols=self._schema_of(spec["base"]); scols=self._schema_of(spec["step_right"])
        rd={}
        for c,v in zip(bcols, r): rd[spec.get("rec_prefix","rec_")+c]=v
        for c,v in zip(scols, s): rd[spec.get("step_prefix","step_")+c]=v
        return tuple(eval_expr(expr, rd) for expr in spec["project"].values())
    def _rec_match_key(self, view, row, side):
        spec=view.spec
        if side=="rec": cols=self._schema_of(spec["base"])
        else: cols=self._schema_of(spec["step_right"])
        vals=[]
        for rc,sc in spec["on"]:
            vals.append(row[cols.index(rc if side=="rec" else sc)])
        if any(v is None for v in vals): return None
        return tuple(canon(v) for v in vals)
    def _build_step_index(self, step_rows_set):
        idx={}
        # need view context for match key; caller supplies view
        return idx
    def _init_recursive(self, view):
        view.state['R']=set()  # set of row tuples
        # step index: key -> set of row tuples
        step_node=self._source_node(view.spec["step_right"])
        step_rows={v[1] for v in step_node.counts.values() if v[0]>0}
        idx={}
        for s in step_rows:
            jk=self._rec_match_key(view,s,"step")
            if jk: idx.setdefault(jk,set()).add(s)
        view.state['step_idx']=idx
        base_node=self._source_node(view.spec["base"])
        queue=[]
        for v in base_node.counts.values():
            if v[0]>0 and v[1] not in view.state['R']:
                view.state['R'].add(v[1]); queue.append(v[1])
        # BFS
        qi=0
        while qi < len(queue):
            r=queue[qi]; qi+=1
            jk=self._rec_match_key(view,r,"rec")
            if jk and jk in idx:
                for s in idx[jk]:
                    nr=self._rec_derive(view,r,s)
                    if nr not in view.state['R']:
                        view.state['R'].add(nr); queue.append(nr)
        for r in view.state['R']:
            view.counts[key_of(r)]=[1,r]
    def _upd_recursive(self, view, src_deltas):
        base_d=src_deltas[0]; step_d=src_deltas[1]
        if not base_d and not step_d: return {}
        # compute distinct added/removed for base and step using source counts (already updated)
        def distinct_changes(d, source_name):
            node=self._source_node(source_name); added=set(); removed=set()
            for k,(delta,row) in d.items():
                after=node.counts.get(k,[0])[0]; before=after-delta
                if before==0 and after>0: added.add(row)
                elif before>0 and after==0: removed.add(row)
            return added, removed
        base_added, base_removed=distinct_changes(base_d, view.spec["base"])
        step_added, step_removed=distinct_changes(step_d, view.spec["step_right"])
        # snapshot step_before index (state holds before)
        step_before_idx=view.state.get('step_idx',{})
        step_before_rows=set()
        for s in step_before_idx.values(): step_before_rows|=s
        # Build step_before set also from removed? step_before_idx should contain all before rows; if step_d empty, it's current.
        # If there were step rows not indexed due to None keys, they are irrelevant.
        # Rebuild after index from current source counts
        step_node=self._source_node(view.spec["step_right"])
        step_after_rows={v[1] for v in step_node.counts.values() if v[0]>0}
        step_after_idx={}
        for s in step_after_rows:
            jk=self._rec_match_key(view,s,"step")
            if jk: step_after_idx.setdefault(jk,set()).add(s)
        R=view.state['R']
        removed_R=set()  # rows removed from R overall (net delta computed at end via before/after snapshot)
        R_before=set(R)
        # deletion phase
        if base_removed or step_removed:
            affected=set()
            queue=[]
            for r in base_removed:
                if r in R and r not in affected: affected.add(r); queue.append(r)
            # rows derived via removed step rows
            for r in list(R):
                if r in affected: continue
                jk=self._rec_match_key(view,r,"rec")
                if not jk: continue
                # check removed step rows matching
                for s in step_removed:
                    if self._rec_match_key(view,s,"step")==jk:
                        nr=self._rec_derive(view,r,s)
                        if nr in R and nr not in affected:
                            affected.add(nr); queue.append(nr)
            # closure using step_before
            qi=0
            while qi < len(queue):
                r=queue[qi]; qi+=1
                jk=self._rec_match_key(view,r,"rec")
                if jk and jk in step_before_idx:
                    for s in step_before_idx[jk]:
                        nr=self._rec_derive(view,r,s)
                        if nr in R and nr not in affected:
                            affected.add(nr); queue.append(nr)
            for r in affected: R.discard(r)
            # re-derive from remaining R using step_after
            seeds=[]
            for r in list(R):
                jk=self._rec_match_key(view,r,"rec")
                if jk and jk in step_after_idx:
                    for s in step_after_idx[jk]:
                        if self._rec_derive(view,r,s) in affected:
                            seeds.append(r); break
            q=seeds[:]
            qi=0
            while qi < len(q):
                r=q[qi]; qi+=1
                jk=self._rec_match_key(view,r,"rec")
                if jk and jk in step_after_idx:
                    for s in step_after_idx[jk]:
                        nr=self._rec_derive(view,r,s)
                        if nr in affected and nr not in R:
                            R.add(nr); q.append(nr)
        # addition phase
        if base_added or step_added:
            queue=[]
            for r in base_added:
                if r not in R: R.add(r); queue.append(r)
            # new step edges from existing R
            if step_added:
                for r in list(R):
                    jk=self._rec_match_key(view,r,"rec")
                    if not jk: continue
                    for s in step_added:
                        if self._rec_match_key(view,s,"step")==jk:
                            nr=self._rec_derive(view,r,s)
                            if nr not in R and nr not in queue:
                                R.add(nr); queue.append(nr)
            qi=0
            while qi < len(queue):
                r=queue[qi]; qi+=1
                jk=self._rec_match_key(view,r,"rec")
                if jk and jk in step_after_idx:
                    for s in step_after_idx[jk]:
                        nr=self._rec_derive(view,r,s)
                        if nr not in R: R.add(nr); queue.append(nr)
        view.state['step_idx']=step_after_idx
        out={}
        for r in R_before - R: out[key_of(r)]=[-1,r]
        for r in R - R_before: out[key_of(r)]=[1,r]
        return out

    # ---------- query / subscribe ----------
    def query_view(self, name, order_by=None, limit=None):
        if name not in self.views: raise SchemaError("unknown view")
        view=self.views[name]
        if limit is not None:
            if isinstance(limit,bool) or not isinstance(limit,int) or limit<0: raise SchemaError("bad limit")
        rows=[]
        for k,(cnt,row) in view.counts.items():
            rows.extend([row]*cnt)
        if order_by is not None:
            # validate
            if not isinstance(order_by,(list,tuple)): raise SchemaError("bad order_by")
            for item in order_by:
                if not isinstance(item,(list,tuple)) or len(item)!=2: raise SchemaError("bad order_by")
                if item[0] not in view.schema: raise SchemaError("unknown order col")
                if not isinstance(item[1],str) or item[1].upper() not in ("ASC","DESC"): raise SchemaError("bad direction")
            ob=[(c,d.upper()) for c,d in order_by]
            cmp=make_cmp(ob, view.schema, {c:i for i,c in enumerate(view.schema)})
            from functools import cmp_to_key
            rows.sort(key=cmp_to_key(cmp))
        if limit is not None: rows=rows[:limit]
        return [{c: copy.deepcopy(row[i]) for i,c in enumerate(view.schema)} for row in rows]
    def subscribe(self, view_name, callback):
        if view_name not in self.views: raise SchemaError("unknown view")
        sid=self.next_sub; self.next_sub+=1
        self.subs[sid]=(view_name, callback); return sid
    def unsubscribe(self, sub_id):
        if sub_id not in self.subs: raise KeyError(sub_id)
        del self.subs[sub_id]
