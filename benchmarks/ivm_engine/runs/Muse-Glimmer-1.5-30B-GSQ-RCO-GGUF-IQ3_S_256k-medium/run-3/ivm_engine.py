from __future__ import annotations
import heapq, bisect
from fractions import Fraction
from collections import Counter
from functools import cmp_to_key

class IVMError(Exception): pass
class SchemaError(IVMError): pass
class ConstraintError(IVMError): pass
class DependencyError(IVMError): pass

# ---------- canonical / type-safe ----------
def canon(v):
    if v is None: return ('none',)
    if isinstance(v, bool): return ('bool', v)
    if isinstance(v, (int, float)):
        # Fraction exact for int/float ( -0.0 -> 0)
        try: return ('num', Fraction(v))
        except Exception: return ('num', v)
    if isinstance(v, str): return ('str', v)
    return ('other', type(v).__name__, repr(v))

def is_num(v): return isinstance(v, (int, float)) and not isinstance(v, bool)

def eq_vals(a,b):
    return canon(a)==canon(b)

def compare_vals(a,b):
    # return -1/0/1 or None if incomparable
    if isinstance(a,bool) or isinstance(b,bool):
        if isinstance(a,bool) and isinstance(b,bool):
            return (a>b)-(a<b)
        return None
    if is_num(a) and is_num(b):
        return (a>b)-(a<b)
    if isinstance(a,str) and isinstance(b,str):
        return (a>b)-(a<b)
    return None

PRED_OPS = {"=","!=","<","<=",">",">=","IN","IS NULL","IS NOT NULL"}

def validate_pred_op(op):
    if op not in PRED_OPS: raise SchemaError(f"invalid predicate op {op!r}")

def validate_in_val(v):
    if not isinstance(v,(list,tuple,set,frozenset)): raise SchemaError("IN value must be iterable")

def eval_pred(value, op, val):
    if op=="IS NULL": return value is None
    if op=="IS NOT NULL": return value is not None
    if value is None or val is None:
        # for IN, val None? spec: comparing non-None against val=None ... IN val None is non-iterable anyway
        return False
    if op=="IN":
        for e in val:
            if eq_vals(value,e): return True
        return False
    c = compare_vals(value,val)
    if c is None: return False
    if op=="=": return c==0
    if op=="!=": return c!=0
    if op=="<": return c<0
    if op=="<=": return c<=0
    if op==">": return c>0
    if op==">=": return c>=0
    raise SchemaError(f"invalid predicate op {op!r}")

def eval_expr(expr, rowdict):
    # rowdict: name->value
    if isinstance(expr, str):
        return rowdict[expr]
    if isinstance(expr, (tuple,list)) and len(expr)>=1:
        kind = expr[0]
        if kind=="col":
            if len(expr)!=2: raise SchemaError("invalid col expr")
            return rowdict[expr[1]]
        if kind=="lit":
            if len(expr)!=2: raise SchemaError("invalid lit expr")
            return expr[1]
        if kind in ("add","sub","mul","div"):
            if len(expr)!=3: raise SchemaError("invalid arithmetic expr")
            a=eval_expr(expr[1], rowdict); b=eval_expr(expr[2], rowdict)
            if a is None or b is None: return None
            if not is_num(a) or not is_num(b): return None
            if kind=="add": return a+b
            if kind=="sub": return a-b
            if kind=="mul": return a*b
            if kind=="div":
                if b==0: return None
                return a/b
        if kind=="coalesce":
            if len(expr)<2: raise SchemaError("coalesce needs >=1 arg")
            for e in expr[1:]:
                v=eval_expr(e, rowdict)
                if v is not None: return v
            return None
        raise SchemaError(f"invalid expression {expr!r}")
    raise SchemaError(f"invalid expression {expr!r}")

def validate_expr(expr, avail_cols, seen=None):
    if isinstance(expr, str):
        if expr not in avail_cols: raise SchemaError(f"unknown column {expr!r}")
        return
    if isinstance(expr,(tuple,list)) and len(expr)>=1:
        kind=expr[0]
        if kind=="col":
            if len(expr)!=2 or expr[1] not in avail_cols: raise SchemaError("invalid col expr")
            return
        if kind=="lit":
            if len(expr)!=2: raise SchemaError("invalid lit expr")
            return
        if kind in ("add","sub","mul","div"):
            if len(expr)!=3: raise SchemaError("invalid arithmetic expr")
            validate_expr(expr[1],avail_cols); validate_expr(expr[2],avail_cols); return
        if kind=="coalesce":
            if len(expr)<2: raise SchemaError("coalesce needs >=1 arg")
            for e in expr[1:]: validate_expr(e,avail_cols)
            return
        raise SchemaError(f"invalid expression {expr!r}")
    raise SchemaError(f"invalid expression {expr!r}")

def row_key_of(tup):
    return tuple(canon(v) for v in tup)

def compare_rows(a,b, order_by, schema):
    # order_by list of (col, dir)
    idx={c:i for i,c in enumerate(schema)}
    for col,dirn in order_by:
        av=a[idx[col]]; bv=b[idx[col]]
        if av is None and bv is None: continue
        if av is None:
            return 1 if dirn.upper()=="ASC" else -1
        if bv is None:
            return -1 if dirn.upper()=="ASC" else 1
        c=compare_vals(av,bv)
        if c is None:
            # type rank deterministic
            ra=_type_rank(av); rb=_type_rank(bv)
            c=(ra>rb)-(ra<rb)
        if c!=0:
            return c if dirn.upper()=="ASC" else -c
    # tie-break remaining cols ASC None last
    used=set(c for c,_ in order_by)
    for col in schema:
        if col in used: continue
        av=a[idx[col]]; bv=b[idx[col]]
        if av is None and bv is None: continue
        if av is None: return 1
        if bv is None: return -1
        c=compare_vals(av,bv)
        if c is None:
            ra=_type_rank(av); rb=_type_rank(bv); c=(ra>rb)-(ra<rb)
        if c!=0: return c
    return 0

def _type_rank(v):
    if isinstance(v,bool): return 0
    if is_num(v): return 1
    if isinstance(v,str): return 2
    return 3

def validate_order_by(ob, cols):
    if not isinstance(ob,(list,tuple)) or len(ob)==0: raise SchemaError("order_by must be non-empty list")
    out=[]
    for item in ob:
        if not isinstance(item,(tuple,list)) or len(item)!=2: raise SchemaError("invalid order_by entry")
        col,dirn=item
        if col not in cols: raise SchemaError(f"unknown column {col!r} in order_by")
        if not isinstance(dirn,str) or dirn.upper() not in ("ASC","DESC"): raise SchemaError("invalid direction")
        out.append((col,dirn.upper()))
    return out

class Delta:
    def __init__(self):
        self.counts={}  # row_key -> int (nonzero)
        self.rep={}     # row_key -> tuple
    def add(self, key, rep, w):
        if w==0: return
        self.counts[key]=self.counts.get(key,0)+w
        if self.counts[key]==0: del self.counts[key]
        else: self.rep[key]=rep
    def __bool__(self): return bool(self.counts)

class SortKey:
    __slots__=("row","key","order_by","schema")
    def __init__(self,row,key,order_by,schema):
        self.row=row; self.key=key; self.order_by=order_by; self.schema=schema
    def __lt__(self,other):
        return compare_rows(self.row, other.row, self.order_by, self.schema)<0
    def __eq__(self,other):
        if not isinstance(other,SortKey): return False
        return self.key==other.key

class Node:
    def __init__(self,name,spec,columns,sources):
        self.name=name; self.spec=spec; self.columns=columns; self.sources=sources
        self.op=spec.get("op")
        self.counter={}  # row_key->count
        self.rep={}      # row_key->tuple
        self.state={}

class Table:
    def __init__(self,name,columns,pk):
        self.name=name; self.columns=columns; self.pk=pk
        self.rows={}  # pk_canon -> tuple (row)
        self.counter={}  # row_key -> count
        self.rep={}

class IVMEngine:
    def __init__(self):
        self.tables={}   # name -> Table
        self.views={}    # name -> Node
        self.view_order=[]  # names in creation order
        self.version=0
        self._sub_id=0
        self.subscribers={} # view_name -> {sub_id: callback}
        self._sub_owner={} # sub_id -> view_name

    # helpers
    def _exists(self,name): return name in self.tables or name in self.views
    def _source_columns(self,name):
        if name in self.tables: return list(self.tables[name].columns)
        if name in self.views: return list(self.views[name].columns)
        raise SchemaError(f"unknown source {name!r}")
    def _source_counter_rep(self,name):
        if name in self.tables:
            t=self.tables[name]
            cnt={}; rep={}
            for tup in t.rows.values():
                k=row_key_of(tup); cnt[k]=cnt.get(k,0)+1; rep[k]=tup
            return cnt,rep
        v=self.views[name]; return dict(v.counter), dict(v.rep)
    def _source_count_for_key(self,name,key):
        if name in self.tables: return self.tables[name].counter.get(key,0)
        return self.views[name].counter.get(key,0)
    def _check_name(self,name):
        if not isinstance(name,str) or name=="": raise SchemaError("name must be non-empty string")
        if self._exists(name): raise SchemaError(f"name {name!r} already exists")

    def create_table(self,name,columns,primary_key):
        if not isinstance(name,str) or name=="": raise SchemaError("invalid table name")
        if self._exists(name): raise SchemaError("duplicate table/view name")
        if not isinstance(columns,(list,tuple)) or len(columns)==0: raise SchemaError("columns empty")
        if len(set(columns))!=len(columns): raise SchemaError("duplicate columns")
        if primary_key not in columns: raise SchemaError("primary_key not in columns")
        self.tables[name]=Table(name,list(columns),primary_key)

    def table_columns(self,name):
        if name not in self.tables: raise SchemaError(f"unknown table {name!r}")
        return list(self.tables[name].columns)
    def view_columns(self,name):
        if name not in self.views: raise SchemaError(f"unknown view {name!r}")
        return list(self.views[name].columns)

    # ---------- batch ----------
    def apply_batch(self, ops):
        if not isinstance(ops,(list,tuple)): raise SchemaError("ops must be list")
        tentative={}  # name -> dict copy (lazy, only touched tables)
        def get_rows(name):
            if name in tentative: return tentative[name]
            return self.tables[name].rows
        def touch(name):
            if name not in tentative:
                tentative[name]=dict(self.tables[name].rows)
            return tentative[name]
        touched={}  # name -> set pk_canon
        for op in ops:
            if not isinstance(op,(tuple,list)) or len(op)==0: raise SchemaError("invalid operation")
            tag=op[0]
            if tag=="insert":
                if len(op)!=3: raise SchemaError("invalid insert")
                _,tname,row=op
                if tname not in self.tables: raise SchemaError(f"unknown table {tname!r}")
                t=self.tables[tname]
                if not isinstance(row,dict): raise SchemaError("row must be dict")
                for k in row:
                    if k not in t.columns: raise SchemaError(f"unknown column {k!r}")
                if t.pk not in row: raise ConstraintError("missing primary key")
                pk=row[t.pk]
                if pk is None: raise ConstraintError("primary key is None")
                pkk=canon(pk)
                if pkk in get_rows(tname): raise ConstraintError("duplicate primary key")
                tup=tuple(row.get(c,None) for c in t.columns)
                touch(tname)[pkk]=tup
                touched.setdefault(tname,set()).add(pkk)
            elif tag=="update":
                if len(op)!=4: raise SchemaError("invalid update")
                _,tname,pk,updates=op
                if tname not in self.tables: raise SchemaError(f"unknown table {tname!r}")
                t=self.tables[tname]
                if not isinstance(updates,dict): raise SchemaError("updates must be dict")
                for k in updates:
                    if k not in t.columns: raise SchemaError(f"unknown column {k!r}")
                pkk=canon(pk)
                if pkk not in get_rows(tname): raise ConstraintError("missing primary key on update")
                if t.pk in updates and not eq_vals(updates[t.pk], pk): raise ConstraintError("cannot modify primary key")
                old=get_rows(tname)[pkk]
                new=list(old)
                for c in t.columns:
                    if c in updates: new[t.columns.index(c)]=updates[c]
                touch(tname)[pkk]=tuple(new)
                touched.setdefault(tname,set()).add(pkk)
            elif tag=="delete":
                if len(op)!=3: raise SchemaError("invalid delete")
                _,tname,pk=op
                if tname not in self.tables: raise SchemaError(f"unknown table {tname!r}")
                pkk=canon(pk)
                if pkk not in get_rows(tname): raise ConstraintError("missing primary key on delete")
                del touch(tname)[pkk]
                touched.setdefault(tname,set()).add(pkk)
            else:
                raise SchemaError(f"unknown operation {tag!r}")
        table_deltas={}
        for name in self.tables:
            delta=Delta()
            if name in touched:
                for pkk in touched[name]:
                    old_tup=self.tables[name].rows.get(pkk)
                    new_tup=tentative[name].get(pkk) if name in tentative else None
                    if old_tup is None and new_tup is None: continue
                    if old_tup is not None and new_tup is not None and old_tup==new_tup: continue
                    if old_tup is not None:
                        delta.add(row_key_of(old_tup), old_tup, -1)
                    if new_tup is not None:
                        delta.add(row_key_of(new_tup), new_tup, 1)
            table_deltas[name]=delta
        for name,rows in tentative.items():
            self.tables[name].rows=rows
            # maintain counter/rep from delta
            for k,w in table_deltas[name].counts.items():
                nc=self.tables[name].counter.get(k,0)+w
                if nc<=0: self.tables[name].counter.pop(k,None); self.tables[name].rep.pop(k,None)
                else: self.tables[name].counter[k]=nc; self.tables[name].rep[k]=table_deltas[name].rep[k]
        source_deltas=dict(table_deltas)
        view_deltas={}
        for vname in self.view_order:
            node=self.views[vname]
            sd={s: source_deltas.get(s, Delta()) for s in node.sources}
            d=self._propagate(node, sd)
            view_deltas[vname]=d
            source_deltas[vname]=d
        self.version+=1
        for vname in self.view_order:
            d=view_deltas.get(vname)
            if not d or not d.counts: continue
            subs=self.subscribers.get(vname,{})
            if not subs: continue
            pairs=[]
            for k,w in d.counts.items():
                rep=d.rep.get(k)
                if rep is None: continue
                pairs.append((w, {c: rep[i] for i,c in enumerate(self.views[vname].columns)}))
            for cb in list(subs.values()):
                fresh=[(w, dict(r)) for w,r in pairs]
                cb(vname, fresh)
        return self.version

    def _apply_delta_to_node(self,node,delta):
        # update counter/rep
        for k,w in delta.counts.items():
            newc=node.counter.get(k,0)+w
            if newc<=0:
                node.counter.pop(k,None); node.rep.pop(k,None)
            else:
                node.counter[k]=newc
                if k in delta.rep: node.rep[k]=delta.rep[k]

    # ---------- propagate ----------
    def _propagate(self,node,sd):
        op=node.op
        if op=="filter": return self._prop_filter(node, sd[node.sources[0]])
        if op=="project": return self._prop_project(node, sd[node.sources[0]])
        if op=="distinct": return self._prop_distinct(node, sd[node.sources[0]])
        if op=="join": return self._prop_join(node, sd[node.sources[0]], sd[node.sources[1]])
        if op=="aggregate": return self._prop_aggregate(node, sd[node.sources[0]])
        if op=="union_all":
            d=Delta()
            for s in node.sources:
                for k,w in sd[s].counts.items():
                    d.add(k, sd[s].rep.get(k), w)
            self._apply_delta_to_node(node,d)
            return d
        if op=="recursive_union": return self._prop_recursive(node, sd[node.spec["base"]], sd[node.spec["step_right"]])
        if op=="window": return self._prop_window(node, sd[node.sources[0]])
        if op=="top_k": return self._prop_topk(node, sd[node.sources[0]])
        raise SchemaError(f"unknown op {op!r}")

    # filter
    def _prop_filter(self,node,delta):
        out=Delta()
        spec=node.spec
        for k,w in delta.counts.items():
            rep=delta.rep[k]
            rd={c:rep[i] for i,c in enumerate(self._source_columns(node.sources[0]))}
            if all(eval_pred(rd[col],op,val) for col,op,val in spec["_where"]):
                out.add(k,rep,w)
        self._apply_delta_to_node(node,out)
        return out
    def _prop_project(self,node,delta):
        out=Delta()
        src_cols=self._source_columns(node.sources[0])
        proj=node.spec["_proj"]  # list of (out, expr)
        for k,w in delta.counts.items():
            rep=delta.rep[k]
            rd={c:rep[i] for i,c in enumerate(src_cols)}
            out_tup=tuple(eval_expr(e,rd) for _,e in proj)
            out.add(row_key_of(out_tup), out_tup, w)
        self._apply_delta_to_node(node,out)
        return out
    def _prop_distinct(self,node,delta):
        out=Delta()
        for k,w in delta.counts.items():
            newc=self._source_count_for_key(node.sources[0],k); oldc=newc-w
            if oldc>=1 and newc==0: out.add(k, delta.rep[k], -1)
            elif oldc==0 and newc>=1: out.add(k, delta.rep[k], 1)
        self._apply_delta_to_node(node,out)
        return out

    # join helpers
    def _join_key(self, rep, cols_idx, on):
        vals=[]
        for lc,rc in on:
            vals.append(canon(rep[cols_idx[lc]]))
        return tuple(vals)
    def _prop_join(self,node,dL,dR):
        if not dL.counts and not dR.counts: return Delta()
        spec=node.spec; how=spec.get("how","inner")
        left_name,right_name=node.sources
        lcols=self._source_columns(left_name); rcols=self._source_columns(right_name)
        lidx={c:i for i,c in enumerate(lcols)}; ridx={c:i for i,c in enumerate(rcols)}
        on=spec["on"]
        # affected keys
        affected=set()
        for k in dL.counts:
            rep=dL.rep[k]
            if all(rep[lidx[lc]] is not None for lc,_ in on):
                affected.add(tuple(canon(rep[lidx[lc]]) for lc,_ in on))
        for k in dR.counts:
            rep=dR.rep[k]
            if all(rep[ridx[rc]] is not None for _,rc in on):
                affected.add(tuple(canon(rep[ridx[rc]]) for _,rc in on))
        li=node.state["left_index"]; ri=node.state["right_index"]
        def contrib_for_key(key):
            c=Counter(); reps={}
            L=li.get(key,{}); R=ri.get(key,{})
            if how in ("inner","left"):
                if not R and how=="left":
                    for rk,(cnt,rep) in L.items():
                        out_tup=rep+tuple(None for _ in rcols)
                        ok=row_key_of(out_tup); c[ok]+=cnt; reps[ok]=out_tup
                elif R:
                    for lk,(lcnt,lrep) in L.items():
                        for rk,(rcnt,rrep) in R.items():
                            out_tup=lrep+rrep
                            ok=row_key_of(out_tup); c[ok]+=lcnt*rcnt; reps[ok]=out_tup
            elif how in ("semi","anti"):
                has=any(cnt>0 for cnt,_ in R.values())
                for lk,(lcnt,lrep) in L.items():
                    if (how=="semi" and has) or (how=="anti" and not has):
                        c[lk]+=lcnt; reps[lk]=lrep
            return c,reps
        old_c={}; old_reps={}
        for key in affected:
            c,reps=contrib_for_key(key)
            for ok,w in c.items(): old_c[ok]=old_c.get(ok,0)+w; old_reps[ok]=reps[ok]
        # None-key left rows old/new
        # compute old counts from new source counter
        none_old={}; none_new={}
        for k,w in dL.counts.items():
            rep=dL.rep[k]
            if any(rep[lidx[lc]] is None for lc,_ in on):
                newc=self._source_count_for_key(left_name,k); oldc=newc-w
                if how=="left":
                    if oldc: 
                        ok=row_key_of(rep+tuple(None for _ in rcols)); none_old[ok]=none_old.get(ok,0)+oldc
                    if newc:
                        ok=row_key_of(rep+tuple(None for _ in rcols)); none_new[ok]=none_new.get(ok,0)+newc
                elif how=="anti":
                    if oldc: none_old[k]=none_old.get(k,0)+oldc
                    if newc: none_new[k]=none_new.get(k,0)+newc
                # semi/inner none
        # update indexes
        def upd(index, delta, cols_idx, side):
            for k,w in delta.counts.items():
                rep=delta.rep[k]
                if any(rep[cols_idx[c]] is None for c in (on[i][0] if side=='l' else on[i][1] for i in range(len(on)))):
                    continue
                key=tuple(canon(rep[cols_idx[lc if side=='l' else rc]]) for lc,rc in on)
                ent=index.setdefault(key,{})
                if k in ent:
                    cnt,oldrep=ent[k]; newcnt=cnt+w
                    if newcnt<=0: del ent[k]
                    else: ent[k]=(newcnt,rep)
                else:
                    if w>0: ent[k]=(w,rep)
                if not ent: index.pop(key,None)
        upd(li,dL,lidx,'l'); upd(ri,dR,ridx,'r')
        new_c={}; new_reps={}
        for key in affected:
            c,reps=contrib_for_key(key)
            for ok,w in c.items(): new_c[ok]=new_c.get(ok,0)+w; new_reps[ok]=reps[ok]
        # combine
        all_old=dict(old_c); all_old.update({}) # merge none
        for k,w in none_old.items(): all_old[k]=all_old.get(k,0)+w
        all_new=dict(new_c)
        for k,w in none_new.items(): all_new[k]=all_new.get(k,0)+w
        out=Delta()
        for k in set(all_old)|set(all_new):
            w=all_new.get(k,0)-all_old.get(k,0)
            if w!=0:
                rep=new_reps.get(k) or old_reps.get(k) or none_reps_get(node,k)
                # fallback reconstruct: if k in none, need rep from dL
                if rep is None and k in dL.rep:
                    # for left padding, rep is left+None; for anti rep is left
                    if how=="left": rep=dL.rep[k]+tuple(None for _ in rcols)
                    else: rep=dL.rep[k]
                out.add(k,rep,w)
        self._apply_delta_to_node(node,out)
        return out
    def _none_reps_get(self,node,k): return None

    # aggregate
    def _agg_state_init(self,node):
        node.state["groups"]={}
    def _agg_compute_row(self,node,gkey):
        st=node.state["groups"].get(gkey)
        if st is None: return None
        spec=node.spec
        vals=list(st["vals"])
        for out,(func,col) in spec["_aggs"]:
            astate=st["aggs"][out]
            if func=="COUNT" and col=="*": v=st["count_star"]
            elif func=="COUNT": v=astate["count_nonnull"]
            elif func=="SUM":
                v=astate["sum"] if astate["count_nonnull"]>0 else None
            elif func=="AVG":
                v=(astate["sum"]/astate["count_nonnull"]) if astate["count_nonnull"]>0 else None
            elif func=="MIN":
                v=self._heap_top(astate["min_heap"], astate["vals"], False)
            elif func=="MAX":
                v=self._heap_top(astate["max_heap"], astate["vals"], True)
            else: v=None
            vals.append(v)
        return tuple(vals)
    def _heap_top(self,heap,vals,is_max):
        while heap:
            # heap elements: for min (canon_key?, value) ; use ordering by value
            top_val=heap[0][1]
            if vals.get(canon(top_val),(0,None))[0]>0: return top_val
            heapq.heappop(heap)
        return None
    def _agg_apply_row(self,node,rep,w):
        spec=node.spec; src_cols=self._source_columns(node.sources[0])
        rd={c:rep[i] for i,c in enumerate(src_cols)}
        gvals=tuple(rd[c] for c in spec["group_by"])
        gkey=tuple(canon(v) for v in gvals)
        groups=node.state["groups"]
        if gkey not in groups:
            groups[gkey]={"vals":gvals,"count_star":0,"aggs":{}}
            for out,(func,col) in spec["_aggs"]:
                groups[gkey]["aggs"][out]={"count_nonnull":0,"sum":0,"min_heap":[],"max_heap":[],"vals":{}}
        st=groups[gkey]
        st["count_star"]+=w
        for out,(func,col) in spec["_aggs"]:
            if col=="*": continue
            v=rd[col]
            if v is None: continue
            a=st["aggs"][out]
            a["count_nonnull"]+=w
            if func in ("SUM","AVG") and is_num(v):
                a["sum"]+= w*v if isinstance(v,(int,float)) else 0
            if func in ("MIN","MAX"):
                ck=canon(v)
                cnt,repv=a["vals"].get(ck,(0,v))
                newcnt=cnt+w
                if newcnt<=0: a["vals"].pop(ck,None)
                else: a["vals"][ck]=(newcnt,repv)
                if w>0:
                    if func=="MIN": heapq.heappush(a["min_heap"], ( _sort_tuple(v), v))
                    else: heapq.heappush(a["max_heap"], ( _neg_sort_tuple(v), v))
        if st["count_star"]<=0 and not spec["group_by"]:
            pass
        if st["count_star"]<=0:
            # group may be removed later? Keep if global? For non-global, removal when count 0
            if spec["group_by"]:
                # keep state but compute row will be filtered? We'll delete to clean
                # But if later insertions, recreated. Delete now.
                del groups[gkey]
    def _prop_aggregate(self,node,delta):
        if not delta.counts: return Delta()
        spec=node.spec
        # affected group keys
        src_cols=self._source_columns(node.sources[0])
        affected=[]
        seen=set()
        for k in delta.counts:
            rep=delta.rep[k]
            rd={c:rep[i] for i,c in enumerate(src_cols)}
            gkey=tuple(canon(rd[c]) for c in spec["group_by"])
            if gkey not in seen: seen.add(gkey); affected.append(gkey)
        old_rows={}
        for gk in affected:
            if spec["group_by"] and gk not in node.state["groups"]:
                old_rows[gk]=None
            elif not spec["group_by"]:
                # global: ensure group exists (created at init)
                old_rows[gk]=self._agg_compute_row(node,gk)
                if old_rows[gk] is None:
                    # empty global: compute pre-having row: group [] + aggs defaults
                    old_rows[gk]=self._global_empty_row(node)
            else:
                old_rows[gk]=self._agg_compute_row(node,gk)
        # apply deltas
        for k,w in delta.counts.items():
            self._agg_apply_row(node, delta.rep[k], w)
        out=Delta()
        for gk in affected:
            old_r=old_rows[gk]
            # new row: if group deleted and non-global, new is None
            if spec["group_by"] and gk not in node.state["groups"]:
                new_r=None
            elif not spec["group_by"]:
                if gk not in node.state["groups"]:
                    # global group should exist; if deleted? recreate empty
                    node.state["groups"][gk]={"vals":(),"count_star":0,"aggs":{out:{"count_nonnull":0,"sum":0,"min_heap":[],"max_heap":[],"vals":{}} for out,_ in spec["_aggs"]}}
                new_r=self._agg_compute_row(node,gk)
            else:
                new_r=self._agg_compute_row(node,gk)
            old_pass = old_r is not None and (spec.get("having") is None or self._having_pass(node,old_r))
            new_pass = new_r is not None and (spec.get("having") is None or self._having_pass(node,new_r))
            if old_pass and new_pass and old_r==new_r and _row_eq(old_r,new_r):
                continue
            if old_pass: out.add(row_key_of(old_r), old_r, -1)
            if new_pass: out.add(row_key_of(new_r), new_r, 1)
        self._apply_delta_to_node(node,out)
        return out
    def _global_empty_row(self,node):
        spec=node.spec
        vals=[]
        for out,(func,col) in spec["_aggs"]:
            if func=="COUNT": vals.append(0)
            else: vals.append(None)
        return tuple(vals)
    def _having_pass(self,node,row):
        spec=node.spec
        if not spec.get("having"): return True
        rd={c:row[i] for i,c in enumerate(node.columns)}
        return all(eval_pred(rd[col],op,val) for col,op,val in spec["_having"])

    # recursive
    def _build_step_index(self,node):
        step_name=node.spec["step_right"]; on=node.spec["on"]
        cnt,rep=self._source_counter_rep(step_name)
        idx={}
        cols=self._source_columns(step_name)
        cidx={c:i for i,c in enumerate(cols)}
        for k,rep_tup in rep.items():
            if any(rep_tup[cidx[rc]] is None for _,rc in on): continue
            key=tuple(canon(rep_tup[cidx[rc]]) for _,rc in on)
            idx.setdefault(key,[]).append(rep_tup)
        return idx
    def _recursive_derive(self,node, r_tup, step_index):
        spec=node.spec; on=spec["on"]; rp=spec.get("rec_prefix","rec_"); sp=spec.get("step_prefix","step_")
        bcols=self._source_columns(spec["base"])
        key=tuple(canon(r_tup[bcols.index(rc)]) for rc,_ in on)
        results=[]
        for s_tup in step_index.get(key,[]):
            rd={}
            for i,c in enumerate(bcols): rd[rp+c]=r_tup[i]
            for i,c in enumerate(self._source_columns(spec["step_right"])): rd[sp+c]=s_tup[i]
            out_tup=tuple(eval_expr(e,rd) for _,e in spec["_proj_list"])
            results.append(out_tup)
        return results
    def _recursive_full(self,node):
        cnt,rep=self._source_counter_rep(node.spec["base"])
        R={}; queue=[]
        for k,rep_tup in rep.items():
            if k not in R: R[k]=rep_tup; queue.append(rep_tup)
        step_index=self._build_step_index(node)
        seen=set(queue)
        qi=0
        while qi<len(queue):
            r=queue[qi]; qi+=1
            for out_tup in self._recursive_derive(node,r,step_index):
                k=row_key_of(out_tup)
                if k not in R:
                    R[k]=out_tup; queue.append(out_tup)
        return R
    def _prop_recursive(self,node,d_base,d_step):
        if not d_base.counts and not d_step.counts: return Delta()
        has_del = any(w<0 for w in list(d_base.counts.values())+list(d_step.counts.values()))
        old_R=dict(node.state["R"])  # key->rep
        if has_del:
            new_R=self._recursive_full(node)
        else:
            # incremental insertion
            step_index=self._build_step_index(node)
            new_R=dict(old_R)
            queue=[]
            # seeds: new base rows
            for k,w in d_base.counts.items():
                if w>0 and k not in new_R:
                    new_R[k]=d_base.rep[k]; queue.append(d_base.rep[k])
            # existing R rows matching new step rows
            # build R index by rec key
            bcols=self._source_columns(node.spec["base"]); on=node.spec["on"]
            # for each new step row, find R rows matching
            scols=self._source_columns(node.spec["step_right"]); sidx={c:i for i,c in enumerate(scols)}
            # map rec key -> list R reps
            r_index={}
            for rk,rep_tup in list(new_R.items()):
                key=tuple(canon(rep_tup[bcols.index(rc)]) for rc,_ in on)
                r_index.setdefault(key,[]).append(rep_tup)
            for k,w in d_step.counts.items():
                if w<=0: continue
                rep_tup=d_step.rep[k]
                if any(rep_tup[sidx[rc]] is None for _,rc in on): continue
                key=tuple(canon(rep_tup[sidx[rc]]) for _,rc in on)
                for r in r_index.get(key,[]):
                    if r not in queue: queue.append(r)
            qi=0
            # Need visited queue set to avoid reprocessing? Use processed set
            processed=set()
            while qi<len(queue):
                r=queue[qi]; qi+=1
                if r in processed: continue
                processed.add(r)
                for out_tup in self._recursive_derive(node,r,step_index):
                    k=row_key_of(out_tup)
                    if k not in new_R:
                        new_R[k]=out_tup; queue.append(out_tup)
        node.state["R"]=new_R
        out=Delta()
        for k in set(old_R)|set(new_R):
            in_old=k in old_R; in_new=k in new_R
            if in_old and not in_new: out.add(k, old_R[k], -1)
            elif in_new and not in_old: out.add(k, new_R[k], 1)
        self._apply_delta_to_node(node,out)
        return out

    # window
    def _partition_key(self,node,rep):
        src_cols=self._source_columns(node.sources[0])
        rd={c:rep[i] for i,c in enumerate(src_cols)}
        return tuple(canon(rd[c]) for c in node.spec["partition_by"])
    def _compute_window_partition(self,node,pkey,entries):
        # entries dict row_key->(count,rep)
        rows=[]
        for rk,(cnt,rep) in entries.items():
            for _ in range(cnt): rows.append(rep)
        src_cols=self._source_columns(node.sources[0])
        order_by=node.spec["_order_by"]
        rows.sort(key=cmp_to_key(lambda a,b: compare_rows(a,b,order_by,src_cols)))
        out=Counter(); reps={}
        # precompute order key canonical for rank
        def order_key(r):
            return tuple(canon(r[src_cols.index(c)]) for c,_ in order_by)
        prev_ok=None; rank=0; dense=0
        running={}
        for i,r in enumerate(rows):
            rd={c:r[j] for j,c in enumerate(src_cols)}
            ok=order_key(r)
            if ok!=prev_ok:
                rank=i+1; dense+=1; prev_ok=ok
            win_vals=[]
            for out_col,(func,col) in node.spec["_windows"]:
                if func=="ROW_NUMBER": v=i+1
                elif func=="RANK": v=rank
                elif func=="DENSE_RANK": v=dense
                elif func=="RUNNING_SUM":
                    cv=rd[col] if col else None
                    if col not in running: running[col]=(0,False)
                    s,has=running[col]
                    if cv is not None and is_num(cv): s+=cv; has=True
                    running[col]=(s,has)
                    v=s if has else None
                elif func=="LAG": v=rows[i-1][src_cols.index(col)] if i>0 else None
                elif func=="LEAD": v=rows[i+1][src_cols.index(col)] if i+1<len(rows) else None
                else: v=None
                win_vals.append(v)
            out_tup=r+tuple(win_vals)
            okk=row_key_of(out_tup); out[okk]+=1; reps[okk]=out_tup
        return out,reps
    def _prop_window(self,node,delta):
        if not delta.counts: return Delta()
        affected=[]; seen=set()
        for k in delta.counts:
            pk=self._partition_key(node,delta.rep[k])
            if pk not in seen: seen.add(pk); affected.append(pk)
        idx=node.state["part_index"]
        old_out={}; old_reps={}
        for pk in affected:
            if pk in idx:
                c,reps=self._compute_window_partition(node,pk,idx[pk])
                old_out[pk]=c; old_reps.update(reps)
        # update index
        for k,w in delta.counts.items():
            rep=delta.rep[k]; pk=self._partition_key(node,rep)
            ent=idx.setdefault(pk,{})
            if k in ent:
                cnt,oldrep=ent[k]; nc=cnt+w
                if nc<=0: del ent[k]
                else: ent[k]=(nc,rep)
            elif w>0: ent[k]=(w,rep)
            if not ent: idx.pop(pk,None)
        out=Delta()
        for pk in affected:
            new_c={}; new_reps={}
            if pk in idx:
                new_c,new_reps=self._compute_window_partition(node,pk,idx[pk])
            old_c=old_out.get(pk,{})
            for kk in set(old_c)|set(new_c):
                w=new_c.get(kk,0)-old_c.get(kk,0)
                if w!=0:
                    rep=new_reps.get(kk) or old_reps.get(kk)
                    out.add(kk,rep,w)
        self._apply_delta_to_node(node,out)
        return out

    # top_k
    def _prop_topk(self,node,delta):
        if not delta.counts: return Delta()
        affected=[]; seen=set()
        for k in delta.counts:
            pk=self._partition_key(node,delta.rep[k])
            if pk not in seen: seen.add(pk); affected.append(pk)
        state=node.state["part_sorted"]  # pk -> list SortKey
        old_top={}
        for pk in affected:
            lst=state.get(pk,[])
            c={}; reps={}
            for sk in lst[:node.spec["k"]]:
                c[sk.key]=c.get(sk.key,0)+1; reps[sk.key]=sk.row
            old_top[pk]=(c,reps)
        src_cols=self._source_columns(node.sources[0])
        for k,w in delta.counts.items():
            rep=delta.rep[k]; pk=self._partition_key(node,rep)
            lst=state.setdefault(pk,[])
            if w>0:
                for _ in range(w):
                    sk=SortKey(rep,k,node.spec["_order_by"],src_cols)
                    pos=bisect.bisect_left(lst,sk)
                    lst.insert(pos,sk)
            else:
                for _ in range(-w):
                    sk=SortKey(rep,k,node.spec["_order_by"],src_cols)
                    pos=bisect.bisect_left(lst,sk)
                    # find matching key at/after pos
                    found=None
                    for j in range(pos,len(lst)):
                        if lst[j].key==k: found=j; break
                    if found is None:
                        # search whole list
                        for j,entry in enumerate(lst):
                            if entry.key==k: found=j; break
                    if found is not None: del lst[found]
        out=Delta()
        for pk in affected:
            lst=state.get(pk,[])
            new_c={}; reps={}
            for sk in lst[:node.spec["k"]]:
                new_c[sk.key]=new_c.get(sk.key,0)+1; reps[sk.key]=sk.row
            old_c,old_reps=old_top[pk]
            for kk in set(old_c)|set(new_c):
                w=new_c.get(kk,0)-old_c.get(kk,0)
                if w!=0: out.add(kk, reps.get(kk) or old_reps.get(kk), w)
            if not lst: state.pop(pk,None)
        self._apply_delta_to_node(node,out)
        return out

    # ---------- create_view ----------
    def create_view(self,name,spec):
        if not isinstance(name,str) or name=="": raise SchemaError("invalid view name")
        if self._exists(name): raise SchemaError("duplicate name")
        if not isinstance(spec,dict) or "op" not in spec: raise SchemaError("invalid spec")
        op=spec["op"]
        if op not in ("filter","project","distinct","join","aggregate","union_all","recursive_union","window","top_k"):
            raise SchemaError(f"unknown op {op!r}")
        # dispatch validation + initial materialization
        if op=="filter": self._create_filter(name,spec)
        elif op=="project": self._create_project(name,spec)
        elif op=="distinct": self._create_distinct(name,spec)
        elif op=="join": self._create_join(name,spec)
        elif op=="aggregate": self._create_aggregate(name,spec)
        elif op=="union_all": self._create_union_all(name,spec)
        elif op=="recursive_union": self._create_recursive(name,spec)
        elif op=="window": self._create_window(name,spec)
        elif op=="top_k": self._create_topk(name,spec)

    def _register(self,node):
        self.views[node.name]=node; self.view_order.append(node.name)

    def _create_filter(self,name,spec):
        src=spec.get("source")
        if src not in self.tables and src not in self.views: raise SchemaError("unknown source")
        cols=self._source_columns(src)
        where=spec.get("where")
        if not isinstance(where,(list,tuple)): raise SchemaError("where must be list")
        norm=[]
        for item in where:
            if not isinstance(item,(tuple,list)) or len(item)!=3: raise SchemaError("invalid predicate")
            col,op,val=item
            if col not in cols: raise SchemaError(f"unknown column {col!r}")
            validate_pred_op(op)
            if op=="IN": validate_in_val(val)
            norm.append((col,op,val))
        spec=dict(spec); spec["_where"]=norm
        node=Node(name,spec,list(cols),[src])
        cnt,rep=self._source_counter_rep(src)
        for k,rep_tup in rep.items():
            rd={c:rep_tup[i] for i,c in enumerate(cols)}
            if all(eval_pred(rd[col],op,val) for col,op,val in norm):
                node.counter[k]=cnt[k]; node.rep[k]=rep_tup
        self._register(node)
    def _create_project(self,name,spec):
        src=spec.get("source")
        if src not in self.tables and src not in self.views: raise SchemaError("unknown source")
        cols=self._source_columns(src)
        if not isinstance(spec.get("columns"),dict) or len(spec["columns"])==0: raise SchemaError("project columns non-empty dict")
        proj=[]
        for out,expr in spec["columns"].items():
            validate_expr(expr,cols); proj.append((out,expr))
        spec=dict(spec); spec["_proj"]=proj
        node=Node(name,spec,list(spec["columns"].keys()),[src])
        cnt,rep=self._source_counter_rep(src)
        for k,rep_tup in rep.items():
            rd={c:rep_tup[i] for i,c in enumerate(cols)}
            out_tup=tuple(eval_expr(e,rd) for _,e in proj)
            ok=row_key_of(out_tup); node.counter[ok]=node.counter.get(ok,0)+cnt[k]; node.rep[ok]=out_tup
        self._register(node)
    def _create_distinct(self,name,spec):
        src=spec.get("source")
        if src not in self.tables and src not in self.views: raise SchemaError("unknown source")
        cols=self._source_columns(src)
        node=Node(name,spec,list(cols),[src])
        cnt,rep=self._source_counter_rep(src)
        for k,rep_tup in rep.items(): node.counter[k]=1; node.rep[k]=rep_tup
        self._register(node)
    def _create_join(self,name,spec):
        left=spec.get("left"); right=spec.get("right")
        if left not in self.tables and left not in self.views: raise SchemaError("unknown left")
        if right not in self.tables and right not in self.views: raise SchemaError("unknown right")
        lcols=self._source_columns(left); rcols=self._source_columns(right)
        how=spec.get("how","inner")
        if how not in ("inner","left","semi","anti"): raise SchemaError("invalid how")
        lp=spec.get("left_prefix",""); rp=spec.get("right_prefix","")
        if not isinstance(lp,str) or not isinstance(rp,str): raise SchemaError("prefix must be str")
        on=spec.get("on")
        if not isinstance(on,(list,tuple)) or len(on)==0: raise SchemaError("on non-empty")
        for pair in on:
            if not isinstance(pair,(tuple,list)) or len(pair)!=2: raise SchemaError("invalid on pair")
            if pair[0] not in lcols or pair[1] not in rcols: raise SchemaError("unknown join column")
        if how in ("inner","left"):
            out_cols=[lp+c for c in lcols]+[rp+c for c in rcols]
        else:
            out_cols=[lp+c for c in lcols]
        if len(set(out_cols))!=len(out_cols): raise SchemaError("column collision in join")
        spec=dict(spec)
        node=Node(name,spec,out_cols,[left,right])
        node.state["left_index"]={}; node.state["right_index"]={}
        # build indexes
        def build(idx,src_name,cols,side):
            cnt,rep=self._source_counter_rep(src_name)
            cidx={c:i for i,c in enumerate(cols)}
            for k,rep_tup in rep.items():
                if any(rep_tup[cidx[lc if side=='l' else rc]] is None for lc,rc in on): continue
                key=tuple(canon(rep_tup[cidx[lc if side=='l' else rc]]) for lc,rc in on)
                idx.setdefault(key,{})[k]=(cnt[k],rep_tup)
        build(node.state["left_index"],left,lcols,'l')
        build(node.state["right_index"],right,rcols,'r')
        # compute initial via contrib over all keys + none left
        # Use generic: iterate left rows
        lc,lr=self._source_counter_rep(left); rc,rr=self._source_counter_rep(right)
        # build right lookup by key for matching existence
        # simpler nested using indexes
        for lk,lrep in lr.items():
            # check none
            if any(lrep[lcols.index(lc_)] is None for lc_,_ in on):
                if how=="left":
                    out_tup=lrep+tuple(None for _ in rcols); ok=row_key_of(out_tup); node.counter[ok]=node.counter.get(ok,0)+lc[lk]; node.rep[ok]=out_tup
                elif how=="anti":
                    node.counter[lk]=node.counter.get(lk,0)+lc[lk]; node.rep[lk]=lrep
                continue
            key=tuple(canon(lrep[lcols.index(lc_)]) for lc_,_ in on)
            R=node.state["right_index"].get(key,{})
            if how in ("inner","left"):
                if not R and how=="left":
                    out_tup=lrep+tuple(None for _ in rcols); ok=row_key_of(out_tup); node.counter[ok]=node.counter.get(ok,0)+lc[lk]; node.rep[ok]=out_tup
                else:
                    for rk,(rcnt,rrep) in R.items():
                        out_tup=lrep+rrep; ok=row_key_of(out_tup); node.counter[ok]=node.counter.get(ok,0)+lc[lk]*rcnt; node.rep[ok]=out_tup
            elif how=="semi":
                if R: node.counter[lk]=node.counter.get(lk,0)+lc[lk]; node.rep[lk]=lrep
            elif how=="anti":
                if not R: node.counter[lk]=node.counter.get(lk,0)+lc[lk]; node.rep[lk]=lrep
        self._register(node)
    def _create_aggregate(self,name,spec):
        src=spec.get("source")
        if src not in self.tables and src not in self.views: raise SchemaError("unknown source")
        cols=self._source_columns(src)
        gb=spec.get("group_by")
        if not isinstance(gb,(list,tuple)): raise SchemaError("group_by must be list")
        for c in gb:
            if c not in cols: raise SchemaError(f"unknown group_by column {c!r}")
        if not isinstance(spec.get("aggs"),dict) or len(spec["aggs"])==0: raise SchemaError("aggs non-empty")
        aggs=[]
        for out,(func,col) in spec["aggs"].items():
            if not isinstance(func,str) or func.upper() not in ("COUNT","SUM","AVG","MIN","MAX"): raise SchemaError("invalid agg func")
            func=func.upper()
            if col=="*":
                if func!="COUNT": raise SchemaError("* only for COUNT")
            elif col not in cols: raise SchemaError(f"unknown agg column {col!r}")
            aggs.append((out,(func,col)))
        out_cols=list(gb)+list(spec["aggs"].keys())
        if len(set(out_cols))!=len(out_cols): raise SchemaError("duplicate output columns")
        having=spec.get("having",None)
        norm_having=None
        if having is not None:
            if not isinstance(having,(list,tuple)): raise SchemaError("having must be list")
            norm_having=[]
            for item in having:
                if not isinstance(item,(tuple,list)) or len(item)!=3: raise SchemaError("invalid having")
                if item[0] not in out_cols: raise SchemaError("unknown having column")
                validate_pred_op(item[1])
                if item[1]=="IN": validate_in_val(item[2])
                norm_having.append(tuple(item))
        spec=dict(spec); spec["_aggs"]=aggs; spec["_having"]=norm_having
        node=Node(name,spec,out_cols,[src])
        node.state["groups"]={}
        if not gb:
            node.state["groups"][()]= {"vals":(),"count_star":0,"aggs":{out:{"count_nonnull":0,"sum":0,"min_heap":[],"max_heap":[],"vals":{}} for out,_ in aggs}}
        cnt,rep=self._source_counter_rep(src)
        for k,rep_tup in rep.items():
            for _ in range(cnt[k]): self._agg_apply_row(node,rep_tup,1)
        # global empty if no rows handled by group exists
        # compute output
        for gk in list(node.state["groups"].keys()):
            if gb and gk not in node.state["groups"]: continue
            row=self._agg_compute_row(node,gk)
            if row is None: continue
            if norm_having and not self._having_pass(node,row): continue
            ok=row_key_of(row); node.counter[ok]=1; node.rep[ok]=row
        self._register(node)
    def _create_union_all(self,name,spec):
        sources=spec.get("sources")
        if not isinstance(sources,(list,tuple)) or len(sources)<2: raise SchemaError("union_all needs >=2 sources")
        cols=None
        for s in sources:
            if s not in self.tables and s not in self.views: raise SchemaError("unknown source")
            c=self._source_columns(s)
            if cols is None: cols=c
            elif c!=cols: raise SchemaError("union_all schema mismatch")
        node=Node(name,spec,list(cols),list(sources))
        for s in sources:
            cnt,rep=self._source_counter_rep(s)
            for k,rep_tup in rep.items():
                node.counter[k]=node.counter.get(k,0)+cnt[k]; node.rep[k]=rep_tup
        self._register(node)
    def _create_recursive(self,name,spec):
        base=spec.get("base"); step=spec.get("step_right")
        if base not in self.tables and base not in self.views: raise SchemaError("unknown base")
        if step not in self.tables and step not in self.views: raise SchemaError("unknown step_right")
        bcols=self._source_columns(base); scols=self._source_columns(step)
        on=spec.get("on")
        if not isinstance(on,(list,tuple)) or len(on)==0: raise SchemaError("on non-empty")
        for pair in on:
            if not isinstance(pair,(tuple,list)) or len(pair)!=2: raise SchemaError("invalid on")
            if pair[0] not in bcols or pair[1] not in scols: raise SchemaError("unknown recursive on column")
        if not isinstance(spec.get("project"),dict) or len(spec["project"])==0: raise SchemaError("project non-empty")
        if list(spec["project"].keys())!=bcols: raise SchemaError("project must produce base columns")
        rp=spec.get("rec_prefix","rec_"); sp=spec.get("step_prefix","step_")
        combined=[rp+c for c in bcols]+[sp+c for c in scols]
        if len(set(combined))!=len(combined): raise SchemaError("prefix collision")
        proj_list=[]
        for out,expr in spec["project"].items():
            validate_expr(expr,combined); proj_list.append((out,expr))
        mi=spec.get("max_iterations",1000)
        if not isinstance(mi,int) or isinstance(mi,bool) or mi<=0: raise SchemaError("invalid max_iterations")
        spec=dict(spec); spec["_proj_list"]=proj_list
        node=Node(name,spec,list(bcols),[base,step])
        node.state["R"]=self._recursive_full(node)
        for k,rep_tup in node.state["R"].items(): node.counter[k]=1; node.rep[k]=rep_tup
        self._register(node)
    def _create_window(self,name,spec):
        src=spec.get("source")
        if src not in self.tables and src not in self.views: raise SchemaError("unknown source")
        cols=self._source_columns(src)
        pb=spec.get("partition_by",[])
        if not isinstance(pb,(list,tuple)): raise SchemaError("partition_by must be list")
        for c in pb:
            if c not in cols: raise SchemaError("unknown partition column")
        order_by=validate_order_by(spec.get("order_by"),cols)
        if not isinstance(spec.get("windows"),dict) or len(spec["windows"])==0: raise SchemaError("windows non-empty")
        windows=[]
        for out,(func,col) in spec["windows"].items():
            if not isinstance(func,str) or func.upper() not in ("ROW_NUMBER","RANK","DENSE_RANK","RUNNING_SUM","LAG","LEAD"): raise SchemaError("invalid window func")
            func=func.upper()
            if func in ("ROW_NUMBER","RANK","DENSE_RANK"):
                if col is not None: raise SchemaError("window func takes None col")
            else:
                if col not in cols: raise SchemaError("unknown window column")
            windows.append((out,(func,col)))
        out_cols=list(cols)+list(spec["windows"].keys())
        if len(set(out_cols))!=len(out_cols): raise SchemaError("duplicate output columns")
        spec=dict(spec); spec["_order_by"]=order_by; spec["_windows"]=windows
        node=Node(name,spec,out_cols,[src])
        node.state["part_index"]={}
        cnt,rep=self._source_counter_rep(src)
        for k,rep_tup in rep.items():
            pk=self._partition_key(node,rep_tup)
            ent=node.state["part_index"].setdefault(pk,{})
            ent[k]=(ent.get(k,(0,rep_tup))[0]+cnt[k], rep_tup)
        for pk,entries in node.state["part_index"].items():
            c,reps=self._compute_window_partition(node,pk,entries)
            for k,w in c.items(): node.counter[k]=w; node.rep[k]=reps[k]
        self._register(node)
    def _create_topk(self,name,spec):
        src=spec.get("source")
        if src not in self.tables and src not in self.views: raise SchemaError("unknown source")
        cols=self._source_columns(src)
        pb=spec.get("partition_by",[])
        if not isinstance(pb,(list,tuple)): raise SchemaError("partition_by must be list")
        for c in pb:
            if c not in cols: raise SchemaError("unknown partition column")
        order_by=validate_order_by(spec.get("order_by"),cols)
        k=spec.get("k")
        if not isinstance(k,int) or isinstance(k,bool) or k<0: raise SchemaError("k must be int >=0")
        spec=dict(spec); spec["_order_by"]=order_by
        node=Node(name,spec,list(cols),[src])
        node.state["part_sorted"]={}
        cnt,rep=self._source_counter_rep(src)
        for kk,rep_tup in rep.items():
            pk=self._partition_key(node,rep_tup)
            lst=node.state["part_sorted"].setdefault(pk,[])
            for _ in range(cnt[kk]):
                sk=SortKey(rep_tup,kk,order_by,cols)
                pos=bisect.bisect_left(lst,sk); lst.insert(pos,sk)
        for pk,lst in node.state["part_sorted"].items():
            for sk in lst[:k]:
                node.counter[sk.key]=node.counter.get(sk.key,0)+1; node.rep[sk.key]=sk.row
        self._register(node)

    def drop_view(self,name):
        if name not in self.views: raise SchemaError("unknown view")
        for vn in self.view_order:
            if vn==name: continue
            if name in self.views[vn].sources: raise DependencyError(f"view {vn} depends on {name}")
        del self.views[name]; self.view_order.remove(name)
        self.subscribers.pop(name,None)
        for sid in list(self._sub_owner.keys()):
            if self._sub_owner[sid]==name: del self._sub_owner[sid]

    def query_view(self,name,order_by=None,limit=None):
        if name not in self.views: raise SchemaError("unknown view")
        node=self.views[name]
        if limit is not None:
            if not isinstance(limit,int) or isinstance(limit,bool) or limit<0: raise SchemaError("invalid limit")
        norm=None
        if order_by is not None:
            norm=validate_order_by(order_by, node.columns)
        rows=[]
        for k,cnt in node.counter.items():
            rep=node.rep[k]
            for _ in range(cnt): rows.append(rep)
        if norm: rows.sort(key=cmp_to_key(lambda a,b: compare_rows(a,b,norm,node.columns)))
        if limit is not None: rows=rows[:limit]
        return [{c: r[i] for i,c in enumerate(node.columns)} for r in rows]

    def subscribe(self,view_name,callback):
        if view_name not in self.views: raise SchemaError("unknown view")
        self._sub_id+=1; sid=self._sub_id
        self.subscribers.setdefault(view_name,{})[sid]=callback
        self._sub_owner[sid]=view_name
        return sid
    def unsubscribe(self,sub_id):
        if sub_id not in self._sub_owner: raise KeyError(sub_id)
        view=self._sub_owner.pop(sub_id)
        self.subscribers.get(view,{}).pop(sub_id,None)

def _row_eq(a,b):
    return len(a)==len(b) and all(eq_vals(x,y) for x,y in zip(a,b))

def _sort_tuple(v):
    # for heap min: return sortable key (type rank, value) ; numeric/str comparable within type
    if isinstance(v,bool): return (0, int(v))
    if is_num(v): return (1, v)
    if isinstance(v,str): return (2, v)
    return (3, repr(v))
def _neg_sort_tuple(v):
    # for max heap using min-heap trick: invert numeric, for str need wrapper? Use tuple with neg for numeric, for str use custom?
    # Instead we push with key that sorts descending: for numeric -v, for str we cannot negate; use (rank, ...) but heap top selection via _heap_top checks validity only, ordering must pick max.
    # For strings, descending order via heap: we can push (-?) Not possible. Use a trick: store ( _RevStr(v), v) ??? Simpler: heap for MAX of strings will be handled by scanning? Alternative: push tuple where first element is a custom reversible wrapper.
    # We'll return a tuple (rank, _NegNumOrRev)
    if isinstance(v,bool): return (0, -int(v))
    if is_num(v): return (1, -v)
    if isinstance(v,str): return (2, _RevStr(v))
    return (3, _RevStr(repr(v)))
class _RevStr:
    __slots__=("s",)
    def __init__(self,s): self.s=s
    def __lt__(self,other): return self.s>other.s
    def __eq__(self,other): return isinstance(other,_RevStr) and self.s==other.s
