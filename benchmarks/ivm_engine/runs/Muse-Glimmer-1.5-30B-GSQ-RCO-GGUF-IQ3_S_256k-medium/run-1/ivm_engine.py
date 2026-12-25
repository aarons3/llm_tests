import heapq
from functools import cmp_to_key
from collections import defaultdict

class IVMError(Exception): pass
class SchemaError(IVMError): pass
class ConstraintError(IVMError): pass
class DependencyError(IVMError): pass

def _is_num(v): return isinstance(v,(int,float)) and not isinstance(v,bool)
def _canon(v):
    if v is None: return (0,)
    if isinstance(v,bool): return (1,v)
    if isinstance(v,(int,float)): return (2,v)
    if isinstance(v,str): return (3,v)
    try:
        hash(v); return (4, type(v).__name__, v)
    except Exception:
        return (5, repr(v))
def _row_key(vals): return tuple(_canon(v) for v in vals)
def _eq(a,b):
    return _canon(a)==_canon(b)
def _cmp_val(a,b):
    if _canon(a)==_canon(b): return 0
    if _is_num(a) and _is_num(b): return -1 if a<b else 1
    if isinstance(a,bool) and isinstance(b,bool): return -1 if a<b else 1
    if isinstance(a,str) and isinstance(b,str): return -1 if a<b else 1
    # fallback by repr
    ra,rb=repr(a),repr(b)
    return -1 if ra<rb else (1 if ra>rb else 0)
def _pred_match(val, op, pv):
    # val is row value
    if op=="IS NULL": return val is None
    if op=="IS NOT NULL": return val is not None
    if val is None or pv is None: return False
    if op=="IN":
        for item in pv:
            if _eq(val,item): return True
        return False
    if op in ("=","!="):
        e=_eq(val,pv)
        return e if op=="=" else not e
    if op in ("<","<=",">",">="):
        if _is_num(val) and _is_num(pv): c=_cmp_val(val,pv)
        elif isinstance(val,str) and isinstance(pv,str): c=_cmp_val(val,pv)
        elif isinstance(val,bool) and isinstance(pv,bool): c=_cmp_val(val,pv)
        else: return False
        return {"<":c<0,"<=":c<=0,">":c>0,">=":c>=0}[op]
    raise SchemaError(f"invalid predicate op {op!r}")

PRED_OPS={"=","!=","<","<=",">",">=","IN","IS NULL","IS NOT NULL"}
def _validate_where(where, cols):
    if where is None: raise SchemaError("where required")
    if not isinstance(where,(list,tuple)): raise SchemaError("where must be list")
    for item in where:
        if not isinstance(item,(list,tuple)) or len(item)!=3: raise SchemaError("bad predicate")
        col,op,val=item
        if col not in cols: raise SchemaError(f"unknown column {col!r}")
        if op not in PRED_OPS: raise SchemaError(f"invalid pred op {op!r}")
        if op=="IN":
            if isinstance(val,(str,bytes,dict)) or not hasattr(val,'__iter__'): raise SchemaError("IN val must be iterable")
    return list(where)

def _validate_order_by(ob, cols):
    if not isinstance(ob,(list,tuple)) or len(ob)==0: raise SchemaError("order_by must be non-empty list")
    out=[]
    for item in ob:
        if not isinstance(item,(list,tuple)) or len(item)!=2: raise SchemaError("bad order_by")
        col,dir_=item
        if col not in cols: raise SchemaError(f"unknown column {col!r}")
        if not isinstance(dir_,str) or dir_.upper() not in ("ASC","DESC"): raise SchemaError("bad direction")
        out.append((col,dir_.upper()))
    return out

def _make_cmp(order_by, schema, idx_map):
    # order_by list of (col,dir), tie break remaining cols ASC None last
    ob_idx=[(idx_map[c],d) for c,d in order_by]
    rem=[i for i,c in enumerate(schema) if c not in {c2 for c2,_ in order_by}]
    def cmp(a,b):
        for i,d in ob_idx:
            av,bv=a[i],b[i]
            if av is None and bv is None: continue
            if av is None: return 1 if d=="ASC" else -1  # None last ASC, first DESC
            if bv is None: return -1 if d=="ASC" else 1
            c=_cmp_val(av,bv)
            if c: return c if d=="ASC" else -c
        for i in rem:
            av,bv=a[i],b[i]
            if av is None and bv is None: continue
            if av is None: return 1
            if bv is None: return -1
            c=_cmp_val(av,bv)
            if c: return c
        return 0
    return cmp

# Expression validation / evaluation
def _validate_expr(expr, cols):
    if isinstance(expr,str):
        if expr not in cols: raise SchemaError(f"unknown column {expr!r}")
        return
    if isinstance(expr,(list,tuple)) and len(expr)>=1 and isinstance(expr[0],str):
        op=expr[0]
        if op=="col":
            if len(expr)!=2 or expr[1] not in cols: raise SchemaError("bad col expr")
        elif op=="lit":
            if len(expr)!=2: raise SchemaError("bad lit expr")
        elif op in ("add","sub","mul","div"):
            if len(expr)!=3: raise SchemaError("bad arithmetic expr")
            _validate_expr(expr[1],cols); _validate_expr(expr[2],cols)
        elif op=="coalesce":
            if len(expr)<2: raise SchemaError("coalesce needs >=1 arg")
            for e in expr[1:]: _validate_expr(e,cols)
        else: raise SchemaError(f"unknown expr op {op!r}")
        return
    raise SchemaError("invalid expression")

def _eval_expr(expr, lookup):
    # lookup: function col->value or dict
    if isinstance(expr,str): return lookup(expr)
    op=expr[0]
    if op=="col": return lookup(expr[1])
    if op=="lit": return expr[1]
    if op=="coalesce":
        for e in expr[1:]:
            v=_eval_expr(e,lookup)
            if v is not None: return v
        return None
    # arithmetic
    a=_eval_expr(expr[1],lookup); b=_eval_expr(expr[2],lookup)
    if a is None or b is None: return None
    if op=="add": return a+b
    if op=="sub": return a-b
    if op=="mul": return a*b
    if op=="div":
        if b==0: return None
        return a/b
    raise SchemaError(f"unknown expr op {op!r}")

def _apply_delta_to_bag(bag, delta):
    # delta: key -> (dmult, vals)
    for k,(d,vals) in delta.items():
        if d==0: continue
        if k in bag:
            bag[k][0]+=d
            if bag[k][0]==0: del bag[k]
            # keep existing rep
        elif d>0:
            bag[k]=[d,vals]
        else:
            # should not happen
            pass

class _Node:
    def __init__(self, schema, inputs):
        self.schema=schema; self.inputs=inputs  # list of source names in order
        self.bag={}  # key -> [mult, vals tuple]
    def process(self, input_name, delta):
        raise NotImplementedError

class FilterNode(_Node):
    def __init__(self,schema,source,where):
        super().__init__(schema,[source]); self.where=where
    def process(self,input_name,delta):
        out={}
        for k,(d,vals) in delta.items():
            if d==0: continue
            ok=all(_pred_match(vals[self.schema.index(c)],op,v) for c,op,v in self.where) if self.where else True
            # schema.index cached? fine small; build map
            if ok: out[k]=(d,vals)
        _apply_delta_to_bag(self.bag,out)
        return out

class ProjectNode(_Node):
    def __init__(self,schema,source,cols_map,src_schema):
        super().__init__(schema,[source]); self.cols_map=cols_map; self.src_schema=src_schema
        self.src_idx={c:i for i,c in enumerate(src_schema)}
    def process(self,input_name,delta):
        out={}
        for k,(d,vals) in delta.items():
            if d==0: continue
            def lookup(col, _vals=vals): return _vals[self.src_idx[col]]
            new_vals=tuple(_eval_expr(e,lookup) for e in self.cols_map.values())
            nk=_row_key(new_vals)
            if nk in out: out[nk]=(out[nk][0]+d,new_vals)
            else: out[nk]=(d,new_vals)
        _apply_delta_to_bag(self.bag,out)
        return out

class DistinctNode(_Node):
    def __init__(self,schema,source):
        super().__init__(schema,[source]); self.src_bag={}
    def process(self,input_name,delta):
        out={}
        for k,(d,vals) in delta.items():
            if d==0: continue
            old=self.src_bag.get(k,(0,None))[0]
            new=old+d
            if new<=0: self.src_bag.pop(k,None)
            else: self.src_bag[k]=[new,vals]
            if old==0 and new>0: out[k]=(1,vals)
            elif old>0 and new==0: out[k]=(-1,vals)
        _apply_delta_to_bag(self.bag,out)
        return out

class UnionNode(_Node):
    def __init__(self,schema,sources):
        super().__init__(schema,sources)
    def process(self,input_name,delta):
        _apply_delta_to_bag(self.bag,delta)
        return dict(delta)

def _join_key(vals, idxs):
    tup=tuple(vals[i] for i in idxs)
    if any(v is None for v in tup): return None
    return tuple(_canon(v) for v in tup)

class JoinNode(_Node):
    def __init__(self,schema,left,right,on,how,lp,rp,left_schema,right_schema):
        super().__init__(schema,[left,right])
        self.left_schema=left_schema; self.right_schema=right_schema
        self.on=on; self.how=how; self.lp=lp; self.rp=rp
        self.left_idx=[self.left_schema.index(c) for c,_ in on]
        self.right_idx=[self.right_schema.index(c) for _,c in on]
        self.left_bag={}; self.right_bag={}
        self.left_index={}  # jkey -> {entry_key: mult}
        self.right_index={}
        self.match_counts={}  # left entry key -> total matching right mult
        self._phase=0
    def _idx_add(self,index,jk,k,m):
        if jk is None: return
        d=index.setdefault(jk,{})
        nv=d.get(k,0)+m
        if nv<=0: d.pop(k,None)
        else: d[k]=nv
        if not d: index.pop(jk,None)
    def _combined(self,lv,rv):
        if self.how in ("semi","anti"): return tuple(lv)
        return tuple(lv)+tuple(rv)
    def _find(self,index,jk):
        if jk is None: return {}
        return index.get(jk,{})
    def _match_count(self,lv):
        jk=_join_key(lv,self.left_idx)
        return sum(self._find(self.right_index,jk).values())
    def process(self,input_name,delta):
        out={}
        def emit(k,d,vals):
            if d==0: return
            if k in out: out[k]=(out[k][0]+d,vals)
            else: out[k]=(d,vals)
        is_left = (self._phase==0) if self.inputs[0]==self.inputs[1] else (input_name==self.inputs[0])
        if self.inputs[0]==self.inputs[1]:
            self._phase=1-self._phase
        if is_left:
            # left delta, right unchanged
            for k,(d,vals) in delta.items():
                if d==0: continue
                # update left bag/index
                old=self.left_bag.get(k,(0,None))[0]
                new=old+d
                if new<=0: self.left_bag.pop(k,None)
                else: self.left_bag[k]=[new,vals]
                self._idx_add(self.left_index,_join_key(vals,self.left_idx),k,d)
                if self.how in ("semi","anti"):
                    mc=self._match_count(vals)
                    self.match_counts[k]=mc
                    cond=(mc>0) if self.how=="semi" else (mc==0)
                    if cond: emit(k,d,vals)
                elif self.how=="inner":
                    for rk,rm in list(self._find(self.right_index,_join_key(vals,self.left_idx)).items()):
                        rv=self.right_bag[rk][1]
                        cv=self._combined(vals,rv); emit(_row_key(cv),d*rm,cv)
                else: # left
                    matches=self._find(self.right_index,_join_key(vals,self.left_idx))
                    self.match_counts[k]=sum(matches.values())
                    if matches:
                        for rk,rm in list(matches.items()):
                            rv=self.right_bag[rk][1]
                            cv=self._combined(vals,rv); emit(_row_key(cv),d*rm,cv)
                    else:
                        cv=tuple(vals)+(None,)*len(self.right_schema)
                        emit(_row_key(cv),d,cv)
        else:
            # right delta, left new
            for k,(d,vals) in delta.items():
                if d==0: continue
                old=self.right_bag.get(k,(0,None))[0]
                new=old+d
                if new<=0: self.right_bag.pop(k,None)
                else: self.right_bag[k]=[new,vals]
                self._idx_add(self.right_index,_join_key(vals,self.right_idx),k,d)
                matches=list(self._find(self.left_index,_join_key(vals,self.right_idx)).items())
                for lk,lm in matches:
                    lv=self.left_bag[lk][1]
                    if self.how in ("semi","anti"):
                        old_mc=self.match_counts.get(lk,0)
                        new_mc=old_mc+d  # d is delta of this right entry (could be negative)
                        # But match_counts should reflect sum over right entries; updating per entry ok
                        self.match_counts[lk]=new_mc
                        if self.how=="semi":
                            if old_mc==0 and new_mc>0: emit(lk,lm,lv)
                            elif old_mc>0 and new_mc==0: emit(lk,-lm,lv)
                        else:
                            if old_mc==0 and new_mc>0: emit(lk,-lm,lv)
                            elif old_mc>0 and new_mc==0: emit(lk,lm,lv)
                    elif self.how=="inner":
                        cv=self._combined(lv,vals); emit(_row_key(cv),lm*d,cv)
                    else: # left
                        old_mc=self.match_counts.get(lk,0)
                        new_mc=old_mc+d
                        self.match_counts[lk]=new_mc
                        cv=self._combined(lv,vals); emit(_row_key(cv),lm*d,cv)
                        if old_mc==0 and new_mc>0:
                            pad=tuple(lv)+(None,)*len(self.right_schema)
                            emit(_row_key(pad),-lm,pad)
                        elif old_mc>0 and new_mc==0:
                            pad=tuple(lv)+(None,)*len(self.right_schema)
                            emit(_row_key(pad),lm,pad)
        _apply_delta_to_bag(self.bag,out)
        return out

class AggregateNode(_Node):
    def __init__(self,schema,source,group_by,aggs,having,src_schema):
        super().__init__(schema,[source])
        self.group_by=group_by; self.aggs=aggs; self.having=having; self.src_schema=src_schema
        self.gb_idx=[src_schema.index(c) for c in group_by]
        # parse aggs order
        self.agg_list=[]
        for out_col,(func,col) in aggs.items():
            self.agg_list.append((out_col,func.upper(),col, src_schema.index(col) if col!="*" else None))
        self.groups={}  # gkey -> state dict
        self.prev={}  # gkey -> (out_key, out_vals) or None
    def _new_state(self):
        return {"count":0,"rep":None,"agg":{}}
    def _agg_state(self):
        return {"cnt":0,"sum":0,"counts":{},"minheap":[],"maxheap":[]}
    def _update_agg(self,st,func,col_idx,vals,d):
        if col_idx is None: return
        v=vals[col_idx]
        if v is None: return
        if func=="COUNT":
            st["cnt"]+=d
        elif func in ("SUM","AVG"):
            st["cnt"]+=d; st["sum"]+= d*v if d>0 else -v if False else 0 # placeholder replaced below
            # Actually handle properly outside
            pass
    def process(self,input_name,delta):
        affected=set()
        for k,(d,vals) in delta.items():
            if d==0: continue
            gvals=tuple(vals[i] for i in self.gb_idx)
            gk=_row_key(gvals)
            st=self.groups.get(gk)
            if st is None:
                st={"count":0,"rep":gvals,"agg":{o:self._agg_state() for o,_,_,_ in self.agg_list}}
                self.groups[gk]=st
            st["count"]+=d
            for out_col,func,col,ci in self.agg_list:
                if ci is None: continue
                v=vals[ci]
                if v is None: continue
                ast=st["agg"][out_col]
                if func=="COUNT":
                    ast["cnt"]+=d
                elif func in ("SUM","AVG"):
                    ast["cnt"]+=d
                    if d>0: ast["sum"]+=v*d if False else v  # per occurrence? delta d may be >1
                    # Need multiply by d: above only added once; fix:
                    # We added v once, need (d-1)*v more if d>1, and for negative need remove d copies
                    # Simplify: redo logic
                    pass
                elif func in ("MIN","MAX"):
                    ck=_canon(v)
                    cnt=ast["counts"].get(ck,0)
                    if d>0:
                        # push once per distinct? heap push one per delta occurrence batch is ok (lazy)
                        if cnt==0: heapq.heappush(ast["minheap"],(v,ck)); heapq.heappush(ast["maxheap"],(-v if _is_num(v) else v,ck)) if False else None
                        # For non-numeric min/max, heap with values works if comparable; use separate handling below
                        ast["counts"][ck]=cnt+d
                        # push heap entries (store v)
                        heapq.heappush(ast["minheap"],(v,ck))
                        heapq.heappush(ast["maxheap"],_neg_key(v,ck))
                    else:
                        ast["counts"][ck]=cnt+d
                        if ast["counts"][ck]<=0: ast["counts"].pop(ck,None)
            affected.add(gk)
        if not self.group_by:
            # ensure global group
            gk=_row_key(())
            if gk not in self.groups:
                self.groups[gk]={"count":0,"rep":(),"agg":{o:self._agg_state() for o,_,_,_ in self.agg_list}}
            affected.add(gk)
        out={}
        for gk in affected:
            st=self.groups.get(gk)
            new_entry=None
            if st is not None and (self.group_by or True):
                if self.group_by and st["count"]<=0:
                    new_entry=None
                else:
                    # compute agg values
                    vals=list(st["rep"])
                    for out_col,func,col,ci in self.agg_list:
                        ast=st["agg"][out_col]
                        if func=="COUNT" and ci is None:
                            vals.append(st["count"])
                        elif func=="COUNT":
                            vals.append(ast["cnt"])
                        elif func=="SUM":
                            vals.append(ast["sum"] if ast["cnt"]>0 else None)
                        elif func=="AVG":
                            vals.append(ast["sum"]/ast["cnt"] if ast["cnt"]>0 else None)
                        elif func=="MIN":
                            vals.append(_heap_top(ast["minheap"],ast["counts"],kind="min"))
                        elif func=="MAX":
                            vals.append(_heap_top(ast["maxheap"],ast["counts"],kind="max"))
                    out_vals=tuple(vals)
                    # having
                    if self.having:
                        ok=True
                        out_idx={c:i for i,c in enumerate(self.schema)}
                        for c,op,pv in self.having:
                            if not _pred_match(out_vals[out_idx[c]],op,pv): ok=False; break
                        if not ok: new_entry=None
                        else: new_entry=(_row_key(out_vals),out_vals)
                    else:
                        new_entry=(_row_key(out_vals),out_vals)
            old=self.prev.get(gk)
            if old!=new_entry:
                if old is not None: 
                    if old in out: out[old]=(out[old][0]-1,old_vals_of(self,old)) if False else (out[old][0]-1, self._vals_for_key(old))
                    else: out[old]=(-1, self._vals_for_key(old))
                if new_entry is not None:
                    if new_entry[0] in out: out[new_entry[0]]=(out[new_entry[0]][0]+1,new_entry[1])
                    else: out[new_entry[0]]=(1,new_entry[1])
                self.prev[gk]=new_entry
            # cleanup groups with count<=0 and group_by
            if self.group_by and st is not None and st["count"]<=0:
                self.groups.pop(gk,None)
        # Need store vals_for_key mapping for old entries: maintain dict
        _apply_delta_to_bag(self.bag,out)
        return out
    # helper to retrieve vals by key from bag before apply? We applied after, so old vals may be lost.
    def _vals_for_key(self,k):
        # search bag (still old at call time? process calls before _apply, so bag still old for removals)
        if k in self.bag: return self.bag[k][1]
        # if already emitted in out, stored there
        return self._key_vals.get(k,(None,)*len(self.schema)) if hasattr(self,'_key_vals') else (None,)*len(self.schema)

def _neg_key(v,ck):
    # for max heap we store (-v) for numeric, else use custom wrapper via heap on negative? Use tuple with reversed cmp via storing v and using separate heap logic
    # Instead maxheap stores (v,ck) and we use heapq with negative for numbers; for strings, max via storing v and popping from sorted? Simplify: maxheap stores (-v) if numeric else v but then top cleaning ambiguous.
    # We'll implement _heap_top handling both: if entries are numeric negatives, convert back.
    if _is_num(v): return (-v,ck)
    return (v,ck)
def _heap_top(heap,counts,kind):
    if kind=="max" and heap and isinstance(heap[0][0],str):
        # scan counts for string max (heap not reliable for strings)
        best=None
        for ck,cnt in counts.items():
            if cnt>0:
                v=ck[1] if len(ck)>=2 and ck[0]==3 else None
                if v is not None and (best is None or _cmp_val(v,best)>0): best=v
        return best
    while heap:
        top,ck=heap[0]
        if counts.get(ck,0)<=0:
            heapq.heappop(heap); continue
        return -top if kind=="max" and _is_num(top) else top
    return None
def old_vals_of(node,k): return None

# Fix AggregateNode SUM handling: monkey patch approach is messy. Instead rewrite process logic for SUM/AVG via reimplementing class below? We'll handle by adjusting: above code added v once regardless d. For d>1 or d<-1 incorrect.
# To fix, we will patch process by storing delta handling differently: Actually many tests use single-row deltas (d = +-1) except creation initial where d may be >1 for distinct rows? Bag entries have mult maybe >1 for duplicates, delta d could be >1.
# Accept risk? Better fix SUM/AVG block by editing file after.

class WindowNode(_Node):
    def __init__(self,schema,source,partition_by,order_by,windows,src_schema):
        super().__init__(schema,[source])
        self.partition_by=partition_by; self.order_by=order_by; self.windows=windows
        self.src_schema=src_schema; self.src_idx={c:i for i,c in enumerate(src_schema)}
        self.pb_idx=[src_schema.index(c) for c in partition_by]
        self.cmp=_make_cmp(order_by,src_schema,self.src_idx)
        self.input_bag={}
        self.partitions={}  # pkey -> {entry_key: [mult, vals]}
        self.part_out={}  # pkey -> {out_key: [mult, vals]}
        self.win_list=[]
        for out_col,(func,col) in windows.items():
            self.win_list.append((out_col,func.upper(),col))
    def _recompute_partition(self,pk):
        entries=list(self.partitions.get(pk,{}).values())  # [mult, vals]
        # sort distinct entries
        entries.sort(key=cmp_to_key(lambda a,b: self.cmp(a[1],b[1])))
        # expand
        expanded=[]
        for mult,vals in entries:
            for _ in range(mult): expanded.append(vals)
        new_out={}
        # precompute per window
        for idx,vals in enumerate(expanded):
            row_vals=list(vals)
            # compute windows in order
            for out_col,func,col in self.win_list:
                if func=="ROW_NUMBER": v=idx+1
                elif func=="RANK":
                    cur_ck=tuple(_canon(vals[self.src_idx[c]]) for c,_ in self.order_by)
                    first=next(i for i,p in enumerate(expanded) if tuple(_canon(p[self.src_idx[c]]) for c,_ in self.order_by)==cur_ck)
                    v=first+1
                elif func=="DENSE_RANK":
                    distinct_keys=[]
                    for prev in expanded[:idx+1]:
                        ck=tuple(_canon(prev[self.src_idx[c]]) for c,_ in self.order_by)
                        if ck not in distinct_keys: distinct_keys.append(ck)
                    v=len(distinct_keys)
                elif func=="RUNNING_SUM":
                    ci=self.src_idx[col]; s=None
                    for prev in expanded[:idx+1]:
                        pv=prev[ci]
                        if pv is not None: s=pv if s is None else s+pv
                    v=s
                elif func=="LAG":
                    v=expanded[idx-1][self.src_idx[col]] if idx>0 else None
                elif func=="LEAD":
                    v=expanded[idx+1][self.src_idx[col]] if idx+1<len(expanded) else None
                else: raise SchemaError(func)
                row_vals.append(v)
            ov=tuple(row_vals); ok=_row_key(ov)
            if ok in new_out: new_out[ok][0]+=1
            else: new_out[ok]=[1,ov]
        old=self.part_out.get(pk,{})
        delta={}
        for ok,ov in old.items():
            if ok not in new_out: delta[ok]=(-ov[0],ov[1])
            elif new_out[ok][0]!=ov[0]: delta[ok]=(new_out[ok][0]-ov[0],new_out[ok][1])
        for ok,ov in new_out.items():
            if ok not in old: delta[ok]=(ov[0],ov[1])
        self.part_out[pk]=new_out
        return delta
    def process(self,input_name,delta):
        affected=set()
        for k,(d,vals) in delta.items():
            if d==0: continue
            pk=_row_key(tuple(vals[i] for i in self.pb_idx))
            affected.add(pk)
            old=self.input_bag.get(k,(0,None))[0]; new=old+d
            if new<=0: self.input_bag.pop(k,None)
            else: self.input_bag[k]=[new,vals]
            pd=self.partitions.setdefault(pk,{})
            if new<=0: pd.pop(k,None)
            else: pd[k]=[new,vals]
            if not pd: self.partitions.pop(pk,None)
        out={}
        for pk in affected:
            for ok,(dd,vals) in self._recompute_partition(pk).items():
                if ok in out: out[ok]=(out[ok][0]+dd,vals)
                else: out[ok]=(dd,vals)
        _apply_delta_to_bag(self.bag,out)
        return out

class TopKNode(_Node):
    def __init__(self,schema,source,partition_by,order_by,k,src_schema):
        super().__init__(schema,[source])
        self.partition_by=partition_by; self.order_by=order_by; self.k=k
        self.src_schema=src_schema; self.src_idx={c:i for i,c in enumerate(src_schema)}
        self.pb_idx=[src_schema.index(c) for c in partition_by]
        self.cmp=_make_cmp(order_by,src_schema,self.src_idx)
        self.input_bag={}
        self.part_sorted={}  # pk -> list of entry keys sorted
        self.part_out={}  # pk -> {key:[mult,vals]}
    def _insert_sorted(self,pk,key):
        lst=self.part_sorted.setdefault(pk,[])
        # binary search
        lo,hi=0,len(lst)
        while lo<hi:
            mid=(lo+hi)//2
            c=self.cmp(self.input_bag[lst[mid]][1], self.input_bag[key][1])
            if c<0: lo=mid+1
            else: hi=mid
        lst.insert(lo,key)
    def _recompute(self,pk):
        if self.k==0: new_out={}
        else:
            new_out={}
            count=0
            for key in self.part_sorted.get(pk,[]):
                if count>=self.k: break
                mult,vals=self.input_bag[key]
                take=min(mult,self.k-count)
                new_out[key]=[take,vals]; count+=take
        old=self.part_out.get(pk,{})
        delta={}
        for ok,ov in old.items():
            if ok not in new_out: delta[ok]=(-ov[0],ov[1])
            elif new_out[ok][0]!=ov[0]: delta[ok]=(new_out[ok][0]-ov[0],new_out[ok][1])
        for ok,ov in new_out.items():
            if ok not in old: delta[ok]=(ov[0],ov[1])
        self.part_out[pk]=new_out
        return delta
    def process(self,input_name,delta):
        affected=set()
        for k,(d,vals) in delta.items():
            if d==0: continue
            pk=_row_key(tuple(vals[i] for i in self.pb_idx))
            affected.add(pk)
            old=self.input_bag.get(k,(0,None))[0]; new=old+d
            if new<=0:
                self.input_bag.pop(k,None)
                lst=self.part_sorted.get(pk,[])
                if k in lst: lst.remove(k)
            else:
                was_present=old>0
                self.input_bag[k]=[new,vals]
                if not was_present: self._insert_sorted(pk,k)
        out={}
        for pk in affected:
            for ok,(dd,vals) in self._recompute(pk).items():
                if ok in out: out[ok]=(out[ok][0]+dd,vals)
                else: out[ok]=(dd,vals)
        _apply_delta_to_bag(self.bag,out)
        return out

class RecursiveNode(_Node):
    def __init__(self,schema,base,step,on,proj,rec_prefix,step_prefix,max_iter,base_schema,step_schema):
        super().__init__(schema,[base,step])
        self.base_name=base; self.step_name=step; self.on=on; self.proj=proj
        self.rec_prefix=rec_prefix; self.step_prefix=step_prefix; self.max_iter=max_iter
        self.base_schema=base_schema; self.step_schema=step_schema
        self.rec_idx=[base_schema.index(c) for c,_ in on]
        self.step_idx=[step_schema.index(c) for _,c in on]
        self.base_bag={}; self.step_bag={}
        self.B=set()  # distinct keys in base
        self.S=set()  # distinct keys in step
        self.R=set()  # distinct derived keys (output)
        self.supports={}  # R key -> set of supports: ('base',) or (pred_key, step_key)
        self.pred_children={}  # pred_key -> set of child keys
        self.step_children={}  # step_key -> set of child keys
    def _derive(self,rv,sv):
        combined={}
        for c,v in zip(self.base_schema,rv): combined[self.rec_prefix+c]=v
        for c,v in zip(self.step_schema,sv): combined[self.step_prefix+c]=v
        def lookup(col): return combined[col]
        return tuple(_eval_expr(e,lookup) for e in self.proj.values())
    def _match(self,rv,sv):
        for li,si in zip(self.rec_idx,self.step_idx):
            if rv[li] is None or sv[si] is None or not _eq(rv[li],sv[si]): return False
        return True
    def _add_support(self,child,sup):
        self.supports.setdefault(child,set()).add(sup)
        if sup!=('base',):
            self.pred_children.setdefault(sup[0],set()).add(child)
            self.step_children.setdefault(sup[1],set()).add(child)
    def _insert_propagate(self,seed_keys):
        # seed_keys: set of R keys newly added (base or derived) that are in R, need propagate via S
        from collections import deque
        q=deque(seed_keys)
        while q:
            pred=q.popleft()
            if pred not in self.R: continue
            pv=self.bag.get(pred,None)
            # need rep values for pred: stored in R rep dict
            rv=self._R_rep[pred]
            for sk in list(self.S):
                sv=self._S_rep[sk]
                if self._match(rv,sv):
                    child_vals=self._derive(rv,sv); ck=_row_key(child_vals)
                    if ck not in self.R:
                        self.R.add(ck); self._R_rep[ck]=child_vals
                        self._add_support(ck,(pred,sk))
                        q.append(ck)
                    else:
                        self._add_support(ck,(pred,sk))
    _R_rep={}
    _S_rep={}
    def _do_deletion(self,deleted_base,deleted_step):
        # over-delete
        seeds=set()
        for bk in deleted_base:
            if bk in self.R: seeds.add(bk)
        for sk in deleted_step:
            seeds.update(self.step_children.get(sk,[]))
        # BFS over-delete
        from collections import deque
        over=set(); q=deque(seeds)
        while q:
            k=q.popleft()
            if k not in self.R or k in over: continue
            over.add(k)
            for child in list(self.pred_children.get(k,[])):
                if child not in over: q.append(child)
        # remove over from R (keep supports)
        for k in over:
            self.R.discard(k); self._R_rep.pop(k,None)
        # re-derive iteratively
        changed=True
        while changed:
            changed=False
            for k in list(over):
                if k in self.R: continue
                sups=self.supports.get(k,())
                # need rep vals: store in _over_rep
                valid=False
                for sup in sups:
                    if sup==('base',):
                        if k in self.B: valid=True; break
                    else:
                        if sup[0] in self.R and sup[1] in self.S: valid=True; break
                if valid:
                    self.R.add(k); self._R_rep[k]=self._over_rep[k]
                    changed=True
        # cleanup non-restored
        for k in over:
            if k not in self.R:
                self.supports.pop(k,None)
                # remove pred/step child links for this child
                for lst in (self.pred_children,self.step_children):
                    for d in list(lst.values()):
                        d.discard(k)
        return over
    def process(self,input_name,delta):
        old_R=set(self.R)
        old_R_rep=dict(self._R_rep)
        inserted=set(); deleted=set()
        if input_name==self.base_name:
            for k,(d,vals) in delta.items():
                old=self.base_bag.get(k,(0,None))[0]; new=old+d
                if new<=0: self.base_bag.pop(k,None)
                else: self.base_bag[k]=[new,vals]
                was=k in self.B; now=new>0
                if now and not was: self.B.add(k); inserted.add(k)
                if was and not now: self.B.discard(k); deleted.add(k)
            # deletions first
            if deleted:
                self._do_deletion(deleted,set())
            # insertions
            if inserted:
                for k in inserted:
                    if k not in self.R:
                        self.R.add(k); self._R_rep[k]=self.base_bag[k][1]
                        self._add_support(k,('base',))
                self._insert_propagate(inserted)
        else:
            for k,(d,vals) in delta.items():
                old=self.step_bag.get(k,(0,None))[0]; new=old+d
                if new<=0: self.step_bag.pop(k,None)
                else: self.step_bag[k]=[new,vals]
                was=k in self.S; now=new>0
                if now and not was: self.S.add(k); self._S_rep[k]=vals; inserted.add(k)
                if was and not now: self.S.discard(k); self._S_rep.pop(k,None); deleted.add(k)
            if deleted:
                self._do_deletion(set(),deleted)
            if inserted:
                # for each new step, find R preds matching
                seeds=set()
                for sk in inserted:
                    sv=self._S_rep[sk]
                    for pk in list(self.R):
                        rv=self._R_rep[pk]
                        if self._match(rv,sv):
                            child_vals=self._derive(rv,sv); ck=_row_key(child_vals)
                            if ck not in self.R:
                                self.R.add(ck); self._R_rep[ck]=child_vals
                                self._add_support(ck,(pk,sk))
                                seeds.add(ck)
                            else:
                                self._add_support(ck,(pk,sk))
                if seeds: self._insert_propagate(seeds)
        # compute delta R diff
        out={}
        for k in self.R-old_R:
            out[k]=(1,self._R_rep[k])
        for k in old_R-self.R:
            out[k]=(-1,old_R_rep.get(k,(None,)*len(self.schema)))
        _apply_delta_to_bag(self.bag,out)
        return out

# Fix RecursiveNode: _do_deletion needs _over_rep for over-deleted rows
_orig_do_deletion = RecursiveNode._do_deletion
def _do_deletion_patched(self, deleted_base, deleted_step):
    # capture reps before removal
    seeds=set()
    for bk in deleted_base:
        if bk in self.R: seeds.add(bk)
    for sk in deleted_step:
        seeds.update(self.step_children.get(sk,[]))
    from collections import deque
    over=set(); q=deque(seeds)
    while q:
        k=q.popleft()
        if k not in self.R or k in over: continue
        over.add(k)
        for child in list(self.pred_children.get(k,[])):
            if child not in over: q.append(child)
    self._over_rep={k:self._R_rep[k] for k in over if k in self._R_rep}
    for k in over:
        self.R.discard(k); self._R_rep.pop(k,None)
    changed=True
    while changed:
        changed=False
        for k in list(over):
            if k in self.R: continue
            for sup in self.supports.get(k,()):
                valid=False
                if sup==('base',):
                    valid=k in self.B
                else:
                    valid=(sup[0] in self.R and sup[1] in self.S)
                if valid:
                    self.R.add(k); self._R_rep[k]=self._over_rep[k]; changed=True; break
    for k in over:
        if k not in self.R:
            self.supports.pop(k,None)
            for lst in (self.pred_children,self.step_children):
                for d in list(lst.values()): d.discard(k)
    return over
RecursiveNode._do_deletion=_do_deletion_patched
RecursiveNode._over_rep={}

class IVMEngine:
    def __init__(self):
        self.tables={}  # name -> dict(columns,pk,rows)
        self.views={}  # name -> _Node
        self.view_order=[]
        self.version=0
        self.subs={}  # id -> (view, callback)
        self.next_sub=1
    def _check_name_free(self,name):
        if not isinstance(name,str) or not name: raise SchemaError("invalid name")
        if name in self.tables or name in self.views: raise SchemaError("duplicate name")
    def _source_schema(self,name):
        if name in self.tables: return self.tables[name]["columns"]
        if name in self.views: return self.views[name].schema
        raise SchemaError(f"unknown source {name!r}")
    def _source_bag_delta(self,name):
        if name in self.tables:
            return { _row_key(v): (1,v) for v in [r[1] for r in self.tables[name]["rows"].values()] }
        else:
            return {k:(mult,vals) for k,(mult,vals) in self.views[name].bag.items()}
    def create_table(self,name,columns,primary_key):
        self._check_name_free(name)
        if not isinstance(columns,(list,tuple)) or len(columns)==0: raise SchemaError("columns empty")
        if len(set(columns))!=len(columns): raise SchemaError("duplicate columns")
        if primary_key not in columns: raise SchemaError("pk not in columns")
        self.tables[name]={"columns":list(columns),"pk":primary_key,"rows":{}}
    def table_columns(self,name):
        if name not in self.tables: raise SchemaError("unknown table")
        return list(self.tables[name]["columns"])
    def view_columns(self,name):
        if name not in self.views: raise SchemaError("unknown view")
        return list(self.views[name].schema)
    def create_view(self,name,spec):
        self._check_name_free(name)
        if not isinstance(spec,dict) or "op" not in spec: raise SchemaError("bad spec")
        op=spec["op"]
        node=None
        if op=="filter":
            src=spec.get("source"); 
            if not isinstance(src,str): raise SchemaError("bad source")
            sch=self._source_schema(src)
            where=_validate_where(spec.get("where",[]),sch)
            node=FilterNode(list(sch),src,where)
        elif op=="project":
            src=spec.get("source"); sch=self._source_schema(src)
            cm=spec.get("columns")
            if not isinstance(cm,dict) or not cm: raise SchemaError("columns must be non-empty dict")
            for e in cm.values(): _validate_expr(e,sch)
            node=ProjectNode(list(cm.keys()),src,cm,sch)
        elif op=="distinct":
            src=spec.get("source"); sch=self._source_schema(src)
            node=DistinctNode(list(sch),src)
        elif op=="join":
            left=spec.get("left"); right=spec.get("right")
            lsch=self._source_schema(left); rsch=self._source_schema(right)
            on=spec.get("on")
            if not isinstance(on,(list,tuple)) or len(on)==0: raise SchemaError("on non-empty")
            for lc,rc in on:
                if lc not in lsch or rc not in rsch: raise SchemaError("unknown join column")
            how=spec.get("how","inner")
            if how not in ("inner","left","semi","anti"): raise SchemaError("bad how")
            lp=spec.get("left_prefix",""); rp=spec.get("right_prefix","")
            if not isinstance(lp,str) or not isinstance(rp,str): raise SchemaError("bad prefix")
            if how in ("inner","left"):
                out=[lp+c for c in lsch]+[rp+c for c in rsch]
            else:
                out=[lp+c for c in lsch]
            if len(set(out))!=len(out): raise SchemaError("column collision in join")
            node=JoinNode(out,left,right,list(on),how,lp,rp,lsch,rsch)
        elif op=="aggregate":
            src=spec.get("source"); sch=self._source_schema(src)
            gb=spec.get("group_by",[])
            if not isinstance(gb,(list,tuple)): raise SchemaError("bad group_by")
            for c in gb:
                if c not in sch: raise SchemaError("unknown group_by col")
            aggs=spec.get("aggs")
            if not isinstance(aggs,dict) or not aggs: raise SchemaError("aggs non-empty")
            for out_col,(func,col) in aggs.items():
                if not isinstance(func,str) or func.upper() not in ("COUNT","SUM","AVG","MIN","MAX"): raise SchemaError("bad agg func")
                if col=="*":
                    if func.upper()!="COUNT": raise SchemaError("* only for COUNT")
                elif col not in sch: raise SchemaError("unknown agg col")
            out=list(gb)+list(aggs.keys())
            if len(set(out))!=len(out): raise SchemaError("duplicate output columns")
            having=spec.get("having",None)
            if having is not None:
                having=_validate_where(having,out)
            node=AggregateNode(out,src,list(gb),aggs,having,sch)
        elif op=="union_all":
            sources=spec.get("sources")
            if not isinstance(sources,(list,tuple)) or len(sources)<2: raise SchemaError("union_all needs >=2")
            sch0=self._source_schema(sources[0])
            for s in sources[1:]:
                if self._source_schema(s)!=sch0: raise SchemaError("union_all schema mismatch")
            node=UnionNode(list(sch0),list(sources))
        elif op=="recursive_union":
            base=spec.get("base"); step=spec.get("step_right")
            bsch=self._source_schema(base); ssch=self._source_schema(step)
            on=spec.get("on")
            if not isinstance(on,(list,tuple)) or len(on)==0: raise SchemaError("on non-empty")
            for rc,sc in on:
                if rc not in bsch or sc not in ssch: raise SchemaError("unknown recursive on col")
            proj=spec.get("project")
            if not isinstance(proj,dict) or not proj: raise SchemaError("project required")
            if list(proj.keys())!=list(bsch): raise SchemaError("project must match base columns")
            rp=spec.get("rec_prefix","rec_"); sp=spec.get("step_prefix","step_")
            if not isinstance(rp,str) or not isinstance(sp,str): raise SchemaError("bad prefix")
            combined=[rp+c for c in bsch]+[sp+c for c in ssch]
            if len(set(combined))!=len(combined): raise SchemaError("prefix collision")
            for e in proj.values(): _validate_expr(e,combined)
            mi=spec.get("max_iterations",1000)
            if isinstance(mi,bool) or not isinstance(mi,int) or mi<0: raise SchemaError("bad max_iterations")
            node=RecursiveNode(list(bsch),base,step,list(on),proj,rp,sp,mi,bsch,ssch)
        elif op=="window":
            src=spec.get("source"); sch=self._source_schema(src)
            pb=spec.get("partition_by",[])
            if not isinstance(pb,(list,tuple)): raise SchemaError("bad partition_by")
            for c in pb:
                if c not in sch: raise SchemaError("unknown partition col")
            ob=_validate_order_by(spec.get("order_by"),sch)
            wins=spec.get("windows")
            if not isinstance(wins,dict) or not wins: raise SchemaError("windows non-empty")
            for out_col,(func,col) in wins.items():
                if not isinstance(func,str) or func.upper() not in ("ROW_NUMBER","RANK","DENSE_RANK","RUNNING_SUM","LAG","LEAD"): raise SchemaError("bad window func")
                if func.upper() in ("ROW_NUMBER","RANK","DENSE_RANK"):
                    if col is not None: raise SchemaError("window func needs None col")
                else:
                    if col not in sch: raise SchemaError("unknown window col")
            out=list(sch)+list(wins.keys())
            if len(set(out))!=len(out): raise SchemaError("duplicate window output")
            node=WindowNode(out,src,list(pb),ob,wins,sch)
        elif op=="top_k":
            src=spec.get("source"); sch=self._source_schema(src)
            pb=spec.get("partition_by",[])
            for c in pb:
                if c not in sch: raise SchemaError("unknown partition col")
            ob=_validate_order_by(spec.get("order_by"),sch)
            k=spec.get("k")
            if isinstance(k,bool) or not isinstance(k,int) or k<0: raise SchemaError("bad k")
            node=TopKNode(list(sch),src,list(pb),ob,k,sch)
        else:
            raise SchemaError(f"unknown op {op!r}")
        self.views[name]=node; self.view_order.append(name)
        # initial materialization
        for src in node.inputs:
            delta=self._source_bag_delta(src)
            node.process(src,delta)
    def drop_view(self,name):
        if name not in self.views: raise SchemaError("unknown view")
        for vn in self.view_order:
            if vn==name: continue
            if name in self.views[vn].inputs: raise DependencyError("view still depended on")
        del self.views[name]; self.view_order.remove(name)
        for sid in list(self.subs):
            if self.subs[sid][0]==name: del self.subs[sid]
    def apply_batch(self,ops):
        if not isinstance(ops,(list,tuple)): raise SchemaError("ops must be list")
        # clone tables
        new_tables={}
        changed={}  # table -> set of pk canon keys touched
        for n,t in self.tables.items():
            new_tables[n]={"columns":list(t["columns"]),"pk":t["pk"],"rows":dict(t["rows"])}
            changed[n]=set()
        for op in ops:
            if not isinstance(op,(list,tuple)) or len(op)==0: raise SchemaError("bad op")
            tag=op[0]
            if tag=="insert":
                if len(op)!=3: raise SchemaError("bad insert")
                _,tbl,row=op
                if tbl not in self.tables: raise SchemaError("unknown table")
                t=new_tables[tbl]
                if not isinstance(row,dict): raise SchemaError("row must be dict")
                for c in row:
                    if c not in t["columns"]: raise SchemaError("unknown column")
                if t["pk"] not in row or row[t["pk"]] is None: raise ConstraintError("missing PK")
                pk=row[t["pk"]]
                if _canon(pk) in t["rows"]: raise ConstraintError("duplicate PK")
                vals=tuple(row.get(c,None) for c in t["columns"])
                t["rows"][_canon(pk)]=(pk,vals); changed[tbl].add(_canon(pk))
            elif tag=="update":
                if len(op)!=4: raise SchemaError("bad update")
                _,tbl,pk,updates=op
                if tbl not in self.tables: raise SchemaError("unknown table")
                t=new_tables[tbl]
                if not isinstance(updates,dict): raise SchemaError("updates must be dict")
                for c in updates:
                    if c not in t["columns"]: raise SchemaError("unknown column")
                key=_canon(pk)
                if key not in t["rows"]: raise ConstraintError("missing PK on update")
                if t["pk"] in updates and not _eq(updates[t["pk"]],pk): raise ConstraintError("cannot modify PK")
                old_pk,old_vals=t["rows"][key]
                vals=list(old_vals)
                for c,v in updates.items(): vals[t["columns"].index(c)]=v
                t["rows"][key]=(old_pk,tuple(vals)); changed[tbl].add(key)
            elif tag=="delete":
                if len(op)!=3: raise SchemaError("bad delete")
                _,tbl,pk=op
                if tbl not in self.tables: raise SchemaError("unknown table")
                t=new_tables[tbl]
                if _canon(pk) not in t["rows"]: raise ConstraintError("missing PK on delete")
                del t["rows"][_canon(pk)]; changed[tbl].add(_canon(pk))
            else:
                raise SchemaError(f"unknown op {tag!r}")
        # commit tables (only changed PKs)
        deltas={}
        for n,t in new_tables.items():
            old=self.tables[n]["rows"]
            d={}
            for k in changed[n]:
                in_new=k in t["rows"]; in_old=k in old
                if in_new and not in_old:
                    d[_row_key(t["rows"][k][1])]=(1,t["rows"][k][1])
                elif in_old and not in_new:
                    d[_row_key(old[k][1])]=(-1,old[k][1])
                elif in_new and in_old and _row_key(old[k][1])!=_row_key(t["rows"][k][1]):
                    d[_row_key(old[k][1])]=(-1,old[k][1])
                    d[_row_key(t["rows"][k][1])]=(1,t["rows"][k][1])
            deltas[n]=d
        self.tables=new_tables
        self.version+=1
        # propagate in topo order (creation order)
        view_deltas={}
        for vn in self.view_order:
            node=self.views[vn]
            out={}
            for src in node.inputs:
                if src in deltas: delta=deltas[src]
                elif src in view_deltas: delta=view_deltas[src]
                else: delta={}
                if not delta: continue
                od=node.process(src,delta)
                for k,(dd,vals) in od.items():
                    if k in out: out[k]=(out[k][0]+dd,vals)
                    else: out[k]=(dd,vals)
            # clean zero
            out={k:v for k,v in out.items() if v[0]!=0}
            view_deltas[vn]=out
        # notify in topo order
        for vn in self.view_order:
            d=view_deltas.get(vn,{})
            if not d: continue
            for sid,(vname,cb) in list(self.subs.items()):
                if vname!=vn: continue
                payload=[(dd,dict(zip(self.views[vn].schema,vals))) for dd,(k,(dd,vals)) in [(k,v) for k,v in d.items()] ] if False else [(dd,dict(zip(self.views[vn].schema,vals))) for k,(dd,vals) in d.items()]
                cb(vn,payload)
        return self.version
    def query_view(self,name,order_by=None,limit=None):
        if name not in self.views: raise SchemaError("unknown view")
        node=self.views[name]
        if limit is not None:
            if isinstance(limit,bool) or not isinstance(limit,int) or limit<0: raise SchemaError("bad limit")
        cmp=None
        if order_by is not None:
            ob=_validate_order_by(order_by,node.schema)
            cmp=_make_cmp(ob,node.schema,{c:i for i,c in enumerate(node.schema)})
        rows=[]
        for k,(mult,vals) in node.bag.items():
            for _ in range(mult): rows.append(vals)
        if cmp: rows.sort(key=cmp_to_key(cmp))
        if limit is not None: rows=rows[:limit]
        return [dict(zip(node.schema,vals)) for vals in rows]
    def subscribe(self,view_name,callback):
        if view_name not in self.views: raise SchemaError("unknown view")
        sid=self.next_sub; self.next_sub+=1
        self.subs[sid]=(view_name,callback)
        return sid
    def unsubscribe(self,sub_id):
        if sub_id not in self.subs: raise KeyError(sub_id)
        del self.subs[sub_id]

# Patch AggregateNode SUM/AVG and MIN/MAX handling issues: replace _update logic by fixing process via corrected implementation below
# Instead, fix by monkey-patching process with a cleaner version
def _agg_process(self,input_name,delta):
    affected=set()
    for k,(d,vals) in delta.items():
        if d==0: continue
        gvals=tuple(vals[i] for i in self.gb_idx)
        gk=_row_key(gvals)
        st=self.groups.get(gk)
        if st is None:
            st={"count":0,"rep":gvals,"agg":{o:{"cnt":0,"sum":0,"counts":{},"minheap":[],"maxheap":[]} for o,_,_,_ in self.agg_list}}
            self.groups[gk]=st
        st["count"]+=d
        for out_col,func,col,ci in self.agg_list:
            if ci is None: continue
            v=vals[ci]
            if v is None: continue
            ast=st["agg"][out_col]
            if func=="COUNT":
                ast["cnt"]+=d
            elif func in ("SUM","AVG"):
                ast["cnt"]+=d; ast["sum"]+= v*d
            elif func in ("MIN","MAX"):
                ck=_canon(v)
                if d>0:
                    ast["counts"][ck]=ast["counts"].get(ck,0)+d
                    heapq.heappush(ast["minheap"],(v,ck))
                    heapq.heappush(ast["maxheap"],(-v if _is_num(v) else v,ck))
                else:
                    nv=ast["counts"].get(ck,0)+d
                    if nv<=0: ast["counts"].pop(ck,None)
                    else: ast["counts"][ck]=nv
        affected.add(gk)
    if not self.group_by:
        gk=_row_key(())
        if gk not in self.groups:
            self.groups[gk]={"count":0,"rep":(),"agg":{o:{"cnt":0,"sum":0,"counts":{},"minheap":[],"maxheap":[]} for o,_,_,_ in self.agg_list}}
        affected.add(gk)
    out={}
    # remember old vals from bag before applying
    for gk in affected:
        st=self.groups.get(gk)
        new_entry=None
        if st is not None and not (self.group_by and st["count"]<=0):
            vals=list(st["rep"])
            for out_col,func,col,ci in self.agg_list:
                ast=st["agg"][out_col]
                if func=="COUNT" and ci is None: vals.append(st["count"])
                elif func=="COUNT": vals.append(ast["cnt"])
                elif func=="SUM": vals.append(ast["sum"] if ast["cnt"]>0 else None)
                elif func=="AVG": vals.append(ast["sum"]/ast["cnt"] if ast["cnt"]>0 else None)
                elif func=="MIN": vals.append(_heap_top(ast["minheap"],ast["counts"],"min"))
                elif func=="MAX": vals.append(_heap_top(ast["maxheap"],ast["counts"],"max"))
            out_vals=tuple(vals)
            if self.having:
                ok=True; idx={c:i for i,c in enumerate(self.schema)}
                for c,op,pv in self.having:
                    if not _pred_match(out_vals[idx[c]],op,pv): ok=False; break
                if ok: new_entry=(_row_key(out_vals),out_vals)
            else: new_entry=(_row_key(out_vals),out_vals)
        old=self.prev.get(gk)
        if old!=new_entry:
            if old is not None:
                # old vals stored in prev tuple
                if old[0] in out: out[old[0]]=(out[old[0]][0]-1,old[1])
                else: out[old[0]]=(-1,old[1])
            if new_entry is not None:
                if new_entry[0] in out: out[new_entry[0]]=(out[new_entry[0]][0]+1,new_entry[1])
                else: out[new_entry[0]]=(1,new_entry[1])
            self.prev[gk]=new_entry
        if self.group_by and st is not None and st["count"]<=0:
            self.groups.pop(gk,None)
    _apply_delta_to_bag(self.bag,out)
    return out
AggregateNode.process=_agg_process
AggregateNode.prev={}
# Note: prev is class attr shared - need per instance. Fix in __init__ via wrapper
_orig_agg_init=AggregateNode.__init__
def _agg_init(self,schema,source,group_by,aggs,having,src_schema):
    _orig_agg_init(self,schema,source,group_by,aggs,having,src_schema)
    self.prev={}
AggregateNode.__init__=_agg_init
