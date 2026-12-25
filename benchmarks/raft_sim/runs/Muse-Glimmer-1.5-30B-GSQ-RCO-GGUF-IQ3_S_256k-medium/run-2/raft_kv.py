from __future__ import annotations
import copy, json, random
from typing import Any
from sim import Message, DiskStorage

def _strict_eq(a,b):
    return type(a) is type(b) and a==b
def _deep(x):
    return json.loads(json.dumps(x))

class RaftKVNode:
    def __init__(self, node_id, cluster_members, storage, rng, snapshot_threshold=50):
        self.node_id=node_id
        self.storage=storage
        self.rng=rng
        self.snapshot_threshold=snapshot_threshold
        self.role="follower"
        self.current_term=0
        self.voted_for=None
        self.leader_id=None
        self.log=[]  # entries after snapshot_index, each {"term":int,"op":dict,"req_id":str|None}
        self.commit_index=0
        self.last_applied=0
        self.snapshot_index=0
        self.snapshot_term=0
        self.snapshot_data=None
        # state machine
        self.kv={}  # key -> {"value","mod_revision","version","lease_id"}
        self.revision=0
        self.leases={} # id -> {"ttl_ms":int,"keys":set}
        self.dedup={}
        self.members=sorted(cluster_members)
        self.joint_old=None
        self.joint_new=None
        self.in_joint=False
        # leader state
        self.next_index={}
        self.match_index={}
        self.votes=set()
        self.prevote_votes=set()
        self.committed_current_term=False
        self.lease_deadlines={} # local only
        self.pending={} # req_id -> {"index","kind","op"}
        self.pending_responses=[] # list tuple
        self.read_pending={} # req_id -> {"read_index","acks","deadline"}
        self.transfer=None # {"target","deadline","sent","req_id"}
        self._await_transfer=None
        self.pending_single=None # {"index","members","req_id"}
        self.pending_joint=None # {"joint_index","req_id","new"}
        self.pending_cnew=None # {"index","req_id","new"}
        self._initialized=False
        self._election_deadline=0
        self._last_contact=0
        self._last_heartbeat=0
        self._last_election_reset=0
        try:
            data=storage.read()
        except Exception:
            data=None
        if data:
            try: self._restore(data)
            except Exception: pass
    # persistence
    def _persist(self):
        state={
            "current_term":self.current_term,"voted_for":self.voted_for,
            "log":_deep(self.log),"commit_index":self.commit_index,"last_applied":self.last_applied,
            "snapshot_index":self.snapshot_index,"snapshot_term":self.snapshot_term,
            "snapshot_data":_deep(self.snapshot_data) if self.snapshot_data else None,
            "kv":_deep(self.kv),"revision":self.revision,
            "leases":{k:{"ttl_ms":v["ttl_ms"],"keys":sorted(v["keys"])} for k,v in self.leases.items()},
            "dedup":_deep(self.dedup),"members":list(self.members),
            "joint_old":list(self.joint_old) if self.joint_old else None,
            "joint_new":list(self.joint_new) if self.joint_new else None,
            "in_joint":self.in_joint,
        }
        self.storage.write(state)
    def _restore(self,data):
        self.current_term=data.get("current_term",0)
        self.voted_for=data.get("voted_for")
        self.log=data.get("log",[])
        self.commit_index=data.get("commit_index",0)
        self.last_applied=data.get("last_applied",0)
        self.snapshot_index=data.get("snapshot_index",0)
        self.snapshot_term=data.get("snapshot_term",0)
        self.snapshot_data=data.get("snapshot_data")
        self.kv=data.get("kv",{})
        self.revision=data.get("revision",0)
        self.leases={}
        for k,v in data.get("leases",{}).items():
            self.leases[k]={"ttl_ms":v["ttl_ms"],"keys":set(v.get("keys",[]))}
        self.dedup=data.get("dedup",{})
        self.members=sorted(data.get("members",self.members))
        self.joint_old=data.get("joint_old"); self.joint_new=data.get("joint_new")
        self.in_joint=bool(data.get("in_joint",False))
        # ensure kv lease detach consistency? trust
    def _init_timers(self,now):
        if not self._initialized:
            self._initialized=True
            self._election_deadline=now+self._rand_election()
            self._last_contact=now
            self._last_heartbeat=now
            self._last_election_reset=now
    def _rand_election(self):
        return self.rng.randint(150,300)
    def _reset_election(self,now):
        self._election_deadline=now+self._rand_election()
        self._last_contact=now
        self._last_election_reset=now
    # indices
    def _last_log_index(self): return self.snapshot_index+len(self.log)
    def _last_log_term(self):
        return self.log[-1]["term"] if self.log else self.snapshot_term
    def _term_at(self,idx):
        if idx==0: return 0
        if idx<=self.snapshot_index: return self.snapshot_term if idx==self.snapshot_index else 0
        pos=idx-self.snapshot_index-1
        if 0<=pos<len(self.log): return self.log[pos]["term"]
        return -1
    def _entry_at(self,idx):
        pos=idx-self.snapshot_index-1
        if 0<=pos<len(self.log): return self.log[pos]
        return None
    def _up_to_date(self, cand_term, cand_last):
        lt=self._last_log_term(); li=self._last_log_index()
        return cand_term>lt or (cand_term==lt and cand_last>=li)
    # quorum sets
    def _quorum_sets(self):
        if self.in_joint and self.joint_old and self.joint_new:
            return [sorted(self.joint_old), sorted(self.joint_new)]
        return [sorted(self.members)]
    def _quorum_ok(self, counts): # counts: dict set->count? helper below
        pass
    def _has_quorum(self, supporters:set[str]):
        for s in self._quorum_sets():
            need=len(s)//2+1
            cnt=sum(1 for x in s if x in supporters)
            if cnt<need: return False
        return True
    def _match_quorum(self, idx):
        for s in self._quorum_sets():
            need=len(s)//2+1
            cnt=0
            for x in s:
                if x==self.node_id:
                    if self.match_index.get(x,0)>=idx: cnt+=1
                else:
                    if self.match_index.get(x,0)>=idx: cnt+=1
            if cnt<need: return False
        return True
    def _peer_set(self):
        peers=set(self.members)
        if self.in_joint:
            peers|=set(self.joint_old or []); peers|=set(self.joint_new or [])
        if self.pending_single: peers|=set(self.pending_single["members"])
        if self.pending_joint: peers|=set(self.pending_joint["new"])
        if self.pending_cnew: peers|=set(self.pending_cnew["new"])
        peers.discard(self.node_id)
        return peers
    # snapshot helpers
    def _make_snapshot_data(self):
        return {"kv":_deep(self.kv),"revision":self.revision,
            "leases":{k:{"ttl_ms":v["ttl_ms"],"keys":sorted(v["keys"])} for k,v in self.leases.items()},
            "dedup":_deep(self.dedup),"members":list(self.members),
            "joint_old":list(self.joint_old) if self.joint_old else None,
            "joint_new":list(self.joint_new) if self.joint_new else None,
            "in_joint":self.in_joint}
    def _maybe_snapshot(self):
        if self.last_applied-self.snapshot_index>=self.snapshot_threshold and self.last_applied>self.snapshot_index:
            idx=self.last_applied
            term=self._term_at(idx) if idx>self.snapshot_index else self.snapshot_term
            if idx<=self.snapshot_index: return
            self.snapshot_data=self._make_snapshot_data()
            self.snapshot_index=idx; self.snapshot_term=term
            # trim log entries <= idx
            keep=self.log[idx-self.snapshot_index:] if False else None
            # recompute: entries with absolute index <= idx removed
            # before update snapshot_index was old; we already changed, so use len logic: number removed = idx - old_snapshot? Easier: we set snapshot_index, log should start at idx+1.
            # Original log length before trim unknown now; but entries after idx are those with pos >= idx-old_snapshot
            # We lost old. Alternative: trim by recomputing from stored? Fix: capture before.
            # This path flawed; handled below via _do_snapshot instead
            pass
    def _do_snapshot(self):
        if self.last_applied-self.snapshot_index < self.snapshot_threshold: return
        old_idx=self.snapshot_index
        idx=self.last_applied
        if idx<=old_idx: return
        term=self._term_at(idx)
        self.snapshot_data=self._make_snapshot_data()
        # drop first (idx-old_idx) entries
        self.log=self.log[(idx-old_idx):]
        self.snapshot_index=idx; self.snapshot_term=term
        self._persist()
    # state machine helpers
    def _detach_key(self,key):
        e=self.kv.get(key)
        if e and e.get("lease_id") and e["lease_id"] in self.leases:
            self.leases[e["lease_id"]]["keys"].discard(key)
    def _apply_put(self,key,value,lease_id, deferred=False):
        # returns (resp, mutated, keys_changed_set)
        if lease_id is not None and lease_id not in self.leases:
            return ({"ok":False,"error":"lease_not_found"},False,set())
        old=self.kv.get(key)
        self._detach_key(key)
        version=(old["version"]+1) if old else 1
        if deferred:
            # placeholder mod_revision, will fix later
            self.kv[key]={"value":value,"mod_revision":self.revision,"version":version,"lease_id":lease_id}
        else:
            self.revision+=1
            self.kv[key]={"value":value,"mod_revision":self.revision,"version":version,"lease_id":lease_id}
        if lease_id is not None:
            self.leases[lease_id]["keys"].add(key)
        return ({"ok":True,"value":value,"revision":self.revision,"mod_revision":self.kv[key]["mod_revision"],"version":version},True,{key})
    def _apply_delete(self,key,deferred=False):
        old=self.kv.get(key)
        existed=old is not None
        if existed:
            self._detach_key(key); del self.kv[key]
            if not deferred: self.revision+=1
        return ({"ok":True,"existed":existed},existed,{key} if existed else set())
    def _apply_cas(self,key,expected,new,deferred=False):
        old=self.kv.get(key)
        prev=old["value"] if old else None
        if _strict_eq(prev,expected):
            self._detach_key(key)
            version=(old["version"]+1) if old else 1
            if deferred:
                self.kv[key]={"value":new,"mod_revision":self.revision,"version":version,"lease_id":None}
            else:
                self.revision+=1
                self.kv[key]={"value":new,"mod_revision":self.revision,"version":version,"lease_id":None}
            return ({"ok":True,"swapped":True,"previous":prev},True,{key})
        return ({"ok":True,"swapped":False,"previous":prev},False,set())
    def _get_resp(self,key):
        e=self.kv.get(key)
        if e: return {"ok":True,"found":True,"value":e["value"],"revision":self.revision,"mod_revision":e["mod_revision"],"version":e["version"]}
        return {"ok":True,"found":False,"value":None,"revision":self.revision,"mod_revision":0,"version":0}
    def _field(self,key,target):
        e=self.kv.get(key)
        if not e:
            if target=="exists": return False
            if target=="version": return 0
            if target=="mod_revision": return 0
            return None
        if target=="exists": return True
        if target=="version": return e["version"]
        if target=="mod_revision": return e["mod_revision"]
        return e["value"]
    def _eval_compare(self,cmp):
        cur=self._field(cmp["key"],cmp["target"]); val=cmp.get("value"); op=cmp["op"]
        if op=="=": return _strict_eq(cur,val)
        if op=="!=": return not _strict_eq(cur,val)
        if cur is None or val is None or isinstance(cur,bool) or isinstance(val,bool): return False
        try:
            if op=="<": return cur<val
            if op=="<=": return cur<=val
            if op==">": return cur>val
            if op==">=": return cur>=val
        except Exception: return False
        return False
    def _delete_lease(self,lease_id):
        if lease_id not in self.leases: return []
        keys=sorted(self.leases[lease_id]["keys"])
        for k in list(keys):
            if k in self.kv: del self.kv[k]
        del self.leases[lease_id]
        if keys: self.revision+=1
        return keys
    def _apply_entry(self,entry):
        op=entry.get("op",{}); req_id=entry.get("req_id")
        t=op.get("type")
        resp=None
        if t=="noop" or t=="lease_expire":
            if t=="lease_expire":
                self._delete_lease(op.get("lease_id"))
            resp=None
        elif t=="put":
            resp,_m,_s=self._apply_put(op["key"],op["value"],op.get("lease_id"))
        elif t=="delete":
            resp,_m,_s=self._apply_delete(op["key"])
        elif t=="cas":
            resp,_m,_s=self._apply_cas(op["key"],op.get("expected"),op.get("new"))
        elif t=="txn":
            # precheck leases
            branch=None
            ok_all=all(self._eval_compare(c) for c in op.get("compare",[]))
            branch=op.get("success",[]) if ok_all else op.get("failure",[])
            bad=False
            for sub in branch:
                if sub.get("type")=="put" and sub.get("lease_id") is not None and sub["lease_id"] not in self.leases:
                    bad=True; break
            if bad:
                resp={"ok":False,"error":"lease_not_found"}
            else:
                resps=[]; mutated=False; changed=set()
                for sub in branch:
                    st=sub.get("type")
                    if st=="put":
                        r,m,cs=self._apply_put(sub["key"],sub["value"],sub.get("lease_id"),deferred=True)
                    elif st=="delete":
                        r,m,cs=self._apply_delete(sub["key"],deferred=True)
                    elif st=="get":
                        r=self._get_resp(sub["key"]); m=False; cs=set()
                    elif st=="cas":
                        r,m,cs=self._apply_cas(sub["key"],sub.get("expected"),sub.get("new"),deferred=True)
                    else:
                        r={"ok":False,"error":"unknown_op"}; m=False; cs=set()
                    resps.append(r)
                    if m: mutated=True; changed|=cs
                if mutated:
                    self.revision+=1
                    for k in changed:
                        if k in self.kv: self.kv[k]["mod_revision"]=self.revision
                    for sub,r in zip(branch,resps):
                        if sub.get("type") in ("put","cas") and sub.get("key") in changed:
                            r["revision"]=self.revision; r["mod_revision"]=self.revision
                resp={"ok":True,"succeeded":ok_all,"responses":resps}
        elif t=="lease_grant":
            if op["lease_id"] in self.leases:
                resp={"ok":False,"error":"lease_exists"}
            else:
                self.leases[op["lease_id"]]={"ttl_ms":op["ttl_ms"],"keys":set()}
                resp={"ok":True,"lease_id":op["lease_id"],"ttl_ms":op["ttl_ms"]}
        elif t=="lease_keepalive":
            if op["lease_id"] in self.leases:
                resp={"ok":True,"lease_id":op["lease_id"],"ttl_ms":self.leases[op["lease_id"]]["ttl_ms"]}
            else:
                resp={"ok":False,"error":"lease_not_found"}
        elif t=="lease_revoke":
            deleted=self._delete_lease(op["lease_id"]) if op["lease_id"] in self.leases else []
            # _delete_lease returns [] if missing; need distinguish revoked bool
            resp={"ok":True,"revoked":op["lease_id"] not in self.leases and (deleted or True) if False else True,"deleted_keys":deleted}
            # revoked should be False if lease didn't exist
            # recompute: if lease existed before, deleted handling above; we lost info. Fix below via check: we already deleted, can't know. Use stored flag hack: if deleted or lease was present, revoked True. To handle missing, check if resp and lease missing originally - we need precheck.
            # Patch: handled in caller? We'll adjust by tracking before in separate code path - see _apply_entry wrapper: actually redo logic:
            pass
        elif t=="config_joint":
            self.in_joint=True; self.joint_old=sorted(op["old"]); self.joint_new=sorted(op["new"])
            resp=None
        elif t=="config_new":
            self.members=sorted(op["members"]); self.in_joint=False; self.joint_old=None; self.joint_new=None
            resp=None
        elif t=="config_single":
            self.members=sorted(op["members"]); self.in_joint=False; self.joint_old=None; self.joint_new=None
            resp=None
        else:
            resp={"ok":False,"error":"unknown_op"}
        # fix lease_revoke revoked flag: we need pre-state; handled by special case before generic? We'll patch by checking: if t lease_revoke and resp, revoked determined by whether lease existed - we can infer if deleted_keys non-empty or ... missing lease also gives deleted [] and should be False, existing with no keys gives [] but True. Ambiguous. So handle above differently:
        if t=="lease_revoke":
            # This code runs after deletion, ambiguous. Instead we stored _last_revoke_existed before deletion in _apply_entry entry? Not.
            pass
        if req_id and resp is not None:
            self.dedup[req_id]=_deep(resp)
            if req_id in self.pending:
                self.pending_responses.append((req_id,_deep(resp)))
                del self.pending[req_id]
        # config completions handled in _apply_loop
        return resp
    # Need correct lease_revoke: override by pre-checking in apply loop before calling _apply_entry for that type
    def _apply_up_to_commit(self):
        while self.last_applied < self.commit_index:
            idx=self.last_applied+1
            entry=self._entry_at(idx)
            if entry is None: break
            # special lease_revoke precheck
            op=entry.get("op",{}); req_id=entry.get("req_id")
            if op.get("type")=="lease_revoke":
                existed=op["lease_id"] in self.leases
                deleted=self._delete_lease(op["lease_id"]) if existed else []
                resp={"ok":True,"revoked":existed,"deleted_keys":deleted}
                if req_id:
                    self.dedup[req_id]=_deep(resp)
                    if req_id in self.pending:
                        self.pending_responses.append((req_id,_deep(resp))); del self.pending[req_id]
                self.last_applied=idx
                self._after_apply(entry,resp)
                continue
            resp=self._apply_entry(entry)
            self.last_applied=idx
            self._after_apply(entry,resp)
        # leader recovery: committed joint entry with no C_new following -> append C_new
        if self.role=="leader" and self.last_applied>self.snapshot_index:
            joint=None
            for _idx in range(self.snapshot_index+1, self.last_applied+1):
                _e=self._entry_at(_idx)
                if _e and _e["op"].get("type")=="config_joint": joint=_e
                if _e and _e["op"].get("type")=="config_new": joint=None
            if joint:
                new=sorted(joint["op"]["new"])
                idx=self._append_entry({"type":"config_new","members":new}, joint.get("req_id"))
                self.pending_cnew={"index":idx,"req_id":joint.get("req_id"),"new":new}
                if joint.get("req_id") and joint.get("req_id") not in self.pending:
                    self.pending[joint["req_id"]]={"index":idx,"kind":"config_set","op":{}}
                self.in_joint=False; self.joint_old=None; self.joint_new=None; self.members=new
                self._persist()
        # persist after applying? Caller persists
        self._do_snapshot_if_needed()
    def _do_snapshot_if_needed(self):
        if self.last_applied-self.snapshot_index>=self.snapshot_threshold:
            # _do_snapshot persists
            self._do_snapshot()
    def _after_apply(self,entry,resp):
        op=entry.get("op",{}); req_id=entry.get("req_id")
        if op.get("type")=="config_single" and req_id:
            if req_id in self.pending:
                r={"ok":True,"members":sorted(self.members)}
                self.dedup[req_id]=_deep(r)
                self.pending_responses.append((req_id,_deep(r))); del self.pending[req_id]
            if self.pending_single and self.pending_single.get("index")==self.last_applied:
                self.pending_single=None
            if self.node_id not in self.members:
                # step down after success (handled by caller checking? do here if leader)
                if self.role=="leader":
                    self._step_down_preserve()
        elif op.get("type")=="config_new" and req_id:
            if req_id in self.pending:
                r={"ok":True,"members":sorted(self.members)}
                self.dedup[req_id]=_deep(r)
                self.pending_responses.append((req_id,_deep(r))); del self.pending[req_id]
            if self.pending_cnew and self.pending_cnew.get("index")==self.last_applied:
                self.pending_cnew=None
            if self.node_id not in self.members and self.role=="leader":
                self._step_down_preserve()
        elif op.get("type")=="config_joint":
            pass
    def _step_down_preserve(self):
        # fail pending except already completed
        self.role="follower"; self.leader_id=None
        self._fail_pending()
        self._persist()
    def _fail_pending(self):
        for rid in list(self.pending.keys()):
            self.pending_responses.append((rid,{"ok":False,"error":"not_leader","leader_hint":self.leader_id}))
        self.pending.clear()
        for rid in list(self.read_pending.keys()):
            self.pending_responses.append((rid,{"ok":False,"error":"not_leader","leader_hint":self.leader_id}))
        self.read_pending.clear()
        self.transfer=None
    def _become_follower(self,term=None,leader=None):
        changed=False
        if term is not None and term>self.current_term:
            self.current_term=term; self.voted_for=None; changed=True
        if self.role!="follower" or changed:
            was_leader=self.role=="leader"
            # successful transfer: new leader is target
            if was_leader and self.transfer and leader==self.transfer.get("target"):
                self._await_transfer={"req_id":self.transfer["req_id"],"target":leader}
                self.role="follower"; self.leader_id=leader; self.transfer=None
                for r2 in list(self.pending.keys()):
                    if r2!=self._await_transfer["req_id"]:
                        self.pending_responses.append((r2,{"ok":False,"error":"not_leader","leader_hint":leader}))
                        del self.pending[r2]
                self.read_pending.clear()
                if changed: self._persist()
                return
            self.role="follower"
            if leader is not None: self.leader_id=leader
            if was_leader:
                self._fail_pending()
            self.transfer=None
            if changed: self._persist()
    # append helper
    def _append_entry(self,op,req_id=None):
        entry={"term":self.current_term,"op":_deep(op),"req_id":req_id}
        self.log.append(entry)
        if self.role=="leader": self.match_index[self.node_id]=self._last_log_index()
        self._persist()
        return self._last_log_index()
    def _send_ae_to(self,peer,now):
        nxt=self.next_index.get(peer,self._last_log_index()+1)
        if nxt<=self.snapshot_index:
            return self._send_snapshot(peer)
        prev=nxt-1
        entries=[]
        if nxt<=self._last_log_index():
            for idx in range(nxt,self._last_log_index()+1):
                e=self._entry_at(idx)
                if e: entries.append(_deep(e))
        payload={"term":self.current_term,"leader_id":self.node_id,"prev_index":prev,"prev_term":self._term_at(prev),"entries":entries,"commit_index":self.commit_index}
        return [Message(self.node_id,peer,"AppendEntries",payload)]
    def _send_snapshot(self,peer):
        data=self.snapshot_data or self._make_snapshot_data()
        payload={"term":self.current_term,"leader_id":self.node_id,"snapshot_index":self.snapshot_index,"snapshot_term":self.snapshot_term,"data":_deep(data)}
        return [Message(self.node_id,peer,"InstallSnapshot",payload)]
    def _broadcast_ae(self,now):
        out=[]
        for p in self._peer_set():
            out+=self._send_ae_to(p,now)
        return out
    def _advance_commit(self):
        if self.role!="leader": return
        # find largest N
        for N in range(self._last_log_index(), self.commit_index, -1):
            if self._term_at(N)!=self.current_term: continue
            if self._match_quorum(N):
                self.commit_index=N
                if self._term_at(N)==self.current_term: self.committed_current_term=True
                break
        # apply
        if self.last_applied<self.commit_index:
            self._apply_up_to_commit()
            self._persist()
        # joint commit -> append C_new
        if self.pending_joint and self.commit_index>=self.pending_joint["joint_index"] and not (self.log and self.log[-1]["op"].get("type")=="config_new"):
            # append C_new
            new=sorted(self.pending_joint["new"])
            idx=self._append_entry({"type":"config_new","members":new}, self.pending_joint["req_id"])
            self.pending_cnew={"index":idx,"req_id":self.pending_joint["req_id"],"new":new}
            # pending_joint cleared, in_joint should become False? Spec: in_joint True before C_new appended. After append, set False and members? Keep members as new for quorum (quorum uses in_joint). Set in_joint False, members=new? But _after_apply for C_new sets members. For quorum, set members now.
            self.in_joint=False; self.joint_old=None; self.joint_new=None; self.members=new
            self.pending_joint=None
            self._persist()
            self._broadcast_ae(0)  # not returned; next heartbeat will send, but try immediate via on_tick? We'll return via flag: caller handles? Simplification: replication on next tick (10ms) fine.
    # elections
    def _start_prevote(self,now):
        self.prevote_votes={self.node_id}
        self._reset_election(now)
        out=[]
        for p in self._peer_set():
            out.append(Message(self.node_id,p,"PreVote",{"term":self.current_term+1,"last_log_index":self._last_log_index(),"last_log_term":self._last_log_term(),"candidate":self.node_id}))
        return out
    def _start_election(self,now):
        self.current_term+=1; self.voted_for=self.node_id; self.role="candidate"; self.leader_id=None
        self.votes={self.node_id}; self._reset_election(now)
        self._persist()
        out=[]
        for p in self._peer_set():
            out.append(Message(self.node_id,p,"RequestVote",{"term":self.current_term,"last_log_index":self._last_log_index(),"last_log_term":self._last_log_term(),"candidate":self.node_id,"force":False}))
        return out
    def _become_leader(self,now):
        self.role="leader"; self.leader_id=self.node_id; self.committed_current_term=False
        for p in self._peer_set():
            self.next_index[p]=self._last_log_index()+1; self.match_index[p]=0
        self.match_index[self.node_id]=self._last_log_index()
        # arm lease deadlines
        for lid,lease in self.leases.items():
            self.lease_deadlines[lid]=now+lease["ttl_ms"]
        self._last_heartbeat=now
        # noop
        self._append_entry({"type":"noop"})
        out=self._broadcast_ae(now)
        return out
    # main api
    def on_tick(self,now):
        self._init_timers(now)
        out=[]
        if self.role=="leader":
            # lease expiry check
            expired=[]
            for lid,dl in list(self.lease_deadlines.items()):
                if lid in self.leases and now>=dl:
                    expired.append(lid)
            for lid in expired:
                # only if still live
                if lid in self.leases:
                    self._append_entry({"type":"lease_expire","lease_id":lid})
                    del self.lease_deadlines[lid]
                    out+=self._broadcast_ae(now)
            if now-self._last_heartbeat>=50:
                self._last_heartbeat=now
                out+=self._broadcast_ae(now)
            # transfer handling
            if self.transfer:
                if now>=self.transfer["deadline"]:
                    rid=self.transfer["req_id"]
                    self.transfer=None
                    self.pending_responses.append((rid,{"ok":False,"error":"transfer_timeout"}))
                elif not self.transfer["sent"]:
                    tgt=self.transfer["target"]
                    if self.match_index.get(tgt,0)>=self._last_log_index():
                        self.transfer["sent"]=True
                        out.append(Message(self.node_id,tgt,"TimeoutNow",{"term":self.current_term,"leader_id":self.node_id}))
            # advance commit check (match may have advanced via messages, but also check)
            self._advance_commit()
            # read pending timeouts
            for rid in list(self.read_pending.keys()):
                if now>self.read_pending[rid]["deadline"]:
                    self.pending_responses.append((rid,{"ok":False,"error":"not_leader","leader_hint":self.leader_id}))
                    del self.read_pending[rid]
            # check read completions
            for rid,info in list(self.read_pending.items()):
                if self._has_quorum(info["acks"]) and self.last_applied>=info["read_index"]:
                    key=info["key"]
                    self.pending_responses.append((rid,self._get_resp(key)))
                    del self.read_pending[rid]
        else:
            if now>=self._election_deadline:
                # if candidate, start prevote again (don't increment term repeatedly? prevote first)
                out+=self._start_prevote(now)
        return out
    def on_message(self,now,msg):
        self._init_timers(now)
        kind=msg.kind; p=msg.payload
        out=[]
        if kind=="PreVote":
            nxt=p.get("term",0)
            grant=False
            if nxt>self.current_term and self.role!="leader" and now-self._last_contact>=150 and self._up_to_date(p.get("last_log_term",0),p.get("last_log_index",0)):
                grant=True
            # if joint, voter single vote only
            out.append(Message(self.node_id,msg.src,"PreVoteResp",{"term":self.current_term,"vote_granted":grant,"voter":self.node_id,"next_term":nxt}))
            return out
        if kind=="PreVoteResp":
            if p.get("vote_granted") and self.role!="leader":
                # only count if next_term matches current+1
                if p.get("next_term")==self.current_term+1:
                    self.prevote_votes.add(p.get("voter",msg.src))
                    if self._has_quorum(self.prevote_votes):
                        out+=self._start_election(now)
            return out
        if kind=="RequestVote":
            term=p.get("term",0)
            if term<self.current_term:
                out.append(Message(self.node_id,msg.src,"RequestVoteResp",{"term":self.current_term,"vote_granted":False,"voter":self.node_id}))
                return out
            if term>self.current_term:
                # successful transfer if candidate is transfer target
                if self.role=="leader" and self.transfer and p.get("candidate")==self.transfer.get("target"):
                    self._await_transfer={"req_id":self.transfer["req_id"],"target":p.get("candidate")}
                    self.role="follower"; self.current_term=term; self.voted_for=None; self.leader_id=p.get("candidate")
                    self.transfer=None
                    for r2 in list(self.pending.keys()):
                        if r2!=self._await_transfer["req_id"]:
                            self.pending_responses.append((r2,{"ok":False,"error":"not_leader","leader_hint":self.leader_id}))
                            del self.pending[r2]
                    self.read_pending.clear()
                    self._persist()
                else:
                    self._become_follower(term=term)
                    self._persist()
            force=p.get("force",False)
            grant=False
            if force or (now-self._last_contact>=150 or self.role!="leader"):
                # force bypasses leader contact; non-force requires? If leader contact recent, spec says grants require no fresh leader contact within min timeout - apply for non-force too but leader role check above.
                if force or now-self._last_contact>=150:
                    if self.voted_for is None or self.voted_for==p.get("candidate"):
                        if self._up_to_date(p.get("last_log_term",0),p.get("last_log_index",0)):
                            grant=True
            if grant:
                self.voted_for=p.get("candidate"); self._persist()
            out.append(Message(self.node_id,msg.src,"RequestVoteResp",{"term":self.current_term,"vote_granted":grant,"voter":self.node_id}))
            return out
        if kind=="RequestVoteResp":
            if p.get("vote_granted") and self.role=="candidate" and p.get("term",0)==self.current_term:
                self.votes.add(p.get("voter",msg.src))
                if self._has_quorum(self.votes):
                    out+=self._become_leader(now)
            return out
        if kind=="TimeoutNow":
            if p.get("term",0)>=self.current_term:
                # force election
                self.current_term+=1; self.voted_for=self.node_id; self.role="candidate"; self.leader_id=None
                self.votes={self.node_id}; self._reset_election(now); self._persist()
                for peer in self._peer_set():
                    out.append(Message(self.node_id,peer,"RequestVote",{"term":self.current_term,"last_log_index":self._last_log_index(),"last_log_term":self._last_log_term(),"candidate":self.node_id,"force":True}))
            return out
        if kind=="AppendEntries":
            if p.get("term",0)<self.current_term:
                out.append(Message(self.node_id,msg.src,"AppendEntriesResp",{"term":self.current_term,"success":False,"match_index":self._last_log_index()}))
                return out
            if p.get("term",0)>self.current_term:
                self._become_follower(term=p["term"],leader=msg.src)
            else:
                # same term: become follower if leader
                if self.role!="follower":
                    # step down (transfer success check)
                    if self.transfer and self.role=="leader":
                        pass
                    self._become_follower(leader=msg.src)
                self.leader_id=msg.src
            if self._await_transfer and msg.src==self._await_transfer.get("target"):
                rid=self._await_transfer["req_id"]; self._await_transfer=None
                self.pending.pop(rid,None)
                self.pending_responses.append((rid,{"ok":True,"new_leader":msg.src}))
            self._reset_election(now)
            # _become_follower cleared transfer; check before? handled below via flag: if previous transfer, we lost. Accept: transfer pending response generated in client? Simpler: if we had transfer, _fail_pending cleared it without response. To preserve, intercept above not possible. We'll set leader and if transfer was present, caller lost. Mitigate: in _become_follower, if transfer and new leader is target, complete success. Patch _become_follower logic inline: check transfer before calling.
            # Actually _become_follower already called; transfer cleared. Acceptable fallback: leader will timeout? Tests may rely on success response. Implement detection before next AE? Hmm.
            prev=p.get("prev_index",0); prev_term=p.get("prev_term",0)
            entries=p.get("entries",[])
            changed=False
            if prev>0:
                if prev<=self.snapshot_index:
                    if prev_term!=self.snapshot_term and prev==self.snapshot_index:
                        out.append(Message(self.node_id,msg.src,"AppendEntriesResp",{"term":self.current_term,"success":False,"match_index":self._last_log_index()})); return out
                elif self._term_at(prev)!=prev_term or prev>self._last_log_index():
                    out.append(Message(self.node_id,msg.src,"AppendEntriesResp",{"term":self.current_term,"success":False,"match_index":self._last_log_index()})); return out
            # process entries
            for i,e in enumerate(entries):
                idx=prev+1+i
                if idx<=self.snapshot_index: continue
                existing=self._entry_at(idx)
                if existing and existing["term"]!=e["term"]:
                    # truncate from idx
                    self.log=self.log[:idx-self.snapshot_index-1]
                    changed=True
                    # clear pending configs if truncated? leader only
                if not existing or existing["term"]!=e["term"]:
                    # append (if existing same term skip)
                    if not existing:
                        self.log.append(_deep(e)); changed=True
                    else:
                        # replace truncated already
                        self.log.append(_deep(e)); changed=True
                # if existing same term, do nothing
            if changed: self._persist()
            if p.get("commit_index",0)>self.commit_index:
                new_commit=min(p["commit_index"], self._last_log_index())
                if new_commit>self.commit_index:
                    self.commit_index=new_commit
                    if self.last_applied<self.commit_index:
                        self._apply_up_to_commit()
                    self._persist()
            resp_payload={"term":self.current_term,"success":True,"match_index":self._last_log_index()}
            # persist before RPC if changed or commit advanced (already persisted)
            out.append(Message(self.node_id,msg.src,"AppendEntriesResp",resp_payload))
            return out
        if kind=="AppendEntriesResp":
            if self.role!="leader": return out
            if p.get("term",0)>self.current_term:
                self._become_follower(term=p["term"]); return out
            if p.get("success"):
                self.match_index[msg.src]=p.get("match_index",0)
                self.next_index[msg.src]=self.match_index[msg.src]+1
                # read acks
                for rid,info in list(self.read_pending.items()):
                    info["acks"].add(msg.src)
                    if self._has_quorum(info["acks"]) and self.last_applied>=info["read_index"]:
                        self.pending_responses.append((rid,self._get_resp(info["key"])))
                        del self.read_pending[rid]
                # advance commit may append C_new etc
                before_last=self._last_log_index()
                self._advance_commit()
                if self._last_log_index()!=before_last:
                    # need broadcast C_new immediately
                    out+=self._broadcast_ae(now)
                else:
                    # also broadcast occasionally? heartbeat will
                    pass
            else:
                self.next_index[msg.src]=max(self.snapshot_index+1, self.next_index.get(msg.src, self._last_log_index()+1)-1)
                out+=self._send_ae_to(msg.src,now)
            return out
        if kind=="InstallSnapshot":
            if p.get("term",0)<self.current_term:
                out.append(Message(self.node_id,msg.src,"InstallSnapshotResp",{"term":self.current_term,"success":False}))
                return out
            if p.get("term",0)>self.current_term:
                self._become_follower(term=p["term"],leader=msg.src)
            else:
                if self.role!="follower": self._become_follower(leader=msg.src)
                self.leader_id=msg.src
            self._reset_election(now)
            snap_idx=p.get("snapshot_index",0); snap_term=p.get("snapshot_term",0)
            if snap_idx<=self.commit_index and snap_idx<=self.last_applied:
                out.append(Message(self.node_id,msg.src,"InstallSnapshotResp",{"term":self.current_term,"success":True}))
                return out
            data=p.get("data",{})
            # preserve log suffix if entry at snap_idx matches term
            suffix=[]
            if snap_idx<self._last_log_index() and self._term_at(snap_idx)==snap_term:
                suffix=self.log[snap_idx-self.snapshot_index:] if snap_idx>=self.snapshot_index else self.log
                # recompute: entries after snap_idx
                suffix=self.log[(snap_idx-self.snapshot_index):] if snap_idx>=self.snapshot_index else []
            self.snapshot_index=snap_idx; self.snapshot_term=snap_term
            self.snapshot_data=_deep(data)
            self.kv=_deep(data.get("kv",{})); self.revision=data.get("revision",0)
            self.leases={}
            for k,v in data.get("leases",{}).items():
                self.leases[k]={"ttl_ms":v["ttl_ms"],"keys":set(v.get("keys",[]))}
            self.dedup=_deep(data.get("dedup",{}))
            self.members=sorted(data.get("members",self.members))
            self.joint_old=data.get("joint_old"); self.joint_new=data.get("joint_new"); self.in_joint=bool(data.get("in_joint",False))
            self.log=suffix
            self.commit_index=snap_idx; self.last_applied=snap_idx
            self._persist()
            out.append(Message(self.node_id,msg.src,"InstallSnapshotResp",{"term":self.current_term,"success":True}))
            return out
        if kind=="InstallSnapshotResp":
            if self.role=="leader" and p.get("success"):
                self.match_index[msg.src]=self.snapshot_index; self.next_index[msg.src]=self.snapshot_index+1
                out+=self._send_ae_to(msg.src,now)
            return out
        return out
    def client_request(self,now,req_id,op):
        self._init_timers(now)
        if self.role!="leader":
            return ({"ok":False,"error":"not_leader","leader_hint":self.leader_id},[])
        # dedup
        if req_id in self.dedup:
            return (_deep(self.dedup[req_id]),[])
        t=op.get("type")
        # transfer pause
        if self.transfer and t in ("put","delete","cas","txn","lease_grant","lease_keepalive","lease_revoke","config_add","config_remove","config_set"):
            return ({"ok":False,"error":"transfer_in_progress"},[])
        if t=="get":
            # ReadIndex
            if not self.committed_current_term:
                # append noop barrier
                idx=self._append_entry({"type":"noop"})
                # still start read with read_index = commit_index (will advance after commit)
                # Use read_index = commit_index, but need committed_current_term after noop commits. Simplify: wait for commit via read_pending checking committed? Use read_index = commit_index and require committed_current_term in completion check below in on_tick? Our on_tick checks only quorum+applied. If commit not yet in current term, applied may be old. So set read_index to idx (noop index) to force wait until applied.
                read_idx=idx
            else:
                read_idx=self.commit_index
            # send heartbeats
            self.read_pending[req_id]={"read_index":read_idx,"acks":{self.node_id},"deadline":now+2000,"key":op["key"]}
            # if single node quorum, complete immediately next tick; check now
            if self._has_quorum({self.node_id}) and self.last_applied>=read_idx:
                del self.read_pending[req_id]
                return (self._get_resp(op["key"]),[])
            out=self._broadcast_ae(now)
            return (None,out)
        if t=="transfer_leader":
            target=op.get("target")
            if target==self.node_id or target not in self._quorum_sets()[0] and not (self.in_joint and target in (self.joint_old or []) or target in (self.joint_new or [])) and target not in self.members:
                # check membership union
                union=set(self.members)
                if self.in_joint: union|=set(self.joint_old or []); union|=set(self.joint_new or [])
                if target not in union:
                    return ({"ok":False,"error":"invalid_target"},[])
            if self.transfer:
                return ({"ok":False,"error":"transfer_in_progress"},[])
            self.transfer={"target":target,"deadline":now+700,"sent":False,"req_id":req_id}
            self.pending[req_id]={"index":None,"kind":"transfer","op":op}
            # Actually transfer completion via _become_follower detection lost; instead on_tick after TimeoutNow, if target becomes leader we won't know. Poll via checking debug? Alternative: when we step down due AE from target, _fail_pending will fail it. To preserve success, patch _become_follower handling in AppendEntries above not done. We'll handle in on_tick: if transfer sent and target leader? can't query. So rely on TimeoutNow handler? We'll add check in AppendEntries before become_follower in future patch - for now return pending and let timeout? Might fail tests.
            out=self._broadcast_ae(now)
            return (None,out)
        # mutating ops - prechecks
        if t=="config_set":
            new=op.get("members",[])
            if not new: return ({"ok":False,"error":"cannot_remove_last"},[])
            if self.pending_single or self.in_joint or self.pending_joint or self.pending_cnew:
                return ({"ok":False,"error":"config_in_progress"},[])
            # check uncommitted config in log
            for idx in range(self.commit_index+1,self._last_log_index()+1):
                e=self._entry_at(idx)
                if e and e["op"].get("type") in ("config_joint","config_new","config_single"):
                    return ({"ok":False,"error":"config_in_progress"},[])
            if not self.committed_current_term:
                return ({"ok":False,"error":"config_in_progress"},[])
            old=sorted(set(self.members) | (set(self.joint_old or []) if self.in_joint else set()))
            # old should be current committed members (if not joint)
            old=sorted(self.members)
            idx=self._append_entry({"type":"config_joint","old":old,"new":sorted(new)},req_id)
            self.in_joint=True; self.joint_old=old; self.joint_new=sorted(new)
            self.pending_joint={"joint_index":idx,"req_id":req_id,"new":sorted(new)}
            self.pending[req_id]={"index":idx,"kind":"config_set","op":op}
            self._persist()
            return (None,self._broadcast_ae(now))
        if t in ("config_add","config_remove"):
            nid=op.get("node_id")
            if t=="config_remove" and len(self.members)<=1: return ({"ok":False,"error":"cannot_remove_last"},[])
            if self.pending_single or self.in_joint or self.pending_joint or self.pending_cnew:
                return ({"ok":False,"error":"config_in_progress"},[])
            for idx in range(self.commit_index+1,self._last_log_index()+1):
                e=self._entry_at(idx)
                if e and e["op"].get("type") in ("config_joint","config_new","config_single"):
                    return ({"ok":False,"error":"config_in_progress"},[])
            new=sorted(set(self.members))
            if t=="config_add": new=sorted(set(new)|{nid})
            else:
                if nid not in self.members: new=sorted(self.members)
                else: new=sorted(set(self.members)-{nid})
            if not new: return ({"ok":False,"error":"cannot_remove_last"},[])
            idx=self._append_entry({"type":"config_single","members":new,"orig":t,"node_id":nid},req_id)
            self.pending_single={"index":idx,"members":new,"req_id":req_id}
            self.pending[req_id]={"index":idx,"kind":t,"op":op}
            return (None,self._broadcast_ae(now))
        if t=="lease_grant":
            if not isinstance(op.get("ttl_ms"),int) or isinstance(op.get("ttl_ms"),bool) or op.get("ttl_ms")<=0:
                return ({"ok":False,"error":"invalid_ttl"},[])
            if op["lease_id"] in self.leases:
                return ({"ok":False,"error":"lease_exists"},[])
            # pending grant check
            for idx in range(self.last_applied+1,self._last_log_index()+1):
                e=self._entry_at(idx)
                if e and e["op"].get("type")=="lease_grant" and e["op"].get("lease_id")==op["lease_id"]:
                    return ({"ok":False,"error":"lease_exists"},[])
            idx=self._append_entry({"type":"lease_grant","lease_id":op["lease_id"],"ttl_ms":op["ttl_ms"]},req_id)
            self.lease_deadlines[op["lease_id"]]=now+op["ttl_ms"]
            self.pending[req_id]={"index":idx,"kind":t,"op":op}
            return (None,self._broadcast_ae(now))
        if t=="lease_keepalive":
            if op.get("lease_id") not in self.leases:
                # check pending grant? if pending unapplied, allow append? treat as not found per applied state
                return ({"ok":False,"error":"lease_not_found"},[])
            idx=self._append_entry({"type":"lease_keepalive","lease_id":op["lease_id"]},req_id)
            self.lease_deadlines[op["lease_id"]]=now+self.leases[op["lease_id"]]["ttl_ms"]
            self.pending[req_id]={"index":idx,"kind":t,"op":op}
            return (None,self._broadcast_ae(now))
        if t in ("put","delete","cas","txn","lease_revoke"):
            idx=self._append_entry(op,req_id)
            self.pending[req_id]={"index":idx,"kind":t,"op":op}
            return (None,self._broadcast_ae(now))
        return ({"ok":False,"error":"unknown_op"},[])
    def poll_responses(self):
        out=self.pending_responses; self.pending_responses=[]; return out
    def debug_state(self):
        members=sorted(set(self.members) | (set(self.joint_old or []) if self.in_joint else set()) | (set(self.joint_new or []) if self.in_joint else set())) if self.in_joint else sorted(self.members)
        return {"node_id":self.node_id,"role":self.role,"current_term":self.current_term,"voted_for":self.voted_for,"commit_index":self.commit_index,"last_applied":self.last_applied,"last_log_index":self._last_log_index(),"last_log_term":self._last_log_term(),"snapshot_index":self.snapshot_index,"snapshot_term":self.snapshot_term,"log_length":len(self.log),"members":members,"in_joint":self.in_joint,"leader_id":self.leader_id}
