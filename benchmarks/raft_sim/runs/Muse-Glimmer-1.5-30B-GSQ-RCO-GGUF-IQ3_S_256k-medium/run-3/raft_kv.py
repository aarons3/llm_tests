from __future__ import annotations
import copy, random
from typing import Any
from sim import DiskStorage, Message

def _strict_eq(a,b):
    if type(a)!=type(b): return False
    return a==b

class RaftKVNode:
    def __init__(self, node_id, cluster_members, storage, rng, snapshot_threshold=50):
        self.node_id=node_id; self.storage=storage; self.rng=rng
        self.snapshot_threshold=snapshot_threshold
        self._init_flag=False
        self.role="follower"; self.current_term=0; self.voted_for=None; self.leader_id=None
        self.log=[]  # entries after snapshot_index, each dict term, kind, data...
        self.snapshot_index=0; self.snapshot_term=0
        self.commit_index=0; self.last_applied=0
        self._snapshot_state=self._empty_state(list(cluster_members))
        self._state=self._empty_state(list(cluster_members))
        self._config={"mode":"single","members":sorted(set(cluster_members))}
        self.election_timeout=self.rng.randint(150,300)
        self.last_tick=None; self.election_deadline=None; self.last_leader_contact=None
        self.last_heartbeat=0
        self.next_index={}; self.match_index={}
        self.votes=set()
        self.pending={}  # req_id -> dict info (entry index/kind/op)
        self.pending_config={} # req_id -> {old,new, joint_index, final_index}
        self._responses=[]  # list (req_id, resp)
        self._lease_deadlines={}  # lease_id -> deadline local ms
        self._expiring=set()
        self.transfer=None  # {target, deadline, timeoutnow_sent, req_id}
        self._pv_votes={}  # term -> set? for pre-vote candidate tracking: pv_term, pv_votes
        self._pv_term=None; self._pv_votes=set()
        self._load()
    def _empty_state(self, members):
        return {"kv":{},"revision":0,"leases":{},"dedup":{},"members":sorted(set(members)),"joint_old":None}
    def _load(self):
        try: data=self.storage.read()
        except Exception: data=None
        if not data: return
        try:
            self.current_term=data.get("current_term",0); self.voted_for=data.get("voted_for")
            self.log=data.get("log",[]); self.snapshot_index=data.get("snapshot_index",0); self.snapshot_term=data.get("snapshot_term",0)
            self.commit_index=data.get("commit_index",0); self.last_applied=data.get("last_applied",0)
            ss=data.get("snapshot_state"); 
            if ss: self._snapshot_state=self._normalize_state(ss)
            st=data.get("applied_state")
            if st: self._state=self._normalize_state(st)
            else: self._state=copy.deepcopy(self._snapshot_state)
            self._recompute_config()
        except Exception:
            pass
    def _normalize_state(self,s):
        out={"kv":copy.deepcopy(s.get("kv",{})),"revision":int(s.get("revision",0)),"leases":{},"dedup":copy.deepcopy(s.get("dedup",{})),"members":sorted(s.get("members",[self.node_id])),"joint_old":s.get("joint_old")}
        for k,v in s.get("leases",{}).items():
            out["leases"][k]={"ttl_ms":int(v.get("ttl_ms",0)),"keys":sorted(v.get("keys",[]))}
        return out
    def _persist(self):
        try:
            self.storage.write({"current_term":self.current_term,"voted_for":self.voted_for,"log":copy.deepcopy(self.log),"snapshot_index":self.snapshot_index,"snapshot_term":self.snapshot_term,"commit_index":self.commit_index,"last_applied":self.last_applied,"snapshot_state":copy.deepcopy(self._snapshot_state),"applied_state":copy.deepcopy(self._state)})
        except Exception: pass
    # config helpers
    def _recompute_config(self):
        base=self._snapshot_state
        if base.get("joint_old") is not None:
            cfg={"mode":"joint","old":sorted(base["joint_old"]),"new":sorted(base["members"])}
        else:
            cfg={"mode":"single","members":sorted(base["members"])}
        for e in self.log:
            if e.get("kind")=="config_joint":
                cfg={"mode":"joint","old":sorted(e["data"]["old"]),"new":sorted(e["data"]["new"])}
            elif e.get("kind")=="config_final":
                cfg={"mode":"single","members":sorted(e["data"]["members"])}
        self._config=cfg
    def _config_at_prefix(self, upto_index):
        # compute config using snapshot + log entries with index <= upto_index
        base=self._snapshot_state
        if base.get("joint_old") is not None: cfg={"mode":"joint","old":sorted(base["joint_old"]),"new":sorted(base["members"])}
        else: cfg={"mode":"single","members":sorted(base["members"])}
        for i,e in enumerate(self.log):
            idx=self.snapshot_index+i+1
            if idx>upto_index: break
            if e.get("kind")=="config_joint": cfg={"mode":"joint","old":sorted(e["data"]["old"]),"new":sorted(e["data"]["new"])}
            elif e.get("kind")=="config_final": cfg={"mode":"single","members":sorted(e["data"]["members"])}
        return cfg
    def effective_members(self):
        if self._config.get("mode")=="joint": return sorted(set(self._config["old"])|set(self._config["new"]))
        return sorted(self._config.get("members",[]))
    def in_joint(self): return self._config.get("mode")=="joint"
    def _quorum(self, matched_set):
        # matched_set: set of node ids considered matched (including self if applicable)
        if self._config.get("mode")=="joint":
            return len(matched_set & set(self._config["old"])) > len(self._config["old"])//2 and len(matched_set & set(self._config["new"])) > len(self._config["new"])//2
        m=self._config.get("members",[])
        return len(matched_set & set(m)) > len(m)//2
    def _majority_single(self, members, s): return len(s & set(members)) > len(members)//2
    def _last_log_index(self): return self.snapshot_index+len(self.log)
    def _last_log_term(self): return self.log[-1]["term"] if self.log else self.snapshot_term
    def _term_at(self, idx):
        if idx==0: return 0
        if idx==self.snapshot_index: return self.snapshot_term
        if idx<self.snapshot_index: return None
        if idx>self._last_log_index(): return None
        return self.log[idx-self.snapshot_index-1]["term"]
    def _entry_at(self, idx):
        if idx<=self.snapshot_index or idx>self._last_log_index(): return None
        return self.log[idx-self.snapshot_index-1]
    def _init(self, now):
        if self._init_flag: return
        self._init_flag=True; self.last_tick=now; self.election_deadline=now+self.election_timeout; self.last_leader_contact=now
        if self.role=="leader": self.last_heartbeat=now
        # arm leases if leader (unlikely after restart)
        if self.role=="leader": self._arm_all_leases(now)
    def _reset_election(self, now):
        self.election_timeout=self.rng.randint(150,300); self.election_deadline=now+self.election_timeout
    def _arm_all_leases(self, now):
        for lid,ld in self._state["leases"].items(): self._lease_deadlines[lid]=now+ld["ttl_ms"]
    def _step_down(self, now, new_term=None):
        was_leader=(self.role=="leader")
        if new_term is not None and new_term>self.current_term: self.current_term=new_term; self.voted_for=None
        if was_leader and self.role=="leader":
            # fail pending (transfer/config self-exclusion handled by caller flags before calling? handled in stepdown caller)
            self._fail_pending(now, keep_transfer=True)
        self.role="follower"; self.votes=set(); self._pv_votes=set()
        self._reset_election(now)
    def _fail_pending(self, now, keep_transfer=False):
        # fail all pending except those already completed; transfer success handled separately
        for req_id, info in list(self.pending.items()):
            if info.get("kind")=="transfer" and keep_transfer: continue
            if req_id in self._state.get("dedup",{}): continue
            self._responses.append((req_id, {"ok":False,"error":"not_leader","leader_hint":self.leader_id}))
        self.pending.clear()
        # pending_config failures: if not completed, fail unless leader self-exclusion success already queued
        for req_id in list(self.pending_config.keys()):
            if req_id not in self._state.get("dedup",{}):
                # avoid duplicate if already queued
                if not any(r==req_id for r,_ in self._responses):
                    self._responses.append((req_id, {"ok":False,"error":"not_leader","leader_hint":self.leader_id}))
        self.pending_config.clear()
    def _become_leader(self, now):
        self.role="leader"; self.leader_id=self.node_id
        self.match_index={self.node_id:self._last_log_index()}; self.next_index={}
        for m in self.effective_members():
            if m!=self.node_id: self.next_index[m]=self._last_log_index()+1
        self.last_heartbeat=now; self._arm_all_leases(now); self._expiring=set()
        return self._send_all_ae(now)
    def _send_ae(self, peer, now):
        if peer==self.node_id: return []
        ni=self.next_index.get(peer, self._last_log_index()+1)
        if ni<=self.snapshot_index:
            return [Message(self.node_id,peer,"InstallSnapshot",{"term":self.current_term,"snapshot_index":self.snapshot_index,"snapshot_term":self.snapshot_term,"snapshot_state":copy.deepcopy(self._snapshot_state)})]
        prev_index=ni-1; prev_term=self._term_at(prev_index) if prev_index>0 else 0
        if prev_term is None: prev_term=0
        entries=[]
        for idx in range(ni, self._last_log_index()+1):
            entries.append(copy.deepcopy(self._entry_at(idx)))
        return [Message(self.node_id,peer,"AppendEntries",{"term":self.current_term,"prev_index":prev_index,"prev_term":prev_term,"entries":entries,"leader_commit":self.commit_index})]
    def _send_all_ae(self, now):
        out=[]
        for peer in self.effective_members():
            if peer!=self.node_id: out+=self._send_ae(peer,now)
        return out
    def _append_entry(self, kind, data, req_id=None):
        e={"term":self.current_term,"kind":kind,"data":copy.deepcopy(data)}
        if req_id: e["req_id"]=req_id
        self.log.append(e); self._recompute_config(); self._persist()
        return self._last_log_index()
    def _advance_commit(self, now):
        # only current term entries
        for n in range(self._last_log_index(), self.commit_index, -1):
            if self._term_at(n)!=self.current_term: continue
            matched=set()
            if self._last_log_index()>=n: matched.add(self.node_id)
            for peer,mi in self.match_index.items():
                if mi>=n: matched.add(peer)
            if self._quorum(matched):
                if n>self.commit_index: self.commit_index=n; self._persist(); self._apply(); self._maybe_snapshot()
                break
    def _maybe_snapshot(self):
        if self.last_applied-self.snapshot_index>=self.snapshot_threshold:
            idx=self.last_applied; term=self._term_at(idx) or self.snapshot_term
            cfg=self._config_at_prefix(idx)
            snap={"kv":copy.deepcopy(self._state["kv"]),"revision":self._state["revision"],"leases":copy.deepcopy(self._state["leases"]),"dedup":copy.deepcopy(self._state["dedup"]),"members":sorted(cfg.get("new",cfg.get("members",[]))),"joint_old":sorted(cfg["old"]) if cfg.get("mode")=="joint" else None}
            self._snapshot_state=snap
            # trim log entries <= idx
            self.log=[e for i,e in enumerate(self.log) if self.snapshot_index+i+1>idx]
            self.snapshot_index=idx; self.snapshot_term=term
            self._recompute_config(); self._persist()
    # state machine
    def _detach_key(self,key):
        ent=self._state["kv"].get(key)
        if ent and ent.get("lease_id"):
            lid=ent["lease_id"]
            if lid in self._state["leases"]: self._state["leases"][lid]["keys"]=[k for k in self._state["leases"][lid]["keys"] if k!=key]
    def _put_internal(self,key,value,lease_id, bump_revision=True):
        # assume lease validated; returns mutated bool
        self._detach_key(key)
        prev=self._state["kv"].get(key)
        if bump_revision: self._state["revision"]+=1; rev=self._state["revision"]
        else: rev=self._state["revision"]  # caller sets
        version=(prev["version"]+1) if prev else 1
        self._state["kv"][key]={"value":copy.deepcopy(value),"mod_revision":rev,"version":version,"lease_id":lease_id}
        if lease_id and lease_id in self._state["leases"]:
            if key not in self._state["leases"][lease_id]["keys"]: self._state["leases"][lease_id]["keys"]=sorted(self._state["leases"][lease_id]["keys"]+[key])
        return True
    def _apply_entry(self, e):
        kind=e.get("kind"); data=e.get("data",{}); req_id=e.get("req_id")
        resp=None
        if kind=="noop": return
        if kind=="lease_expire":
            lid=data.get("lease_id")
            if lid in self._state["leases"]:
                keys=sorted(self._state["leases"][lid]["keys"])
                del self._state["leases"][lid]
                deleted=[]
                for k in keys:
                    if k in self._state["kv"]: del self._state["kv"][k]; deleted.append(k)
                if deleted: self._state["revision"]+=1
            return
        if kind=="config_joint":
            # config already in _config via log; nothing else
            return
        if kind=="config_final":
            return
        if kind=="data":
            op=data.get("op",{})
            resp=self._apply_op(op)
            if req_id and resp is not None:
                # dedup for mutating ops (not get)
                if op.get("type")!="get":
                    self._state["dedup"][req_id]=copy.deepcopy(resp)
                self._responses.append((req_id, copy.deepcopy(resp)))
            return
    def _apply_op(self, op):
        t=op.get("type")
        if t=="put":
            key=op["key"]; value=op.get("value"); lid=op.get("lease_id")
            if lid is not None and lid not in self._state["leases"]: return {"ok":False,"error":"lease_not_found"}
            self._put_internal(key,value,lid,True)
            ent=self._state["kv"][key]
            return {"ok":True,"value":copy.deepcopy(value),"revision":self._state["revision"],"mod_revision":ent["mod_revision"],"version":ent["version"]}
        if t=="delete":
            key=op["key"]; existed=key in self._state["kv"]
            if existed: self._detach_key(key); del self._state["kv"][key]; self._state["revision"]+=1
            return {"ok":True,"existed":existed}
        if t=="cas":
            key=op["key"]; prev_ent=self._state["kv"].get(key); prev=prev_ent["value"] if prev_ent else None
            if _strict_eq(prev, op.get("expected")):
                # cas uses put without lease change? preserve lease? spec doesn't say lease; detach? keep existing lease? Use put internal preserving lease_id
                lid=prev_ent.get("lease_id") if prev_ent else None
                self._put_internal(key, op.get("new"), lid, True)
                return {"ok":True,"swapped":True,"previous":copy.deepcopy(prev)}
            return {"ok":True,"swapped":False,"previous":copy.deepcopy(prev)}
        if t=="get":
            ent=self._state["kv"].get(op["key"])
            if ent: return {"ok":True,"found":True,"value":copy.deepcopy(ent["value"]),"revision":self._state["revision"],"mod_revision":ent["mod_revision"],"version":ent["version"]}
            return {"ok":True,"found":False,"value":None,"revision":self._state["revision"],"mod_revision":0,"version":0}
        if t=="txn": return self._apply_txn(op)
        if t=="lease_grant":
            lid=op["lease_id"]
            if lid in self._state["leases"]: return {"ok":False,"error":"lease_exists"}
            self._state["leases"][lid]={"ttl_ms":int(op["ttl_ms"]),"keys":[]}
            if self.role=="leader": self._lease_deadlines[lid]=None  # armed in on_tick? use last_tick
            return {"ok":True,"lease_id":lid,"ttl_ms":int(op["ttl_ms"])}
        if t=="lease_revoke":
            lid=op["lease_id"]
            if lid not in self._state["leases"]: return {"ok":True,"revoked":False,"deleted_keys":[]}
            keys=sorted(self._state["leases"][lid]["keys"]); del self._state["leases"][lid]
            deleted=[]
            for k in keys:
                if k in self._state["kv"]: del self._state["kv"][k]; deleted.append(k)
            if deleted: self._state["revision"]+=1
            return {"ok":True,"revoked":True,"deleted_keys":sorted(deleted)}
        if t=="lease_keepalive":
            # replicated keepalive: no state change
            return {"ok":True,"lease_id":op.get("lease_id"),"ttl_ms":self._state["leases"].get(op.get("lease_id"),{}).get("ttl_ms")}
        return {"ok":False,"error":"unknown_op"}
    def _apply_txn(self, op):
        # evaluate compares
        def get_field(key, target):
            ent=self._state["kv"].get(key)
            if not ent:
                if target=="exists": return False
                if target=="version": return 0
                if target=="mod_revision": return 0
                return None
            if target=="exists": return True
            if target=="version": return ent["version"]
            if target=="mod_revision": return ent["mod_revision"]
            return ent.get("value")
        ok=True
        for c in op.get("compare",[]):
            cur=get_field(c["key"], c["target"]); cmpv=c.get("value"); oper=c.get("op")
            if oper in ("=","!="):
                res=_strict_eq(cur,cmpv)
                if oper=="!=": res=not res
            else:
                if cur is None or cmpv is None or isinstance(cur,bool) or isinstance(cmpv,bool): res=False
                else:
                    try:
                        if oper=="<": res=cur<cmpv
                        elif oper=="<=": res=cur<=cmpv
                        elif oper==">": res=cur>cmpv
                        else: res=cur>=cmpv
                    except Exception: res=False
            if not res: ok=False; break
        branch=op.get("success",[]) if ok else op.get("failure",[])
        # validate leases in puts
        for sub in branch:
            if sub.get("type")=="put" and sub.get("lease_id") is not None and sub["lease_id"] not in self._state["leases"]:
                return {"ok":False,"error":"lease_not_found"}
        responses=[]; mutated=False
        # lazy revision bump: first mutation increments once
        bumped=False
        def ensure_bump():
            nonlocal bumped
            if not bumped: self._state["revision"]+=1; bumped=True
        for sub in branch:
            st=sub.get("type")
            if st=="put":
                ensure_bump()
                # put internal but need mod_revision = current revision (already bumped)
                # temporarily use _put_internal with bump=False but version calc uses state revision
                self._detach_key(sub["key"])
                prev=self._state["kv"].get(sub["key"]); version=(prev["version"]+1) if prev else 1
                lid=sub.get("lease_id")
                self._state["kv"][sub["key"]]={"value":copy.deepcopy(sub.get("value")),"mod_revision":self._state["revision"],"version":version,"lease_id":lid}
                if lid and lid in self._state["leases"] and sub["key"] not in self._state["leases"][lid]["keys"]: self._state["leases"][lid]["keys"]=sorted(self._state["leases"][lid]["keys"]+[sub["key"]])
                responses.append({"ok":True,"value":copy.deepcopy(sub.get("value")),"revision":self._state["revision"],"mod_revision":self._state["revision"],"version":version})
            elif st=="delete":
                if sub["key"] in self._state["kv"]:
                    ensure_bump(); self._detach_key(sub["key"]); del self._state["kv"][sub["key"]]
                    responses.append({"ok":True,"existed":True})
                else: responses.append({"ok":True,"existed":False})
            elif st=="get":
                ent=self._state["kv"].get(sub["key"])
                if ent: responses.append({"ok":True,"found":True,"value":copy.deepcopy(ent["value"]),"revision":self._state["revision"],"mod_revision":ent["mod_revision"],"version":ent["version"]})
                else: responses.append({"ok":True,"found":False,"value":None,"revision":self._state["revision"],"mod_revision":0,"version":0})
            else: responses.append({"ok":False,"error":"unknown_op"})
        return {"ok":True,"succeeded":ok,"responses":responses}
    def _apply(self):
        # apply entries up to commit_index that haven't been applied
        while self.last_applied<self.commit_index:
            idx=self.last_applied+1
            e=self._entry_at(idx)
            if e is None: break
            self.last_applied=idx
            # capture config joint handling after apply
            kind=e.get("kind")
            self._apply_entry(e)
            if kind=="config_joint" and self.role=="leader":
                # append final if not already
                nxt=self._entry_at(idx+1)
                if not (nxt and nxt.get("kind")=="config_final"):
                    # find pending config req for this joint
                    req_id=None
                    for rid,info in self.pending_config.items():
                        if info.get("joint_index")==idx: req_id=rid; break
                    data={"members":sorted(self._config["new"])}
                    fidx=self._append_entry("config_final", data, req_id=req_id if req_id else None)
                    if req_id: self.pending_config[req_id]["final_index"]=fidx
                    # send AE
                    # caller will send? do here by returning? store flag
                    self._need_ae=True
            if kind=="config_final" and self.role=="leader":
                # complete pending config
                req_id=e.get("req_id")
                if req_id and req_id in self.pending_config:
                    info=self.pending_config.pop(req_id)
                    resp={"ok":True,"members":sorted(e["data"]["members"])}
                    self._state["dedup"][req_id]=copy.deepcopy(resp)
                    self._responses.append((req_id,resp))
                    # if self excluded, step down after response queued
                    if self.node_id not in e["data"]["members"]:
                        # step down but preserve this response
                        self._step_down(self.last_tick if self.last_tick is not None else 0, new_term=None)
                        self.role="follower"; self.leader_id=None
            if kind=="data" and e.get("req_id"):
                # if lease_grant applied by leader, arm deadline
                if e["data"].get("op",{}).get("type")=="lease_grant" and self.role=="leader" and self.last_tick is not None:
                    lid=e["data"]["op"]["lease_id"]; self._lease_deadlines[lid]=self.last_tick+int(e["data"]["op"]["ttl_ms"])
        self._persist()
        # config_final completion when applied on follower? no client pending there
    # client
    def client_request(self, now_ms, req_id, op):
        self._init(now_ms)
        if self.role!="leader":
            return ({"ok":False,"error":"not_leader","leader_hint":self.leader_id}, [])
        if req_id in self._state.get("dedup",{}):
            return (copy.deepcopy(self._state["dedup"][req_id]), [])
        if req_id in self.pending or req_id in self.pending_config:
            return (None, [])
        t=op.get("type")
        mutating=t in ("put","delete","cas","txn","lease_grant","lease_keepalive","lease_revoke","config_add","config_remove","config_set")
        if self.transfer and mutating:
            return ({"ok":False,"error":"transfer_in_progress"}, [])
        if t=="transfer_leader":
            target=op.get("target")
            if not target or target==self.node_id or target not in self.effective_members():
                return ({"ok":False,"error":"invalid_target"}, [])
            if self.transfer: return ({"ok":False,"error":"transfer_in_progress"}, [])
            self.transfer={"target":target,"deadline":now_ms+700,"timeoutnow_sent":False,"req_id":req_id}
            self.pending[req_id]={"kind":"transfer","target":target}
            # send AE to target
            return (None, self._send_ae(target,now_ms))
        if t in ("config_add","config_remove","config_set"):
            # committed in current term check for config_set (also for others safer)
            committed_term_ok=False
            if self.commit_index>0:
                ct=self._term_at(self.commit_index)
                if ct==self.current_term: committed_term_ok=True
            if t=="config_set" and not committed_term_ok:
                # If no entries committed yet, need a noop? Spec requires reject. But tests may do config_set as first op after election without prior commit.
                # To satisfy, if commit_index==0 and no prior? Hmm spec says reject if leader has not yet committed in current term.
                # Follow spec strictly.
                return ({"ok":False,"error":"config_in_progress"}, [])
            if self.in_joint() or self.pending_config:
                return ({"ok":False,"error":"config_in_progress"}, [])
            # also check uncommitted config entry in log
            for e in self.log:
                if e.get("kind") in ("config_joint","config_final"):
                    # if its index > commit_index
                    idx=self.log.index(e)+self.snapshot_index+1
                    if idx>self.commit_index: return ({"ok":False,"error":"config_in_progress"}, [])
            if t=="config_add":
                new=sorted(set(self.effective_members())|{op.get("node_id")})
                # if already present, still success? treat as members
                old=sorted(self._config.get("members",self.effective_members())) if self._config.get("mode")=="single" else sorted(self.effective_members())
                # use current single members as old
                if self._config.get("mode")=="single": old=sorted(self._config["members"])
                if new==old: return ({"ok":True,"members":sorted(new)}, [])
            elif t=="config_remove":
                if op.get("node_id") not in self.effective_members(): return ({"ok":False,"error":"invalid_target"}, [])
                new=sorted(set(self.effective_members())-{op.get("node_id")})
                if not new: return ({"ok":False,"error":"cannot_remove_last"}, [])
                if self._config.get("mode")=="single": old=sorted(self._config["members"])
                else: old=sorted(self.effective_members())
            else:
                new=sorted(set(op.get("members",[])))
                if not new: return ({"ok":False,"error":"cannot_remove_last"}, [])
                if self._config.get("mode")=="single": old=sorted(self._config["members"])
                else: old=sorted(self.effective_members())
            idx=self._append_entry("config_joint", {"old":old,"new":new}, req_id=req_id)
            self.pending_config[req_id]={"joint_index":idx,"old":old,"new":new}
            return (None, self._send_all_ae(now_ms))
        if t=="lease_keepalive":
            lid=op.get("lease_id")
            if lid not in self._state["leases"]: return ({"ok":False,"error":"lease_not_found"}, [])
            # refresh leader deadline
            self._lease_deadlines[lid]=now_ms+self._state["leases"][lid]["ttl_ms"]
            # replicate via log for failover grace (no state change)
            idx=self._append_entry("data", {"op":op}, req_id=req_id)
            self.pending[req_id]={"kind":"data","index":idx}
            return (None, self._send_all_ae(now_ms))
        if t=="lease_grant":
            if not isinstance(op.get("ttl_ms"), int) or isinstance(op.get("ttl_ms"),bool) or op.get("ttl_ms")<=0:
                return ({"ok":False,"error":"invalid_ttl"}, [])
            if op.get("lease_id") in self._state["leases"]:
                return ({"ok":False,"error":"lease_exists"}, [])
        # generic data (including get via log barrier)
        idx=self._append_entry("data", {"op":op}, req_id=req_id)
        self.pending[req_id]={"kind":"data","index":idx}
        return (None, self._send_all_ae(now_ms))
    def poll_responses(self):
        out=self._responses; self._responses=[]; return out
    def debug_state(self):
        return {"node_id":self.node_id,"role":self.role,"current_term":self.current_term,"voted_for":self.voted_for,"commit_index":self.commit_index,"last_applied":self.last_applied,"last_log_index":self._last_log_index(),"last_log_term":self._last_log_term(),"snapshot_index":self.snapshot_index,"snapshot_term":self.snapshot_term,"log_length":len(self.log),"members":self.effective_members(),"in_joint":self.in_joint(),"leader_id":self.leader_id}
    # tick
    def on_tick(self, now_ms):
        self._init(now_ms); self.last_tick=now_ms
        out=[]
        if self.role=="leader":
            # lease expiry
            for lid,dl in list(self._lease_deadlines.items()):
                if lid in self._expiring: continue
                if dl is not None and now_ms>=dl and lid in self._state["leases"]:
                    self._expiring.add(lid)
                    self._append_entry("lease_expire", {"lease_id":lid})
                    out+=self._send_all_ae(now_ms)
            # transfer timeout / progress
            if self.transfer:
                if now_ms>=self.transfer["deadline"]:
                    req_id=self.transfer["req_id"]; self.transfer=None; self.pending.pop(req_id,None)
                    self._responses.append((req_id,{"ok":False,"error":"transfer_timeout"}))
                else:
                    target=self.transfer["target"]
                    if not self.transfer.get("timeoutnow_sent") and self.match_index.get(target,0)>=self._last_log_index():
                        self.transfer["timeoutnow_sent"]=True
                        out.append(Message(self.node_id,target,"TimeoutNow",{"term":self.current_term}))
                    else:
                        out+=self._send_ae(target,now_ms)
            if now_ms-self.last_heartbeat>=50:
                self.last_heartbeat=now_ms; out+=self._send_all_ae(now_ms)
            if getattr(self,"_need_ae",False):
                self._need_ae=False; out+=self._send_all_ae(now_ms)
            return out
        # follower/candidate election timeout
        if self.election_deadline is not None and now_ms>=self.election_deadline:
            # Pre-Vote
            self._pv_term=self.current_term+1; self._pv_votes=set()
            self._reset_election(now_ms)
            out=[]
            for peer in self.effective_members():
                if peer!=self.node_id:
                    out.append(Message(self.node_id,peer,"PreVote",{"next_term":self._pv_term,"last_log_index":self._last_log_index(),"last_log_term":self._last_log_term()}))
            # if single node, go directly
            if len(self.effective_members())<=1:
                self._start_election(now_ms)
                out+=self._become_leader(now_ms) if self.role=="leader" else []
            return out
        return out
    def _start_election(self, now):
        self.current_term+=1; self.voted_for=self.node_id; self.role="candidate"; self.leader_id=None; self.votes={self.node_id}; self._reset_election(now); self._persist()
        if self._quorum({self.node_id}) or len(self.effective_members())==1:
            return self._become_leader(now)
        out=[]
        for peer in self.effective_members():
            if peer!=self.node_id:
                out.append(Message(self.node_id,peer,"RequestVote",{"term":self.current_term,"last_log_index":self._last_log_index(),"last_log_term":self._last_log_term(),"force":False}))
        return out
    def _log_up_to_date(self, cand_idx, cand_term):
        my_idx=self._last_log_index(); my_term=self._last_log_term()
        return cand_term>my_term or (cand_term==my_term and cand_idx>=my_idx)
    def on_message(self, now_ms, msg):
        self._init(now_ms); self.last_tick=now_ms
        k=msg.kind; p=msg.payload or {}
        # higher term handling for vote/ae
        if k in ("AppendEntries","InstallSnapshot") and p.get("term",0)>self.current_term:
            self._step_down(now_ms, new_term=p["term"])
        if k=="RequestVote" and p.get("term",0)>self.current_term:
            # step down (but preserve transfer success? if transferring leader sees higher term, that's success)
            if self.role=="leader" and self.transfer and msg.src==self.transfer.get("target"):
                # success
                req_id=self.transfer["req_id"]; self.transfer=None; self.pending.pop(req_id,None)
                self._responses.append((req_id,{"ok":True,"new_leader":msg.src}))
            self._step_down(now_ms, new_term=p["term"]); self.leader_id=None
            # fallthrough to vote handling
        if k=="PreVote":
            next_term=p.get("next_term",0)
            granted=False
            if msg.src not in self.effective_members(): return [Message(self.node_id,msg.src,"PreVoteResp",{"next_term":next_term,"vote_granted":False})]
            # require no fresh leader contact within min timeout (150)
            if next_term>self.current_term and self._log_up_to_date(p.get("last_log_index",0), p.get("last_log_term",0)):
                if self.last_leader_contact is None or now_ms-self.last_leader_contact>=150:
                    granted=True
            return [Message(self.node_id,msg.src,"PreVoteResp",{"next_term":next_term,"vote_granted":granted})]
        if k=="PreVoteResp":
            if p.get("vote_granted") and p.get("next_term")==self._pv_term and self.role!="leader":
                self._pv_votes.add(msg.src)
                matched=self._pv_votes|{self.node_id}
                if self._quorum(matched):
                    return self._start_election(now_ms)
            return []
        if k=="RequestVote":
            term=p.get("term",0)
            if msg.src not in self.effective_members(): return [Message(self.node_id,msg.src,"RequestVoteResp",{"term":self.current_term,"vote_granted":False})]
            if term<self.current_term: return [Message(self.node_id,msg.src,"RequestVoteResp",{"term":self.current_term,"vote_granted":False})]
            # if term == and voted_for None/self, and up-to-date
            if (self.voted_for is None or self.voted_for==msg.src) and self._log_up_to_date(p.get("last_log_index",0),p.get("last_log_term",0)):
                self.voted_for=msg.src; self._persist()
                self._reset_election(now_ms)
                return [Message(self.node_id,msg.src,"RequestVoteResp",{"term":self.current_term,"vote_granted":True})]
            return [Message(self.node_id,msg.src,"RequestVoteResp",{"term":self.current_term,"vote_granted":False})]
        if k=="RequestVoteResp":
            if self.role=="candidate" and p.get("vote_granted") and p.get("term",0)==self.current_term:
                self.votes.add(msg.src)
                if self._quorum(self.votes):
                    return self._become_leader(now_ms)
            return []
        if k=="TimeoutNow":
            if p.get("term",0)>=self.current_term:
                # force election bypass pre-vote
                self.current_term+=1; self.voted_for=self.node_id; self.role="candidate"; self.leader_id=None; self.votes={self.node_id}; self._reset_election(now_ms); self._persist()
                if self._quorum({self.node_id}):
                    return self._become_leader(now_ms)
                out=[]
                for peer in self.effective_members():
                    if peer!=self.node_id:
                        out.append(Message(self.node_id,peer,"RequestVote",{"term":self.current_term,"last_log_index":self._last_log_index(),"last_log_term":self._last_log_term(),"force":True}))
                return out
            return []
        if k=="AppendEntries":
            term=p.get("term",0)
            if term<self.current_term: return [Message(self.node_id,msg.src,"AppendEntriesResp",{"term":self.current_term,"success":False,"match_index":self._last_log_index()})]
            # become follower
            if self.role!="follower":
                # if leader transferring and this is from higher? already handled term> . If same term leader exists, step down
                self._step_down(now_ms)
            self.role="follower"; self.leader_id=msg.src; self.last_leader_contact=now_ms; self._reset_election(now_ms)
            prev_index=p.get("prev_index",0); prev_term=p.get("prev_term",0)
            entries=p.get("entries",[])
            ok=True
            if prev_index==0:
                ok=True
            elif prev_index==self.snapshot_index:
                ok=(prev_term==self.snapshot_term)
            elif prev_index<self.snapshot_index:
                ok=True  # entries overlapping snapshot will be filtered
            elif prev_index>self._last_log_index() or self._term_at(prev_index)!=prev_term:
                ok=False
            if not ok:
                return [Message(self.node_id,msg.src,"AppendEntriesResp",{"term":self.current_term,"success":False,"match_index":self._last_log_index()})]
            changed=False
            # process entries
            for j,entry in enumerate(entries):
                idx=prev_index+j+1
                if idx<=self.snapshot_index: continue
                existing=self._entry_at(idx)
                if existing and existing.get("term")!=entry.get("term"):
                    # truncate from idx
                    self.log=self.log[:idx-self.snapshot_index-1]
                    changed=True
                    # append this and remaining
                    for e2 in entries[j:]:
                        self.log.append(copy.deepcopy(e2))
                    changed=True; break
                elif existing is None:
                    self.log.append(copy.deepcopy(entry)); changed=True
                # else same term, keep
            if changed:
                self._recompute_config(); self._persist()
            if p.get("leader_commit",0)>self.commit_index:
                self.commit_index=min(p["leader_commit"], self._last_log_index()); self._persist(); self._apply(); self._maybe_snapshot()
            return [Message(self.node_id,msg.src,"AppendEntriesResp",{"term":self.current_term,"success":True,"match_index":self._last_log_index()})]
        if k=="AppendEntriesResp":
            if self.role!="leader" or p.get("term",0)>self.current_term:
                if p.get("term",0)>self.current_term:
                    if self.role=="leader" and self.transfer and msg.src==self.transfer.get("target"):
                        req_id=self.transfer["req_id"]; self.transfer=None; self.pending.pop(req_id,None)
                        self._responses.append((req_id,{"ok":True,"new_leader":msg.src}))
                    self._step_down(now_ms,new_term=p["term"])
                return []
            peer=msg.src
            if p.get("success"):
                self.match_index[peer]=p.get("match_index",0)
                if self.next_index.get(peer,0)<=p.get("match_index",0): self.next_index[peer]=p.get("match_index",0)+1
                # transfer progress check
                self._advance_commit(now_ms)
                return self._send_ae(peer,now_ms) if self.role=="leader" else []
            else:
                # decrement next_index
                ni=self.next_index.get(peer,self._last_log_index()+1)
                self.next_index[peer]=max(self.snapshot_index+1, ni-1)
                return self._send_ae(peer,now_ms)
        if k=="InstallSnapshot":
            term=p.get("term",0)
            if term<self.current_term: return [Message(self.node_id,msg.src,"InstallSnapshotResp",{"term":self.current_term,"success":False,"match_index":self.snapshot_index})]
            if self.role!="follower": self._step_down(now_ms)
            self.role="follower"; self.leader_id=msg.src; self.last_leader_contact=now_ms; self._reset_election(now_ms)
            if p.get("snapshot_index",0)>self.snapshot_index:
                self.snapshot_index=p["snapshot_index"]; self.snapshot_term=p["snapshot_term"]
                ss=self._normalize_state(p.get("snapshot_state",{}))
                self._snapshot_state=ss; self._state=copy.deepcopy(ss)
                self.log=[e for i,e in enumerate(self.log) if self.snapshot_index+i+1>p["snapshot_index"]]  # likely empty
                # Actually log entries after snapshot: keep those > snapshot_index if any (they were after old snapshot). Recompute indices tricky; safer clear if snapshot_index >= previous last? Leader sends snapshot only when nextIndex <= snapshot_index, so follower log beyond may be stale; clear log.
                self.log=[]
                self.commit_index=max(self.commit_index,self.snapshot_index); self.last_applied=self.snapshot_index
                self._recompute_config(); self._persist()
            return [Message(self.node_id,msg.src,"InstallSnapshotResp",{"term":self.current_term,"success":True,"match_index":self.snapshot_index})]
        if k=="InstallSnapshotResp":
            if self.role!="leader": return []
            peer=msg.src
            if p.get("success"):
                self.match_index[peer]=p.get("match_index",self.snapshot_index)
                self.next_index[peer]=p.get("match_index",self.snapshot_index)+1
                self._advance_commit(now_ms)
                return self._send_ae(peer,now_ms)
            return []
        return []
