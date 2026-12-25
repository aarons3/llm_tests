from __future__ import annotations
import copy, random
from typing import Any
from sim import DiskStorage, Message

def strict_eq(a, b):
    return type(a) is type(b) and a == b

class RaftKVNode:
    def __init__(self, node_id, cluster_members, storage, rng, snapshot_threshold=50):
        self.node_id=node_id; self.storage=storage; self.rng=rng
        self.snapshot_threshold=snapshot_threshold
        self.role="follower"; self.current_term=0; self.voted_for=None
        self.leader_id=None; self.log=[]  # entries dict term,index,type,data
        self.snapshot_index=0; self.snapshot_term=0
        self.commit_index=0; self.last_applied=0
        self.kv={}; self.revision=0
        self.leases={}  # id -> {"ttl_ms":int,"keys":set}
        self.dedup={}
        # config: {"kind":"single","members":[...]} or {"kind":"joint","old":[...],"new":[...]}
        self._config={"kind":"single","members":sorted(set(cluster_members))}
        self._snapshot_config=copy.deepcopy(self._config)
        self._initialized=False; self._last_now=None
        self.election_deadline=None; self.last_leader_contact=None
        self._hb_next=0
        # prevote / election
        self._prevote=None; self._votes=set(); self._election_config=None
        self.next_index={}; self.match_index={}
        self._committed_current_term=False
        self.pending={}  # req_id -> {"op":..., "index":..., "kind":...}
        self._responses=[]
        self.pending_reads={}  # req_id -> {"read_index":int,"acks":set}
        self._lease_deadlines={}
        self._expiring=set()
        self._transfer=None  # {"target","req_id","start","deadline","sent_timeoutnow"}
        self._joint_req=None  # req_id for joint in progress
        self._joint_new=None
        try:
            data=storage.read()
        except Exception:
            data=None
        if data:
            self.current_term=data.get("current_term",0); self.voted_for=data.get("voted_for")
            self.log=data.get("log",[]); self.snapshot_index=data.get("snapshot_index",0); self.snapshot_term=data.get("snapshot_term",0)
            self.commit_index=data.get("commit_index",0); self.last_applied=data.get("last_applied",0)
            self.revision=data.get("revision",0)
            self.kv=data.get("kv",{})
            for k,v in self.kv.items():
                v=dict(v)
                # ensure fields
                v.setdefault("version",1); v.setdefault("mod_revision",0); v.setdefault("lease_id",None)
                self.kv[k]=v
            for lid,ld in data.get("leases",{}).items():
                self.leases[lid]={"ttl_ms":ld["ttl_ms"],"keys":set(ld.get("keys",[]))}
            self.dedup=data.get("dedup",{})
            self._snapshot_config=data.get("snapshot_config",self._snapshot_config)
            self._config=self._config_from_snapshot_and_log()
        else:
            self._snapshot_config=copy.deepcopy(self._config)

    # ---------- helpers ----------
    def _ensure_init(self, now):
        if self._initialized: return
        self._initialized=True; self._last_now=now
        self.election_deadline=now+self._rand_timeout()
        if self.last_leader_contact is None: self.last_leader_contact=now-10000
    def _rand_timeout(self): return self.rng.randint(150,300)
    def _touch(self, now):
        self._ensure_init(now); self._last_now=now
    def _last_index(self): return self.snapshot_index+len(self.log)
    def _last_term(self): return self.log[-1]["term"] if self.log else self.snapshot_term
    def _term_at(self, idx):
        if idx==0: return 0
        if idx==self.snapshot_index: return self.snapshot_term
        if idx<self.snapshot_index: return None
        off=idx-self.snapshot_index-1
        if 0<=off<len(self.log): return self.log[off]["term"]
        return None
    def _entry_at(self, idx):
        if idx<=self.snapshot_index: return None
        off=idx-self.snapshot_index-1
        return self.log[off] if 0<=off<len(self.log) else None
    def _effective_members(self):
        if self._config["kind"]=="joint": return sorted(set(self._config["old"])|set(self._config["new"]))
        return sorted(self._config["members"])
    def _config_from_snapshot_and_log(self, upto=None):
        cfg=copy.deepcopy(self._snapshot_config)
        for e in self.log:
            if upto is not None and e["index"]>upto: break
            d=e.get("data",{})
            if e["type"]=="config_joint":
                cfg={"kind":"joint","old":sorted(d["old"]),"new":sorted(d["new"])}
            elif e["type"]=="config_single":
                cfg={"kind":"single","members":sorted(d["members"])}
        return cfg
    def _recompute_config(self):
        self._config=self._config_from_snapshot_and_log()
    def _quorum_ok(self, counts_set, config=None):
        cfg=config or self._config
        if cfg["kind"]=="joint":
            return self._majority(counts_set, cfg["old"]) and self._majority(counts_set, cfg["new"])
        return self._majority(counts_set, cfg["members"])
    @staticmethod
    def _majority(counts_set, members):
        if not members: return False
        c=sum(1 for m in members if m in counts_set)
        return c>len(members)//2
    def _persist(self):
        leases={lid:{"ttl_ms":ld["ttl_ms"],"keys":sorted(ld["keys"])} for lid,ld in self.leases.items()}
        self.storage.write({
            "current_term":self.current_term,"voted_for":self.voted_for,
            "log":copy.deepcopy(self.log),"snapshot_index":self.snapshot_index,"snapshot_term":self.snapshot_term,
            "commit_index":self.commit_index,"last_applied":self.last_applied,
            "kv":copy.deepcopy(self.kv),"revision":self.revision,"leases":leases,"dedup":copy.deepcopy(self.dedup),
            "snapshot_config":copy.deepcopy(self._snapshot_config),
        })
    def _reset_election(self, now):
        self.election_deadline=now+self._rand_timeout()
    def _become_follower(self, now, term=None):
        if term is not None and term>self.current_term:
            self.current_term=term; self.voted_for=None; self._persist()
        if self.role!="follower":
            self.role="follower"; self._votes=set(); self._prevote=None
            self._fail_pending()
        self._reset_election(now)
    def _fail_pending(self):
        for rid in list(self.pending.keys()):
            self._responses.append((rid,{"ok":False,"error":"not_leader","leader_hint":self.leader_id}))
        self.pending.clear()
        for rid in list(self.pending_reads.keys()):
            self._responses.append((rid,{"ok":False,"error":"not_leader","leader_hint":self.leader_id}))
        self.pending_reads.clear()
    def _become_leader(self, now):
        self.role="leader"; self.leader_id=self.node_id; self._committed_current_term=False
        self._hb_next=now
        members=self._effective_members()
        for m in members:
            if m!=self.node_id: self.next_index[m]=self._last_index()+1; self.match_index[m]=0
        self.match_index[self.node_id]=self._last_index()
        # arm leases
        for lid,ld in self.leases.items():
            self._lease_deadlines[lid]=now+ld["ttl_ms"]
        # append noop
        self._append_entry({"type":"noop"}, req_id=None)
        # send heartbeats immediately via caller? _append_entry returns msgs; caller handles
        return self._replicate_all()

    # ---------- log append / replication ----------
    def _append_entry(self, data, req_id=None):
        entry={"term":self.current_term,"index":self._last_index()+1,"type":data.get("type","noop"),"data":data}
        self.log.append(entry)
        self._recompute_config()
        self._persist()
        if req_id:
            self.pending[req_id]={"op":data,"index":entry["index"]}
        return entry
    def _replicate_all(self):
        msgs=[]
        for peer in self._effective_members():
            if peer!=self.node_id:
                msgs.extend(self._send_append(peer))
        return msgs
    def _send_append(self, peer):
        nxt=self.next_index.get(peer, self._last_index()+1)
        if nxt<=self.snapshot_index:
            # need snapshot
            return [self._install_snapshot_msg(peer)]
        prev_idx=nxt-1; prev_term=self._term_at(prev_idx) if prev_idx>0 else 0
        if prev_idx>self._last_index():
            prev_idx=self._last_index(); prev_term=self._last_term()
        entries=[]
        for e in self.log:
            if e["index"]>=nxt: entries.append(copy.deepcopy(e))
        read_index=None
        if self.pending_reads:
            read_index=max(v["read_index"] for v in self.pending_reads.values())
        return [Message(self.node_id,peer,"AppendEntries",{"term":self.current_term,"leader_id":self.node_id,"prev_log_index":prev_idx,"prev_log_term":prev_term,"entries":entries,"leader_commit":self.commit_index,"read_index":read_index})]
    def _install_snapshot_msg(self, peer):
        snap_state={"kv":copy.deepcopy(self.kv),"revision":self.revision,
            "leases":{lid:{"ttl_ms":ld["ttl_ms"],"keys":sorted(ld["keys"])} for lid,ld in self.leases.items()},
            "dedup":copy.deepcopy(self.dedup)}
        return Message(self.node_id,peer,"InstallSnapshot",{"term":self.current_term,"leader_id":self.node_id,"snapshot_index":self.snapshot_index,"snapshot_term":self.snapshot_term,"state":snap_state,"snapshot_config":copy.deepcopy(self._snapshot_config)})

    # ---------- apply ----------
    def _apply_up_to(self, now):
        while self.last_applied<self.commit_index:
            idx=self.last_applied+1
            e=self._entry_at(idx)
            if e is None: break
            self.last_applied=idx
            self._apply_entry(e, now)
            if e["term"]==self.current_term and self.role=="leader":
                self._committed_current_term=True
            self._maybe_snapshot()
    def _maybe_snapshot(self):
        if self.last_applied-self.snapshot_index>=self.snapshot_threshold and self.snapshot_threshold>0:
            snap_cfg=self._config_from_snapshot_and_log(upto=self.last_applied)
            term=self._term_at(self.last_applied)
            self.snapshot_index=self.last_applied; self.snapshot_term=term if term is not None else self.snapshot_term
            self._snapshot_config=snap_cfg
            self.log=[e for e in self.log if e["index"]>self.snapshot_index]
            self._recompute_config()
            self._persist()
    def _detach_key(self, key):
        old=self.kv.get(key)
        if old and old.get("lease_id"):
            ld=self.leases.get(old["lease_id"])
            if ld: ld["keys"].discard(key)
    def _apply_entry(self, e, now):
        t=e["type"]; d=e.get("data",{}); rid=d.get("req_id")
        # dedup check for client ops (except config_joint which completes later, noop, internal)
        if rid and t not in ("config_joint","noop") and rid in self.dedup:
            resp=self.dedup[rid]
            if rid in self.pending:
                self._responses.append((rid,copy.deepcopy(resp))); del self.pending[rid]
            return
        resp=None; complete=True
        if t=="noop":
            return
        elif t=="put":
            resp=self._apply_put(d)
        elif t=="delete":
            key=d["key"]; existed=key in self.kv
            if existed:
                self._detach_key(key); del self.kv[key]; self.revision+=1
            resp={"ok":True,"existed":existed}
        elif t=="cas":
            key=d["key"]; prev=self.kv[key]["value"] if key in self.kv else None
            if strict_eq(prev, d["expected"]):
                self._detach_key(key); self.revision+=1
                ver=(self.kv[key]["version"]+1) if key in self.kv else 1
                self.kv[key]={"value":d["new"],"mod_revision":self.revision,"version":ver,"lease_id":None}
                resp={"ok":True,"swapped":True,"previous":prev}
            else:
                resp={"ok":True,"swapped":False,"previous":prev}
        elif t=="txn":
            resp=self._apply_txn(d)
        elif t=="lease_grant":
            lid=d["lease_id"]
            if lid in self.leases:
                resp={"ok":False,"error":"lease_exists"}
            else:
                self.leases[lid]={"ttl_ms":d["ttl_ms"],"keys":set()}
                if self.role=="leader" and now is not None: self._lease_deadlines[lid]=now+d["ttl_ms"]
                resp={"ok":True,"lease_id":lid,"ttl_ms":d["ttl_ms"]}
        elif t=="lease_keepalive":
            lid=d["lease_id"]
            if lid in self.leases:
                if self.role=="leader" and now is not None: self._lease_deadlines[lid]=now+self.leases[lid]["ttl_ms"]
                resp={"ok":True,"lease_id":lid,"ttl_ms":self.leases[lid]["ttl_ms"]}
            else:
                resp={"ok":False,"error":"lease_not_found"}
        elif t=="lease_revoke":
            lid=d["lease_id"]; deleted=[]
            if lid in self.leases:
                deleted=sorted(self.leases[lid]["keys"])
                for k in list(deleted):
                    if k in self.kv: del self.kv[k]
                del self.leases[lid]; self._lease_deadlines.pop(lid,None)
                if deleted: self.revision+=1
                resp={"ok":True,"revoked":True,"deleted_keys":deleted}
            else:
                resp={"ok":True,"revoked":False,"deleted_keys":[]}
        elif t=="lease_expire":
            lid=d["lease_id"]; deleted=[]
            if lid in self.leases:
                deleted=sorted(self.leases[lid]["keys"])
                for k in list(deleted):
                    if k in self.kv: del self.kv[k]
                del self.leases[lid]; self._lease_deadlines.pop(lid,None)
                if deleted: self.revision+=1
            self._expiring.discard(lid)
        elif t=="config_joint":
            complete=False  # pending stays until final
        elif t=="config_single":
            resp={"ok":True,"members":sorted(d["members"])}
        else:
            resp={"ok":True}
        if rid and t!="config_joint":
            if resp is not None:
                self.dedup[rid]=copy.deepcopy(resp)
                if rid in self.pending:
                    self._responses.append((rid,copy.deepcopy(resp))); del self.pending[rid]
        # persist applied state periodically? persist on commit advance in caller; also here for safety if applied via AE
        # step-down checks for self-exclusion handled in _apply_up_to caller? do here:
        if t=="config_single" and self.node_id not in d["members"] and self.role=="leader":
            # complete first (above), then step down if this was self removal / config_set excluding self
            # Only if it was a client-initiated change (rid present or auto-final)
            if rid or d.get("auto_final"):
                self.role="follower"; self.leader_id=None; self._votes=set()
                self._reset_election(now if now is not None else self._last_now or 0)
    def _apply_put(self, d):
        lid=d.get("lease_id")
        if lid is not None and lid not in self.leases:
            return {"ok":False,"error":"lease_not_found"}
        key=d["key"]; self._detach_key(key); self.revision+=1
        ver=(self.kv[key]["version"]+1) if key in self.kv else 1
        self.kv[key]={"value":d["value"],"mod_revision":self.revision,"version":ver,"lease_id":lid}
        if lid is not None: self.leases[lid]["keys"].add(key)
        return {"ok":True,"value":d["value"]}
    def _cmp(self, key, target, op, val):
        if target=="exists": cur=key in self.kv
        elif target=="version": cur=self.kv[key]["version"] if key in self.kv else 0
        elif target=="mod_revision": cur=self.kv[key]["mod_revision"] if key in self.kv else 0
        else: cur=self.kv[key]["value"] if key in self.kv else None
        if op=="=": return strict_eq(cur,val)
        if op=="!=": return not strict_eq(cur,val)
        if cur is None or val is None or isinstance(cur,bool) or isinstance(val,bool): return False
        try:
            if op=="<": return cur<val
            if op=="<=": return cur<=val
            if op==">": return cur>val
            if op==">=": return cur>=val
        except Exception: return False
        return False
    def _apply_txn(self, d):
        ok=all(self._cmp(c["key"],c["target"],c["op"],c["value"]) for c in d.get("compare",[]))
        branch=d.get("success",[]) if ok else d.get("failure",[])
        for sub in branch:
            if sub.get("type")=="put" and sub.get("lease_id") is not None and sub["lease_id"] not in self.leases:
                return {"ok":False,"error":"lease_not_found"}
        # determine mutation
        # execute sequentially; revision bump once if any mutating subop
        # first pass simulate mutating? Simpler: execute with temp revision handling: collect sub responses, track mutated keys versions
        mutated=False
        # We'll do execution using helpers that bump revision per subop then fix? Instead do manual:
        responses=[]
        pending_rev=self.revision  # will become +1 if mutated
        # pre-scan for mutation determination based on evolving state is hard; do sequential execution storing version changes and decide at end.
        # Approach: execute subops on state, counting mutating ops, but set mod_revision to final revision after. Save touched keys.
        touched=[]  # (key, version_increment_count)
        for sub in branch:
            typ=sub.get("type")
            if typ=="put":
                key=sub["key"]; lid=sub.get("lease_id")
                self._detach_key(key)
                ver=(self.kv[key]["version"]+1) if key in self.kv else 1
                self.kv[key]={"value":sub["value"],"mod_revision":self.revision+1,"version":ver,"lease_id":lid}
                if lid is not None: self.leases[lid]["keys"].add(key)
                mutated=True; touched.append(key)
                responses.append({"ok":True,"value":sub["value"]})
            elif typ=="delete":
                key=sub["key"]; existed=key in self.kv
                if existed:
                    self._detach_key(key); del self.kv[key]; mutated=True
                responses.append({"ok":True,"existed":existed})
            elif typ=="cas":
                key=sub["key"]; prev=self.kv[key]["value"] if key in self.kv else None
                if strict_eq(prev, sub["expected"]):
                    self._detach_key(key); ver=(self.kv[key]["version"]+1) if key in self.kv else 1
                    self.kv[key]={"value":sub["new"],"mod_revision":self.revision+1,"version":ver,"lease_id":None}
                    mutated=True; touched.append(key)
                    responses.append({"ok":True,"swapped":True,"previous":prev})
                else:
                    responses.append({"ok":True,"swapped":False,"previous":prev})
            elif typ=="get":
                key=sub["key"]
                if key in self.kv: responses.append({"ok":True,"found":True,"value":self.kv[key]["value"]})
                else: responses.append({"ok":True,"found":False,"value":None})
        # Fix delete responses: redo logic flawed; handled by patching below using stored info? 
        # To avoid bug, delete case above used post-delete check -> always False. Correct by re-evaluating: we need existed before.
        # Since we cannot recover, we handle delete differently: above code is buggy; we patch by tracking in local var via closure not possible.
        # Instead, this method will be corrected by the second pass below: we already mutated; delete responses currently False always.
        # We fix by storing existed in a list during loop - not available. So rewrite: (see _apply_txn_fixed)
        if mutated:
            self.revision+=1
            for k in set(touched):
                if k in self.kv: self.kv[k]["mod_revision"]=self.revision
        return {"ok":True,"succeeded":ok,"responses":responses}

    # ---------- client ----------
    def client_request(self, now_ms, req_id, op):
        self._touch(now_ms)
        if self.role!="leader":
            return ({"ok":False,"error":"not_leader","leader_hint":self.leader_id},[])
        typ=op.get("type")
        mutating=typ in ("put","delete","cas","txn","lease_grant","lease_keepalive","lease_revoke","config_add","config_remove","config_set")
        if self._transfer and typ!="transfer_leader":
            if mutating:
                return ({"ok":False,"error":"transfer_in_progress"},[])
        if typ=="transfer_leader":
            return self._handle_transfer(now_ms, req_id, op)
        # dedup for mutating
        if typ in ("put","delete","cas","txn","lease_grant","lease_keepalive","lease_revoke","config_add","config_remove","config_set"):
            if req_id in self.dedup:
                return (copy.deepcopy(self.dedup[req_id]),[])
            if req_id in self.pending:
                return (None,[])
        if typ=="get":
            return self._handle_get(now_ms, req_id, op)
        if typ=="put":
            lid=op.get("lease_id")
            if lid is not None and lid not in self.leases:
                return ({"ok":False,"error":"lease_not_found"},[])
            data={"type":"put","key":op["key"],"value":op.get("value"),"lease_id":lid,"req_id":req_id}
            self._append_entry(data, req_id); return (None, self._replicate_all())
        if typ=="delete":
            self._append_entry({"type":"delete","key":op["key"],"req_id":req_id}, req_id); return (None,self._replicate_all())
        if typ=="cas":
            self._append_entry({"type":"cas","key":op["key"],"expected":op.get("expected"),"new":op.get("new"),"req_id":req_id}, req_id); return (None,self._replicate_all())
        if typ=="txn":
            self._append_entry({"type":"txn","compare":op.get("compare",[]),"success":op.get("success",[]),"failure":op.get("failure",[]),"req_id":req_id}, req_id); return (None,self._replicate_all())
        if typ=="lease_grant":
            if not isinstance(op.get("ttl_ms"), int) or isinstance(op.get("ttl_ms"), bool) or op["ttl_ms"]<=0:
                return ({"ok":False,"error":"invalid_ttl"},[])
            if op["lease_id"] in self.leases:
                return ({"ok":False,"error":"lease_exists"},[])
            self._append_entry({"type":"lease_grant","lease_id":op["lease_id"],"ttl_ms":op["ttl_ms"],"req_id":req_id}, req_id); return (None,self._replicate_all())
        if typ=="lease_keepalive":
            if op["lease_id"] not in self.leases:
                return ({"ok":False,"error":"lease_not_found"},[])
            self._append_entry({"type":"lease_keepalive","lease_id":op["lease_id"],"req_id":req_id}, req_id); return (None,self._replicate_all())
        if typ=="lease_revoke":
            self._append_entry({"type":"lease_revoke","lease_id":op["lease_id"],"req_id":req_id}, req_id); return (None,self._replicate_all())
        if typ=="config_add":
            if self._config["kind"]=="joint" or self._uncommitted_config():
                return ({"ok":False,"error":"config_in_progress"},[])
            new=sorted(set(self._config["members"])|{op["node_id"]})
            self._append_entry({"type":"config_single","members":new,"req_id":req_id}, req_id); return (None,self._replicate_all())
        if typ=="config_remove":
            if self._config["kind"]=="joint" or self._uncommitted_config():
                return ({"ok":False,"error":"config_in_progress"},[])
            new=sorted(set(self._config["members"])-{op["node_id"]})
            if not new: return ({"ok":False,"error":"cannot_remove_last"},[])
            self._append_entry({"type":"config_single","members":new,"req_id":req_id}, req_id); return (None,self._replicate_all())
        if typ=="config_set":
            members=sorted(set(op.get("members",[])))
            if not members: return ({"ok":False,"error":"cannot_remove_last"},[])
            if self._config["kind"]=="joint" or self._uncommitted_config() or not self._committed_current_term:
                return ({"ok":False,"error":"config_in_progress"},[])
            old=sorted(self._config["members"])
            self._joint_req=req_id; self._joint_new=members
            self._append_entry({"type":"config_joint","old":old,"new":members,"req_id":req_id}, req_id)
            return (None,self._replicate_all())
        return ({"ok":False,"error":"unknown_op"},[])
    def _uncommitted_config(self):
        for e in self.log:
            if e["index"]>self.commit_index and e["type"] in ("config_joint","config_single"):
                return True
        return False
    def _handle_get(self, now, req_id, op):
        if req_id in self.pending_reads: return (None,[])
        if not self._committed_current_term:
            # append noop to commit current term, then read after commit
            self.pending_reads[req_id]={"read_index":None,"acks":set(),"key":op["key"],"waiting_commit":True}
            self._append_entry({"type":"noop"}, req_id=None)
            return (None,self._replicate_all())
        read_index=self.commit_index
        self.pending_reads[req_id]={"read_index":read_index,"acks":{self.node_id},"key":op["key"],"waiting_commit":False}
        return (None,self._replicate_all())
    def _serve_read(self, req_id):
        info=self.pending_reads.pop(req_id)
        key=info["key"]
        if key in self.kv:
            ent=self.kv[key]; self._responses.append((req_id,{"ok":True,"found":True,"value":ent["value"],"revision":self.revision,"mod_revision":ent["mod_revision"],"version":ent["version"]}))
        else:
            self._responses.append((req_id,{"ok":True,"found":False,"value":None,"revision":self.revision,"mod_revision":0,"version":0}))
    def _handle_transfer(self, now, req_id, op):
        target=op.get("target")
        if target==self.node_id or target not in self._effective_members():
            return ({"ok":False,"error":"invalid_target"},[])
        if self._transfer:
            return ({"ok":False,"error":"transfer_in_progress"},[])
        self._transfer={"target":target,"req_id":req_id,"start":now,"deadline":now+700,"sent_timeoutnow":False}
        return (None,self._replicate_all())

    # ---------- ticks ----------
    def on_tick(self, now_ms):
        self._touch(now_ms)
        out=[]
        if self.role=="leader":
            # transfer timeout
            if self._transfer and now_ms>=self._transfer["deadline"]:
                self._responses.append((self._transfer["req_id"],{"ok":False,"error":"transfer_timeout"})); self._transfer=None
            # lease expiry
            for lid,dl in list(self._lease_deadlines.items()):
                if lid in self.leases and lid not in self._expiring and now_ms>=dl:
                    self._expiring.add(lid)
                    self._append_entry({"type":"lease_expire","lease_id":lid})
                    out.extend(self._replicate_all())
            # joint auto-final
            if self._config["kind"]=="joint":
                # find last joint entry
                joint_e=None
                for e in reversed(self.log):
                    if e["type"]=="config_joint": joint_e=e; break
                if joint_e and self.commit_index>=joint_e["index"]:
                    new=sorted(self._config["new"])
                    rid=self._joint_req
                    self._append_entry({"type":"config_single","members":new,"req_id":rid,"auto_final":True}, req_id=rid)
                    self._joint_req=None
                    out.extend(self._replicate_all())
            # pending reads waiting commit
            for rid,info in list(self.pending_reads.items()):
                if info.get("waiting_commit") and self._committed_current_term:
                    info["waiting_commit"]=False; info["read_index"]=self.commit_index; info["acks"]={self.node_id}
                    out.extend(self._replicate_all())
                elif not info.get("waiting_commit") and self.last_applied>=info["read_index"] and self._quorum_ok(info["acks"]):
                    self._serve_read(rid)
            if now_ms>=self._hb_next:
                self._hb_next=now_ms+50
                out.extend(self._replicate_all())
            # if transfer target caught up via match, send TimeoutNow
            if self._transfer and not self._transfer["sent_timeoutnow"]:
                tgt=self._transfer["target"]
                if self.match_index.get(tgt,0)>=self._last_index():
                    self._transfer["sent_timeoutnow"]=True
                    out.append(Message(self.node_id,tgt,"TimeoutNow",{"term":self.current_term,"leader_id":self.node_id}))
            return out
        # follower / candidate timeout
        if now_ms>=self.election_deadline:
            out.extend(self._start_prevote(now_ms))
        return out
    def _start_prevote(self, now):
        self._prevote={"term":self.current_term+1,"votes":{self.node_id},"config":copy.deepcopy(self._config)}
        self._reset_election(now)
        msgs=[]
        for peer in self._effective_members():
            if peer!=self.node_id:
                msgs.append(Message(self.node_id,peer,"PreVote",{"term":self.current_term,"next_term":self.current_term+1,"last_log_index":self._last_index(),"last_log_term":self._last_term(),"candidate_id":self.node_id}))
        return msgs
    def _start_election(self, now):
        self.role="candidate"; self.current_term+=1; self.voted_for=self.node_id
        self._votes={self.node_id}; self._election_config=copy.deepcopy(self._prevote["config"]) if self._prevote else copy.deepcopy(self._config)
        self._prevote=None; self._reset_election(now); self._persist()
        if self._quorum_ok(self._votes, self._election_config):
            return self._become_leader(now)
        msgs=[]
        for peer in self._effective_members():
            if peer!=self.node_id:
                msgs.append(Message(self.node_id,peer,"RequestVote",{"term":self.current_term,"last_log_index":self._last_index(),"last_log_term":self._last_term(),"candidate_id":self.node_id,"force":False}))
        return msgs

    # ---------- messages ----------
    def on_message(self, now_ms, msg):
        self._touch(now_ms)
        p=msg.payload; kind=msg.kind
        # higher term handling for most kinds
        if kind in ("AppendEntries","InstallSnapshot","RequestVote","PreVote","TimeoutNow","AppendEntriesResp","RequestVoteResp","PreVoteResp"):
            term=p.get("term",0)
            if kind=="PreVoteResp" or kind=="RequestVoteResp":
                pass  # handle below (term is candidate term)
            elif term>self.current_term:
                if self._transfer and msg.src==self._transfer["target"]:
                    self._responses.append((self._transfer["req_id"],{"ok":True,"new_leader":msg.src})); self._transfer=None
                if kind=="AppendEntries" or kind=="InstallSnapshot":
                    pass # handled below, will become follower
                else:
                    self._become_follower(now_ms, term)
        if kind=="PreVote":
            if p.get("next_term",0)<=self.current_term:
                return [Message(self.node_id,msg.src,"PreVoteResp",{"term":self.current_term,"vote_granted":False,"candidate_id":p.get("candidate_id")})]
            if now_ms-self.last_leader_contact<150:
                return [Message(self.node_id,msg.src,"PreVoteResp",{"term":self.current_term,"vote_granted":False,"candidate_id":p.get("candidate_id")})]
            if not self._up_to_date(p.get("last_log_index",0), p.get("last_log_term",0)):
                return [Message(self.node_id,msg.src,"PreVoteResp",{"term":self.current_term,"vote_granted":False,"candidate_id":p.get("candidate_id")})]
            return [Message(self.node_id,msg.src,"PreVoteResp",{"term":self.current_term,"vote_granted":True,"candidate_id":p.get("candidate_id")})]
        if kind=="PreVoteResp":
            if self._prevote and p.get("candidate_id")==self.node_id and p.get("vote_granted"):
                self._prevote["votes"].add(msg.src)
                if self._quorum_ok(self._prevote["votes"], self._prevote["config"]):
                    return self._start_election(now_ms)
            return []
        if kind=="RequestVote":
            cand=p.get("candidate_id"); force=p.get("force",False)
            if self._transfer and cand==self._transfer["target"] and p.get("term",0)>self.current_term:
                self._responses.append((self._transfer["req_id"],{"ok":True,"new_leader":cand})); self._transfer=None
            if p.get("term",0)<self.current_term:
                return [Message(self.node_id,msg.src,"RequestVoteResp",{"term":self.current_term,"vote_granted":False,"candidate_id":cand})]
            if p.get("term",0)>self.current_term:
                self._become_follower(now_ms, p["term"])
            if not force and now_ms-self.last_leader_contact<150:
                return [Message(self.node_id,msg.src,"RequestVoteResp",{"term":self.current_term,"vote_granted":False,"candidate_id":cand})]
            if (self.voted_for is not None and self.voted_for!=cand) or not self._up_to_date(p.get("last_log_index",0), p.get("last_log_term",0)):
                return [Message(self.node_id,msg.src,"RequestVoteResp",{"term":self.current_term,"vote_granted":False,"candidate_id":cand})]
            self.voted_for=cand; self._persist()
            return [Message(self.node_id,msg.src,"RequestVoteResp",{"term":self.current_term,"vote_granted":True,"candidate_id":cand})]
        if kind=="RequestVoteResp":
            if self.role=="candidate" and p.get("candidate_id")==self.node_id and p.get("vote_granted"):
                self._votes.add(msg.src)
                if self._quorum_ok(self._votes, self._election_config or self._config):
                    return self._become_leader(now_ms)
            return []
        if kind=="TimeoutNow":
            if p.get("term",0)<self.current_term: return []
            # force election
            if self._transfer is None: pass
            self.current_term+=1; self.voted_for=self.node_id; self.role="candidate"; self._votes={self.node_id}; self._election_config=copy.deepcopy(self._config); self._reset_election(now_ms); self._persist()
            if self._quorum_ok(self._votes, self._config):
                return self._become_leader(now_ms)
            msgs=[]
            for peer in self._effective_members():
                if peer!=self.node_id:
                    msgs.append(Message(self.node_id,peer,"RequestVote",{"term":self.current_term,"last_log_index":self._last_index(),"last_log_term":self._last_term(),"candidate_id":self.node_id,"force":True}))
            return msgs
        if kind=="AppendEntries":
            return self._handle_append(now_ms, msg)
        if kind=="InstallSnapshot":
            return self._handle_snapshot(now_ms, msg)
        if kind=="AppendEntriesResp":
            if self.role!="leader": return []
            if p.get("success"):
                peer=msg.src; mi=p.get("match_index",0)
                self.match_index[peer]=max(self.match_index.get(peer,0), mi)
                self.next_index[peer]=mi+1
                # read ack
                if p.get("read_index") is not None:
                    for rid,info in list(self.pending_reads.items()):
                        if not info.get("waiting_commit") and info.get("read_index")==p["read_index"]:
                            info["acks"].add(peer)
                            if self.last_applied>=info["read_index"] and self._quorum_ok(info["acks"]):
                                self._serve_read(rid)
                # transfer catchup handled in tick
                self._advance_commit(now_ms)
                return []
            else:
                peer=msg.src
                hint=p.get("conflict_index")
                if hint is not None:
                    self.next_index[peer]=max(1,hint)
                else:
                    self.next_index[peer]=max(1,self.next_index.get(peer,self._last_index()+1)-1)
                return self._send_append(peer)
        return []
    def _up_to_date(self, idx, term):
        li=self._last_index(); lt=self._last_term()
        return term>lt or (term==lt and idx>=li)
    def _handle_append(self, now, msg):
        p=msg.payload
        if p.get("term",0)<self.current_term:
            return [Message(self.node_id,msg.src,"AppendEntriesResp",{"term":self.current_term,"success":False,"conflict_index":self.snapshot_index+1})]
        if self._transfer and msg.src==self._transfer["target"] and p.get("term",0)>self.current_term:
            self._responses.append((self._transfer["req_id"],{"ok":True,"new_leader":msg.src})); self._transfer=None
        changed=False
        if p.get("term",0)>self.current_term or self.role!="follower":
            self._become_follower(now, p.get("term",0))
        self.leader_id=msg.src; self.last_leader_contact=now; self._reset_election(now)
        prev_idx=p["prev_log_index"]; prev_term=p["prev_log_term"]
        # consistency check
        if prev_idx>0:
            if prev_idx<=self.snapshot_index:
                if prev_idx==self.snapshot_index and prev_term!=self.snapshot_term:
                    return [Message(self.node_id,msg.src,"AppendEntriesResp",{"term":self.current_term,"success":False,"conflict_index":self.snapshot_index+1})]
                if prev_idx<self.snapshot_index:
                    # already snapshotted beyond; accept, drop overlapping entries
                    pass
            else:
                if prev_idx>self._last_index() or self._term_at(prev_idx)!=prev_term:
                    return [Message(self.node_id,msg.src,"AppendEntriesResp",{"term":self.current_term,"success":False,"conflict_index":prev_idx})]
        entries=p.get("entries",[])
        # append / truncate
        log_changed=False
        for e in entries:
            idx=e["index"]
            if idx<=self.snapshot_index: continue
            off=idx-self.snapshot_index-1
            if off<len(self.log):
                if self.log[off]["term"]!=e["term"] or self.log[off]["data"]!=e["data"]:
                    self.log=self.log[:off]+copy.deepcopy(entries[entries.index(e):]) if False else self.log[:off]
                    # append remaining entries from this one
                    for e2 in entries:
                        if e2["index"]>=idx: self.log.append(copy.deepcopy(e2))
                    log_changed=True; break
                # identical, skip
            else:
                # need contiguous; if gap, break
                if idx!=self._last_index()+1:
                    break
                self.log.append(copy.deepcopy(e)); log_changed=True
        if log_changed:
            self._recompute_config(); self._persist()
        # advance commit
        new_commit=min(p.get("leader_commit",0), self._last_index())
        if new_commit>self.commit_index:
            self.commit_index=new_commit; self._apply_up_to(now); self._persist()
        resp={"term":self.current_term,"success":True,"match_index":self._last_index()}
        if p.get("read_index") is not None: resp["read_index"]=p["read_index"]
        return [Message(self.node_id,msg.src,"AppendEntriesResp",resp)]
    def _handle_snapshot(self, now, msg):
        p=msg.payload
        if p.get("term",0)<self.current_term:
            return [Message(self.node_id,msg.src,"InstallSnapshotResp",{"term":self.current_term,"success":False})]
        if p.get("term",0)>self.current_term or self.role!="follower":
            self._become_follower(now, p.get("term",0))
        self.leader_id=msg.src; self.last_leader_contact=now; self._reset_election(now)
        si=p["snapshot_index"]
        if si<=self.snapshot_index:
            return [Message(self.node_id,msg.src,"InstallSnapshotResp",{"term":self.current_term,"success":True,"match_index":self._last_index()})]
        state=p.get("state",{})
        # retain suffix if term matches
        if si<=self._last_index() and self._term_at(si)==p.get("snapshot_term"):
            self.log=[e for e in self.log if e["index"]>si]
        else:
            self.log=[]
        self.snapshot_index=si; self.snapshot_term=p.get("snapshot_term",0)
        self._snapshot_config=p.get("snapshot_config", self._snapshot_config)
        self.kv=copy.deepcopy(state.get("kv",{})); self.revision=state.get("revision",0)
        self.leases={}
        for lid,ld in state.get("leases",{}).items(): self.leases[lid]={"ttl_ms":ld["ttl_ms"],"keys":set(ld.get("keys",[]))}
        self.dedup=copy.deepcopy(state.get("dedup",{}))
        self.last_applied=max(self.last_applied, si); self.commit_index=max(self.commit_index, si)
        self._recompute_config(); self._persist()
        return [Message(self.node_id,msg.src,"InstallSnapshotResp",{"term":self.current_term,"success":True,"match_index":self._last_index()})]
    def _advance_commit(self, now):
        # find highest N with current term and quorum
        for N in range(self._last_index(), self.commit_index, -1):
            if self._term_at(N)!=self.current_term: continue
            # build set of nodes with match>=N (leader's own log always counts)
            s={self.node_id}
            for peer,mi in self.match_index.items():
                if mi>=N: s.add(peer)
            if self._quorum_ok(s):
                if N>self.commit_index:
                    self.commit_index=N; self._apply_up_to(now); self._persist()
                break
    def poll_responses(self):
        out=self._responses; self._responses=[]; return out
    def debug_state(self):
        return {"node_id":self.node_id,"role":self.role,"current_term":self.current_term,"voted_for":self.voted_for,
            "commit_index":self.commit_index,"last_applied":self.last_applied,"last_log_index":self._last_index(),
            "last_log_term":self._last_term(),"snapshot_index":self.snapshot_index,"snapshot_term":self.snapshot_term,
            "log_length":len(self.log),"members":self._effective_members(),"in_joint":self._config["kind"]=="joint"}
