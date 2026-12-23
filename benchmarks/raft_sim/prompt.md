You are in a working directory containing a provided deterministic discrete-event network & disk simulator (`sim.py`). **Do NOT modify `sim.py`** — the evaluator imports its own unmodified copy of `sim.py`.

Using only the Python 3 standard library, create `raft_kv.py` implementing a production-grade, crash-safe, linearizable **Raft Consensus + MVCC Transactional Key-Value Store** (`RaftKVNode`) with:
- **Pre-Vote (§9.6)**
- **ReadIndex linearizable reads**
- **Log compaction (`InstallSnapshot`)**
- **True Joint Consensus (§6) arbitrary atomic cluster replacement (`config_set`) + single-server `config_add`/`config_remove`**
- **Graceful leadership transfer (`transfer_leader` / `TimeoutNow`)**
- **etcd-style MVCC revisioned multi-key `txn` (compare-then-else)**
- **Clock-skew-safe replicated TTL leases (`lease_grant`, `lease_keepalive`, `lease_revoke`, automatic expiry)**

---

### 1. Required Class & Interface (`raft_kv.py`)

Export `RaftKVNode` implementing the interface expected by `sim.py`:

```python
class RaftKVNode:
    def __init__(
        self,
        node_id: str,
        cluster_members: list[str],
        storage: DiskStorage,
        rng: random.Random,
        snapshot_threshold: int = 50,
    ) -> None: ...

    def on_tick(self, now_ms: int) -> list[Message]: ...
    def on_message(self, now_ms: int, msg: Message) -> list[Message]: ...
    def client_request(
        self, now_ms: int, req_id: str, op: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, list[Message]]: ...
    def poll_responses(self) -> list[tuple[str, dict[str, Any]]]: ...
    def debug_state(self) -> dict[str, Any]: ...
```

* **Clock Skew Warning:** `sim.py` may inject per-node local clock offsets (e.g., `now_ms` on different nodes may differ by up to `~1,500 ms` and may NOT start at `0`!).
  * Initialize relative timers on the first `on_tick(now_ms)` / `on_message(now_ms, ...)` rather than assuming `now_ms == 0` in `__init__`.
  * **NEVER use local `now_ms` inside state-machine apply!** All state-machine transitions (especially lease expiration!) MUST be 100% deterministic from the Raft log alone so replicas never diverge under clock skew.
* **Timing Guidelines:** Simulator ticks every `10 ms`, delays typically `5–25 ms`. Use sensible timers with the provided `rng` (e.g., heartbeat `~50 ms`, randomized election timeout `~150–300 ms`; NEVER global `random` or wall-clock `time.time()`).
* **Strict Persistence-Before-RPC Discipline:** Persist durable state via `storage.write(...)` **before** returning outgoing RPCs (`RequestVote`, `RequestVoteResp(vote_granted=True)`, `AppendEntriesResp(success=True)` when log changed, `InstallSnapshotResp` when snapshot updated).

---

### 2. MVCC State Machine, Client Operations & Exact Response Schemas

The state machine maintains:
* A monotonic global integer **`revision`** starting at `0`, incrementing by `1` on each applied command that actually mutates KV state (`put`, `delete` of an existing key, `cas` that swaps, `txn` whose executed branch mutates >=1 key, or `lease_revoke`/`lease_expire` that deletes >=1 key).
* Per live key: `value`, `mod_revision` (global revision when last created/updated), `version` (`1` on create, `+1` on each update; `0` when absent), and optional `lease_id: str | None`.
* Active leases: `lease_id -> {"ttl_ms": int, "keys": set[str]}`.
* Deduplication table `dedup: dict[req_id, response]` persisted inside snapshots.

If a node is NOT currently the leader (or cannot serve requests), `client_request` returns immediately:
`({"ok": False, "error": "not_leader", "leader_hint": self.leader_id}, [])`.

When a leader steps down, promptly fail any unconfirmed pending client requests via `poll_responses()` with `{"ok": False, "error": "not_leader", "leader_hint": self.leader_id}` (except a successfully completed `transfer_leader`, `config_remove` of self, or `config_set` excluding self, which return their success response!).

#### Supported `op["type"]` values:

1. **`put`**: `{"type": "put", "key": str, "value": Any, "lease_id": str | None}` (`lease_id` optional, defaults to `None`)
   * If `lease_id` is non-`None` and does not refer to a currently live lease: leave KV unchanged and respond `{"ok": False, "error": "lease_not_found"}`.
   * Otherwise updates/creates `key`, updates `version`/`mod_revision`/global `revision`, detaches from any previous lease if overwriting, and attaches to `lease_id` if non-`None`.
   * Success response: `{"ok": True, "value": value}` (may also include `revision`/`mod_revision`/`version`).
2. **`delete`**: `{"type": "delete", "key": str}`
   * Deletes `key` (and detaches from any lease). Success response: `{"ok": True, "existed": bool}`.
3. **`cas`**: `{"type": "cas", "key": str, "expected": Any, "new": Any}`
   * Missing key has current value `None` (strict type equality).
   * Match: sets `kv[key] = new`, responds `{"ok": True, "swapped": True, "previous": prev}`.
   * Mismatch: leaves `kv` unchanged, responds `{"ok": True, "swapped": False, "previous": prev}`.
4. **`get`** *(Strictly Linearizable Read)*: `{"type": "get", "key": str}`
   * Must confirm quorum (including **dual quorum** during joint consensus!) via ReadIndex heartbeat round (after committing in current term, waiting for `last_applied >= read_index`) or log barrier.
   * Success response: `{"ok": True, "found": bool, "value": Any | None}` (may include `revision`, `mod_revision`, `version`; when `found` is `False`, `value` is `None`).
5. **`txn`** *(Atomic Multi-Key MVCC Compare-Then-Else)*:
   ```python
   {
       "type": "txn",
       "compare": [
           {"key": str, "target": "value" | "exists" | "version" | "mod_revision", "op": "=" | "!=" | "<" | "<=" | ">" | ">=", "value": Any},
       ],
       "success": [sub_op, ...],   # put / delete / get dicts
       "failure": [sub_op, ...],   # put / delete / get dicts
   }
   ```
   * All predicates in `compare` are AND-ed (`compare=[]` evaluates to `True`).
   * For a missing key: `exists` is `False`, `version` is `0`, `mod_revision` is `0`, `value` is `None`.
   * For `op` `"="` / `"!="`: strict type equality (e.g. `True != 1`, `None` only equals `None`). For `<`/`<=`/`>`/`>=`: `False` if either side is `None` or `bool`.
   * Executes the chosen branch (`success` if all compares pass, else `failure`) **atomically in order as one Raft log entry**:
     * If any `put` sub-op references an unknown/expired `lease_id`, abort the entire `txn` atomically (leaving KV unchanged) and return `{"ok": False, "error": "lease_not_found"}`.
     * Each executed sub-op produces its standard response dict (`put`, `delete`, `get`).
   * Success response: `{"ok": True, "succeeded": bool, "responses": [sub_resp, ...]}`.
6. **`lease_grant`**: `{"type": "lease_grant", "lease_id": str, "ttl_ms": int}`
   * `ttl_ms` must be positive int. If `lease_id` already exists (not a `req_id` retry), return `{"ok": False, "error": "lease_exists"}`.
   * Success response: `{"ok": True, "lease_id": lease_id, "ttl_ms": ttl_ms}`.
7. **`lease_keepalive`**: `{"type": "lease_keepalive", "lease_id": str}`
   * If `lease_id` is currently live, refreshes the leader's expiration deadline for `lease_id` to `now_ms + ttl_ms` (and can confirm quorum or replicate keepalive so failovers respect it) and returns `{"ok": True, "lease_id": lease_id, "ttl_ms": ttl_ms}`.
   * If `lease_id` does not exist / already expired / revoked, returns `{"ok": False, "error": "lease_not_found"}`.
8. **`lease_revoke`**: `{"type": "lease_revoke", "lease_id": str}`
   * Replicates revocation through the Raft log; atomically removes the lease and deletes ALL keys currently attached to it.
   * Success response: `{"ok": True, "revoked": bool, "deleted_keys": sorted_list_of_deleted_keys}`.
9. **Dynamic Membership — `config_add`, `config_remove`, AND True Joint Consensus `config_set` (§6):**
   * `{"type": "config_add", "node_id": str}` -> `{"ok": True, "members": sorted_members}`
   * `{"type": "config_remove", "node_id": str}` -> `{"ok": True, "members": sorted_members}` (reject empty with `cannot_remove_last`)
   * **`{"type": "config_set", "members": list[str]}`** *(Arbitrary Atomic Cluster Replacement — e.g. `["n1","n2","n3"]` → `["n4","n5","n6"]`!)*:
     * Reject empty `members` with `{"ok": False, "error": "cannot_remove_last"}`.
     * Reject with `{"ok": False, "error": "config_in_progress"}` if another membership change is currently uncommitted OR if the cluster is currently in joint consensus (`C_{old,new}`) OR if the leader has not yet committed in its current term.
     * **2-Phase Joint Consensus Protocol:**
       1. Append a `C_{old,new}` joint config entry containing both `old_members` and `new_members`. While in joint consensus, **ALL quorum decisions (Pre-Vote, RequestVote, commit advancement, ReadIndex)** MUST achieve a **majority of `old_members` AND a majority of `new_members`**!
       2. As soon as `C_{old,new}` is committed, the leader automatically appends the final `C_new` config entry (which commits under a majority of `new_members`).
       3. Once `C_new` is committed and applied, complete the `config_set` client request with `{"ok": True, "members": sorted(new_members)}`.
       4. **Leader self-exclusion:** If the leader is NOT in `new_members` (e.g., `n1` driving `[n1,n2,n3] -> [n4,n5,n6]`), it stays leader through committing BOTH `C_{old,new}` and `C_new` (note: in `C_new`, the excluded leader's own match_index does NOT count toward `C_new`'s quorum!), returns `{"ok": True, "members": ...}`, and then steps down cleanly!
       5. If an uncommitted `C_{old,new}` or `C_new` entry is truncated by a conflicting leader, configuration MUST roll back cleanly to the preceding config!
10. **`transfer_leader`** *(§3.10)*: `{"type": "transfer_leader", "target": str}`
    * Same contract: reject `invalid_target` / `transfer_in_progress`, pause new mutating ops (`put`, `delete`, `cas`, `txn`, `lease_*`, `config_*`) with `transfer_in_progress` while active, catch `target` up via `AppendEntries`/`InstallSnapshot`, send `TimeoutNow` (target bypasses Pre-Vote with `force=True` `RequestVote`), return `{"ok": True, "new_leader": target}` on handoff or `{"ok": False, "error": "transfer_timeout"}` after `~600–800 ms` if target is unreachable.

---

### 3. Critical Raft Safety, Pre-Vote, Lease Determinism & Compaction

1. **Deterministic Lease Expiration (Clock-Skew Safe):**
   * Only the leader monitors elapsed local `now_ms` for active leases (arming deadlines `now_ms + ttl_ms` when a lease is granted, kept alive, or when the leader first wins election / restores from snapshot).
   * When the leader's local timer sees a live lease has elapsed `>= ttl_ms`, the leader appends and replicates an internal `lease_expire` log entry.
   * Replicas ONLY delete expired leases & their keys when applying that committed `lease_expire` log entry — guaranteeing **100% identical state machines across all nodes even under ±1,500 ms clock skew!**
   * Persist live lease definitions (`lease_id -> ttl_ms` and attached keys) inside snapshots so leases survive compaction, crashes, and failovers!
2. **Pre-Vote (§9.6):**
   * Timed-out follower runs `PreVote` (`next_term = current_term + 1`) without incrementing `current_term` or `voted_for`. Grants require no fresh leader contact within minimum election timeout, `next_term > current_term`, and up-to-date log. `TimeoutNow` bypasses Pre-Vote (`force=True`).
   * During joint consensus, Pre-Vote and RequestVote BOTH require dual quorums (`C_old` AND `C_new`).
3. **Figure 8 Commit Rule (§5.4.2), Client Idempotency (`req_id`), & `InstallSnapshot`:**
   * Only commit entries from `current_term` by quorum replication (dual quorum in joint consensus).
   * Never truncate existing log entries past incoming `AppendEntries` unless same-index term mismatch.
   * Compact when `last_applied - snapshot_index >= snapshot_threshold`, persisting `(snapshot_index, snapshot_term, kv, revision, leases, dedup, members, joint_old)` to `DiskStorage` and physically trimming `log`.

---

### 4. `debug_state()` Contract

`node.debug_state()` MUST return a dict containing at least these exact keys:

```python
{
    "node_id": str,
    "role": "follower" | "candidate" | "leader",
    "current_term": int,
    "voted_for": str | None,
    "commit_index": int,
    "last_applied": int,
    "last_log_index": int,
    "last_log_term": int,
    "snapshot_index": int,
    "snapshot_term": int,
    "log_length": int,        # in-memory log entries AFTER snapshot_index
    "members": list[str],     # sorted current members (union of C_old & C_new while in_joint is True)
    "in_joint": bool,         # True while C_{old,new} is active (before C_new is appended)
    "leader_id": str | None,
}
```

---

### 5. Self-Verification (Required)

Write a thorough `test_raft_kv.py` (`unittest`, stdlib only, using `sim.py`) verifying:
* Core Raft, linearizable reads, Pre-Vote isolation, `transfer_leader`, persistence-before-RPC, log compaction & snapshot restarts.
* **True Joint Consensus:** full cluster replacement `[n1,n2,n3] -> [n4,n5,n6]`, dual-quorum safety during split partitions, and uncommitted `C_{old,new}` rollback.
* **MVCC `txn` & Replicated TTL Leases:** atomic compare-then-else bank transfers, lease keepalive/revoke/auto-expiry across failovers & snapshots, and **±1,400 ms per-node clock-skew chaos** proving zero state-machine divergence.
* **50+ seed extreme chaos + linearizability sweep.**

Run your test suite via shell, fix all bugs, and report your results and key design decisions.
