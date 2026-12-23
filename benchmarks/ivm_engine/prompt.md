You are in an empty working directory. Using only the Python 3 standard library, build and verify a high-performance **Incremental View Maintenance (IVM) Engine** (`ivm_engine.py`) that maintains arbitrary DAGs of relational materialized views incrementally in $O(\Delta)$ work per mutation batch rather than recomputing views from scratch.

Create `ivm_engine.py` exporting the exact public symbols and behavior below.

---

### 0. Public Exports & Exceptions

Export all of: `IVMEngine`, `IVMError`, `SchemaError`, `ConstraintError`, `DependencyError`.

* `IVMError(Exception)` — base exception.
* `SchemaError(IVMError)` — invalid table/view name, duplicate table/view, unknown table/view/column, invalid operator/expression/predicate, column-name collision in join, invalid `order_by`/`limit`/`k`, or schema mismatch in `union_all` / `recursive_union`.
* `ConstraintError(IVMError)` — duplicate primary key on insert, missing/unknown primary key on update or delete, missing primary key value or `None` primary key on insert, or attempting to modify a row's primary key column via update.
* `DependencyError(IVMError)` — attempting to drop a view that another view still depends on.

---

### 1. Base Tables & Atomic Batches

* `engine = IVMEngine()`
* `engine.create_table(name: str, columns: list[str], primary_key: str) -> None`
  * Raises `SchemaError` if `name` is empty or already exists (as a table or view), `columns` is empty or has duplicates, or `primary_key` is not in `columns`.
* `engine.table_columns(name: str) -> list[str]` / `engine.view_columns(name: str) -> list[str]`
  * Return the ordered list of output column names for the given table or view (raise `SchemaError` if unknown).
* `engine.apply_batch(ops: list[tuple]) -> int`
  * The engine starts at batch version `0` before any batch is applied. Each committed `apply_batch()` increments the version by `1` and returns the new version (so the **first committed batch returns `1`**, the second returns `2`, etc. — even if `ops` is empty).
  * Supported operations in `ops`:
    1. `("insert", table: str, row: dict[str, Any])`:
       * Unknown columns raise `SchemaError`. Missing non-PK columns default to `None`.
       * Primary key must be present and non-`None` (else `ConstraintError`).
       * If a row with that PK already exists (considering prior ops in the same batch), raise `ConstraintError`.
    2. `("update", table: str, pk: Any, updates: dict[str, Any])`:
       * Unknown columns raise `SchemaError`.
       * If `pk` does not currently exist (considering prior ops in the same batch), raise `ConstraintError`.
       * If `primary_key` is in `updates` with a value `!= pk`, raise `ConstraintError`.
    3. `("delete", table: str, pk: Any)`:
       * If `pk` does not currently exist (considering prior ops in the same batch), raise `ConstraintError`.
    * Any unknown operation tuple/tag raises `SchemaError`.
  * **Atomicity:** If ANY operation in `ops` fails, raise the appropriate exception and leave ALL base tables, ALL materialized views, the batch version, and ALL subscribers completely untouched (zero partial state, zero subscriber notifications).
  * **Intra-batch Semantics:** Operations in `ops` execute sequentially against base tables, and **all views update atomically for the net batch transition** (e.g., insert+update+delete same PK in one batch = zero net change; mutating both sides of a join or multiple branches of a diamond DAG in one batch produces the exact post-batch state with zero double-counting or drift).
  * **Defensive Copying:** Mutating input dicts after `apply_batch()` (or mutating dicts returned by `query_view()` / subscriber callbacks) must never corrupt internal state.

---

### 2. Composable Materialized Views (9-Operator Relational Algebra)

* `engine.create_view(name: str, spec: dict[str, Any]) -> None`
  * Raises `SchemaError` if `name` is empty, already exists, references unknown sources/columns, has invalid syntax, or causes column collisions.
  * Views may read from base tables OR other existing views, forming an arbitrary acyclic DAG (including multi-level chains, self-joins, and diamond DAGs).
  * If sources already contain rows when `create_view` is called, the view MUST be immediately materialized with exact current results.
* `engine.drop_view(name: str) -> None`
  * Raises `SchemaError` if unknown view; `DependencyError` if any other view depends on it. Detaches cleanly from upstream sources and removes subscriptions.

**Type-safe value equality everywhere:** `bool` is distinct from `int`/`float` (`True != 1`, `False != 0`), while `int` and `float` compare numerically (`1 == 1.0`, `-0.0 == 0.0`).

**Standard ordering rule (used by `query_view`, `window`, and `top_k`):**
* Sort by each `(col, direction)` in `order_by` (`direction` is `"ASC"` or `"DESC"`, case-insensitive).
* `None` sorts **LAST** in `"ASC"` and **FIRST** in `"DESC"`.
* Break ties deterministically by all remaining source/view columns in schema order ascending (`None` last).

Every view `spec` is a dict with `"op"` set to one of the **9 operators** below:

#### 2.1 `filter`
```python
{"op": "filter", "source": "<table_or_view>", "where": [(col, pred_op, val), ...]}
```
* Preserves columns and bag multiplicities for rows satisfying ALL (AND-ed) predicates in `where`.
* Valid `pred_op`: `"="`, `"!="`, `"<"`, `"<="`, `">"`, `">="`, `"IN"`, `"IS NULL"`, `"IS NOT NULL"` (unknown op or non-iterable `val` on `"IN"` raises `SchemaError`).
* **SQL NULL semantics:** If a row's column value is `None`, `"="`, `"!="`, `"<"`, `"<="`, `">"`, `">="`, and `"IN"` ALL evaluate to `False`. Only `"IS NULL"` matches `None`; `"IS NOT NULL"` matches non-`None`. Comparing non-`None` against `val=None` with `"="`/`"!="`/`"<"`/`"<="`/`">"`/`">="` evaluates to `False`.

#### 2.2 `project`
```python
{"op": "project", "source": "<table_or_view>", "columns": {out_col: expr, ...}}
```
* Preserves bag multiplicity. `columns` must be a non-empty dict.
* Supported `expr` forms:
  * `"col_name"` (shorthand for `("col", "col_name")`)
  * `("col", col_name)` | `("lit", value)`
  * `("add", e1, e2)` | `("sub", e1, e2)` | `("mul", e1, e2)` | `("div", e1, e2)` — `None` operand -> `None`; `"div"` by `0` -> `None`, else float `a / b`.
  * `("coalesce", e1, e2, ...)` — first non-`None` operand, else `None` (>= 1 arg).

#### 2.3 `distinct`
```python
{"op": "distinct", "source": "<table_or_view>"}
```
* Collapses any row with source multiplicity `>= 1` to output multiplicity `1` (and `0` when source multiplicity drops back to `0`).

#### 2.4 `join` (`inner`, `left`, `semi`, `anti`)
```python
{
    "op": "join",
    "left": "<table_or_view>",
    "right": "<table_or_view>",
    "on": [(left_col, right_col), ...],
    "how": "inner" | "left" | "semi" | "anti",  # defaults to "inner"
    "left_prefix": "l_",                         # defaults to ""
    "right_prefix": "r_",                        # defaults to ""
}
```
* `on` is a non-empty list of `(left_col, right_col)` pairs. Self-joins (`left == right`) ARE allowed.
* Two rows match iff for every `(lc, rc)` in `on`, both values are non-`None` and equal (type-safe).
* Output schema & bag multiplicity by `how`:
  * `"inner"`: columns `[left_prefix + c for c in left_cols] + [right_prefix + c for c in right_cols]` (collisions raise `SchemaError`). Matching pair emits multiplicity $m_L \times m_R$.
  * `"left"`: same columns as `"inner"`. Matched left rows emit pairs ($m_L \times m_R$); unmatched left rows (including those with any `None` join key) emit left row padded with `None` for all right columns ($m_L$).
  * `"semi"`: output columns are `[left_prefix + c for c in left_cols]` ONLY (right columns are NOT included). Emits each left row with its exact left bag multiplicity $m_L$ iff **at least 1** right row matches its join key (regardless of how many right rows match!). Left rows with any `None` join key NEVER match and are NOT emitted.
  * `"anti"`: output columns are `[left_prefix + c for c in left_cols]` ONLY. Emits each left row with its exact left bag multiplicity $m_L$ iff **ZERO** right rows match its join key (left rows with any `None` join key match 0 right rows and therefore ARE emitted!).

#### 2.5 `aggregate`
```python
{
    "op": "aggregate",
    "source": "<table_or_view>",
    "group_by": [col, ...],                          # [] for global aggregate
    "aggs": {out_col: (func, col_or_star), ...},     # non-empty dict
    "having": [(out_col, pred_op, val), ...] | None, # optional
}
```
* Output columns: `list(group_by) + list(aggs.keys())`. Duplicate names raise `SchemaError`.
* `None` values in `group_by` columns group together.
* Functions (case-insensitive): `("COUNT", "*")`, `("COUNT", col)`, `("SUM", col)`, `("AVG", col)`, `("MIN", col)`, `("MAX", col)`. Non-`"*"` aggregates ignore `None` (`COUNT(col)` returns `0`, others return `None` when all values in group are `None`).
* Empty-group semantics: non-empty `group_by` drops groups when `COUNT("*") == 0`; global `group_by == []` ALWAYS produces 1 pre-`having` row even when source is empty.
* `having` predicates filter the aggregated rows dynamically.

#### 2.6 `union_all`
```python
{"op": "union_all", "sources": ["<t_or_v1>", "<t_or_v2>", ...]}
```
* Requires `>= 2` sources with the exact same ordered column names. Sums multiplicities across `sources`.

#### 2.7 `recursive_union` *(Incremental Fixed-Point / DRed with Cycles!)*
```python
{
    "op": "recursive_union",
    "base": "<table_or_view>",
    "step_right": "<table_or_view>",
    "on": [(rec_col, step_col), ...],
    "project": {out_col: expr, ...},   # MUST produce exact same ordered columns as `base`!
    "rec_prefix": "rec_",              # optional, defaults to "rec_"
    "step_prefix": "step_",            # optional, defaults to "step_"
    "max_iterations": 1000,            # optional safety limit (default 1000)
}
```
* Computes the **set fixed point** (distinct rows, output multiplicity `1` per reachable row) defined inductively by:
  * Base case: every distinct row in `base` is in $R$.
  * Recursive step: for every row $r \in R$ and every row $s \in \text{step\_right}$ matching on `on` (non-`None` equality), construct the combined row with `{rec_prefix + c: r[c]}` and `{step_prefix + c: s[c]}` and evaluate `project` (using the same `expr` syntax as `project`) to yield a derived row $r' \in R$.
  * `list(project.keys())` MUST equal the exact ordered column list of `base` (else `SchemaError`). `rec_prefix + c` and `step_prefix + c` must not collide (else `SchemaError`).
* **CRITICAL — Cyclic Graphs & DRed (Delete-and-Rederive):**
  * Graphs defined by `step_right` MAY contain cycles (including self-loops and multi-node cycles `A -> B -> C -> A`)!
  * Insertion of new base rows or edges must converge cleanly to the fixed point without infinite loops.
  * **Deletion** of base rows or edges MUST handle self-supporting cycles properly! If `base={A}` and edges are `{A->B, B->A}`, deleting `A` from `base` MUST retract **both** `A` and `B` (naive reference counting fails here because `A` and `B` support each other!). Conversely, if another valid derivation path from `base` still reaches `B`, `B` (and anything reachable from `B`) MUST remain in $R$!
  * Maintain incrementally (e.g., via DRed — over-delete affected downstream subgraph from deleted facts, then re-derive any over-deleted facts still supported by remaining facts — NOT full recomputation of the entire graph on every single edge change!).

#### 2.8 `window` *(Incremental Partitioned Window Functions)*
```python
{
    "op": "window",
    "source": "<table_or_view>",
    "partition_by": [col, ...],                  # may be [] for single global partition
    "order_by": [(col, "ASC" | "DESC"), ...],    # non-empty list
    "windows": {
        out_col: (func, col_or_none),            # non-empty dict
    },
}
```
* Output columns: `list(source_cols) + list(windows.keys())` (duplicate names raise `SchemaError`).
* Preserves exact bag multiplicity of `source` (if two identical source rows fall in the same partition, both appear in the output with consecutive `ROW_NUMBER`s, equal `RANK`/`DENSE_RANK`, etc.).
* Rows within each partition (`None` values in `partition_by` group together) are ordered by `order_by` using the standard ordering rule (with tie-breaking by remaining source columns ASC, `None` last).
* Supported window `func` (case-insensitive):
  * `("ROW_NUMBER", None)`: 1-based position (`1, 2, 3, ...`) within the ordered partition.
  * `("RANK", None)`: 1-based competition rank — rows with identical `order_by` key values share the same rank, with gaps after ties (e.g., `1, 1, 3, 4`).
  * `("DENSE_RANK", None)`: 1-based dense rank — peers share rank with no gaps (e.g., `1, 1, 2, 3`).
  * `("RUNNING_SUM", col)`: cumulative sum of non-`None` values of `col` from row `1` up to and including the current row in partition order (`None` if all values up to current row are `None`).
  * `("LAG", col)`: value of `col` in the immediately preceding row in partition order (`None` for the first row of the partition).
  * `("LEAD", col)`: value of `col` in the immediately following row in partition order (`None` for the last row of the partition).
* Must maintain per-partition state so mutating a row in 1 partition ONLY updates that partition (never recomputing untouched partitions!).

#### 2.9 `top_k` *(Incremental Partitioned Top-K)*
```python
{
    "op": "top_k",
    "source": "<table_or_view>",
    "partition_by": [col, ...],                  # may be [] for global Top-K
    "order_by": [(col, "ASC" | "DESC"), ...],    # non-empty list
    "k": int,                                    # must be int >= 0 (else SchemaError)
}
```
* Output columns are identical to `source`.
* Within each partition, retains the first `k` rows (counting bag multiplicity!) according to `order_by` (standard ordering + deterministic tie-break by remaining source columns ASC).
* Must maintain incrementally so deleting the current `#1` row from a 30,000-row global partition (`partition_by=[]`, `k=10`) promotes `#11` into the Top-10 in $O(\log N)$ (e.g., lazy-deletion heap or sorted structure — NOT sorting 30,000 rows per delta!).

---

### 3. Querying Views & Delta Subscriptions

* `engine.query_view(name: str, order_by: list[tuple[str, str]] | None = None, limit: int | None = None) -> list[dict[str, Any]]`
  * Raises `SchemaError` if unknown view, invalid `order_by`, or `limit < 0`.
  * Returns fresh dict copies representing the view's current materialized bag (a row with multiplicity $m$ appears $m$ times).
* `engine.subscribe(view_name: str, callback: Callable[[str, list[tuple[int, dict[str, Any]]]], None]) -> int`
  * Raises `SchemaError` if unknown view.
  * Fires **exactly once per committed batch** per view whose net delta is non-empty, in valid topological order (upstream before downstream), passing fully coalesced `(weight, fresh_row_dict)` pairs (`weight != 0`, no duplicate row signatures).
* `engine.unsubscribe(sub_id: int) -> None` (raises `KeyError` if unknown).

---

### 4. Performance Requirements (Genuine $O(\Delta)$ Maintenance)

Your engine will be stress-tested on large tables with 500–1,000 consecutive single-row `apply_batch()` mutations across:
* 50,000-row Filter + Project + Distinct and Global `MIN`/`MAX` extreme deletions
* 30,000-row Inner, Left, Semi, and Anti Joins (including frequent NULL-padding flips and 3-way joins)
* 2,000-node Cyclic/DAG `recursive_union` graphs with 300 single-edge insertions/deletions
* 20,000-row `window` views across 500 partitions with 1,000 single-row partition mutations
* 30,000-row global `top_k` (`k=10`) with 1,000 consecutive deletions of the exact `#1` row!

---

### 5. Self-Verification (Required)

Write a thorough `test_ivm_engine.py` (`unittest`, stdlib only) covering all 9 operators, cyclic DRed deletions (self-supporting cycles & alternate paths), partitioned window functions, semi/anti-joins, Top-K #1-deletion promotion, diamond DAG coalesced notifications, atomic rollbacks, a **randomized differential oracle test across all 9 operators**, and **scale benchmarks** proving $O(\Delta)$ performance. Run the suite, fix all bugs, and report your results and key design decisions.
