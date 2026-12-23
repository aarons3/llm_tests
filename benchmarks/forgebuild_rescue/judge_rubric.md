# LLM-as-Judge Evaluation Rubric — ForgeBuild Rescue & Evolution (Optional)

Use this optional rubric alongside the 44-test automated hidden grader (`grader.py`) when doing deep blind code-quality audits between top-scoring runs.

Score each of the 5 dimensions from **0 to 5** (**25 points total**) and save results to `benchmarks/forgebuild_rescue/runs/judge_scores.json`.

---

## Scoring Dimensions (0–5 Each, 25 Points Total)

### 1. Root-Cause Investigation Depth (0–5)
- **5:** Found and fixed *all* subtle interacting root causes across `hasher.py`, `sandbox.py`, `executor.py`, `cas.py`, `graph.py`, `remote_cache.py`, `lockfile.py`, and `engine.py` — zero band-aids.
- **3–4:** Fixed primary symptoms and most root causes, with 1–2 subtle edge-case misses (e.g., partial atomic writes, non-transitively-skipped dependents, or subtle cache-key collision edge cases).
- **1–2:** Narrow symptom patches leaving structural flaws intact.
- **0:** Did not diagnose core issues or broke core functionality.

### 2. Concurrency, Atomicity & Resilience Engineering (0–5)
- **5:** Thread-safe CAS & action cache (atomic `mkstemp` + `fsync` + `os.replace`, batched/deferred index flush rather than O(V^2) per-target writes), race-free parallel DAG scheduler (exact single execution on diamonds, clean fail-fast and `keep_going` propagation), and rock-solid remote/local corruption recovery.
- **3–4:** Mostly safe and well-synchronized with minor rough edges (e.g., coarse locking or slightly noisy error handling).
- **1–2:** Fragile locking, non-atomic writes, or brittle error recovery.
- **0:** Broken under parallel execution or faults.

### 3. Feature Design Judgment (Tickets #5 & #6) (0–5)
- **5:** Thoughtful, coherent `explain()` diagnostics distinguishing exact invalidation causes, atomic lockfile verification with accurate drift/blob reporting and GC pin integration, atomic blobs-before-action remote push & verified pull, and truly read-only `stats()` — with 100% backwards compatibility.
- **3–4:** Solid implementations with minor gaps in explainability granularity or lockfile/remote edge cases.
- **1–2:** Minimal or awkward feature stubs.
- **0:** Ignored Tickets #5/#6.

### 4. Self-Verification & Adversarial Testing Rigor (0–5)
- **5:** Built a fast, deterministic, zero-warning (`-W error`) test suite proving same-second edits, transitive invalidation, parallel diamond single-execution, CAS bit-flip self-healing, remote outages, 1,200-deep chains, 2,000-target warm rebuild performance, and randomized incremental-vs-clean differential fuzzing.
- **3–4:** Strong test additions covering most tickets, missing 1–2 adversarial or differential stress scenarios.
- **1–2:** Minimal additions beyond `test_smoke.py`.
- **0:** No meaningful tests added or own tests fail.

### 5. `DESIGN_NOTES.md` Clarity & Architecture Maintainability (0–5)
- **5:** Clean separation of concerns across the 12 modules, idiomatic Windows-safe stdlib Python, and crisp honest `DESIGN_NOTES.md` detailing root causes, tradeoffs, edge cases, and before/after 2,000-target benchmarks.
- **3–4:** Clean codebase and solid notes with minor omissions or bloated `engine.py`.
- **1–2:** Sparse notes or messy coupling.
- **0:** Missing or inaccurate.
