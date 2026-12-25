"""DAG target execution engine (sequential and parallel).

Correctness guarantees:
- Each target runs at most once; a target starts only after ALL its
  dependencies (within the requested order) have completed successfully.
- keep_going=False: first failure aborts scheduling; unstarted targets
  become SKIPPED (in-flight targets are allowed to finish, their futures
  are awaited -- no hang).
- keep_going=True: independent branches complete; only transitive
  dependents of failed targets are SKIPPED.
"""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import Callable

from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus


class DAGExecutor:
    """Executes targets respecting dependency order."""

    def execute(
        self,
        graph: BuildGraph,
        order: list[str],
        run_one: Callable[[str], TargetOutcome],
        workers: int = 1,
        keep_going: bool = False,
    ) -> dict[str, TargetOutcome]:
        if workers <= 1:
            return self._execute_sequential(graph, order, run_one, keep_going)
        return self._execute_parallel(graph, order, run_one, workers, keep_going)

    def _execute_sequential(
        self,
        graph: BuildGraph,
        order: list[str],
        run_one: Callable[[str], TargetOutcome],
        keep_going: bool,
    ) -> dict[str, TargetOutcome]:
        outcomes: dict[str, TargetOutcome] = {}
        failed: set[str] = set()
        aborted = False
        for name in order:
            if aborted:
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                )
                failed.add(name)
                continue
            deps = graph.targets[name].deps
            if any(d in failed for d in deps):
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                )
                failed.add(name)
                continue
            try:
                outcome = run_one(name)
            except Exception as exc:  # defensive: run_one should not raise
                outcome = TargetOutcome(
                    name=name, status=TargetStatus.FAILED, error=str(exc), reason="execution_error"
                )
            outcomes[name] = outcome
            if outcome.status == TargetStatus.FAILED:
                failed.add(name)
                if not keep_going:
                    aborted = True
        return outcomes

    def _execute_parallel(
        self,
        graph: BuildGraph,
        order: list[str],
        run_one: Callable[[str], TargetOutcome],
        workers: int,
        keep_going: bool,
    ) -> dict[str, TargetOutcome]:
        order_set = set(order)
        # Dependency lists restricted to the requested subgraph
        deps_of = {
            name: [d for d in graph.targets[name].deps if d in order_set] for name in order
        }
        outcomes: dict[str, TargetOutcome] = {}
        completed: set[str] = set()
        failed: set[str] = set()
        scheduled: set[str] = set()
        in_flight: dict[Future[TargetOutcome], str] = {}
        pending: set[str] = set(order)
        aborted = False

        def mark_skipped(name: str) -> None:
            if name in outcomes or name in scheduled:
                return
            pending.discard(name)
            outcomes[name] = TargetOutcome(
                name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
            )
            failed.add(name)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            while pending or in_flight:
                # Schedule ready targets (all deps completed successfully)
                if not aborted:
                    ready = [
                        name
                        for name in order
                        if name in pending
                        and all(d in completed for d in deps_of[name])
                        and not any(d in failed for d in deps_of[name])
                    ]
                    for name in ready:
                        pending.discard(name)
                        scheduled.add(name)
                        in_flight[pool.submit(run_one, name)] = name
                # Mark targets whose dependency failed (keep_going: only
                # those; fail-fast: everything not yet started)
                if aborted:
                    for name in list(pending):
                        mark_skipped(name)
                else:
                    for name in list(pending):
                        if any(d in failed for d in deps_of[name]):
                            mark_skipped(name)
                            # Propagate skip to dependents immediately
                            # (they will also be caught by the loop, but
                            # marking now prevents scheduling races)
                            for dep_target in graph.dependents.get(name, []):
                                if dep_target in pending:
                                    mark_skipped(dep_target)
                if not in_flight:
                    if not pending:
                        break
                    # Should not happen (all pending blocked), but avoid
                    # infinite loop: mark remaining as skipped.
                    for name in list(pending):
                        mark_skipped(name)
                    continue
                done, _ = wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                for fut in done:
                    name = in_flight.pop(fut)
                    scheduled.discard(name)
                    try:
                        outcome = fut.result()
                    except Exception as exc:
                        outcome = TargetOutcome(
                            name=name,
                            status=TargetStatus.FAILED,
                            error=str(exc),
                            reason="execution_error",
                        )
                    outcomes[name] = outcome
                    if outcome.status == TargetStatus.FAILED:
                        failed.add(name)
                        if not keep_going:
                            aborted = True
                    elif outcome.status == TargetStatus.SKIPPED:
                        failed.add(name)
                    else:
                        completed.add(name)
        return outcomes
