"""DAG target execution engine (sequential and parallel).

Correctness properties:

* A target is submitted to the pool at most once (``scheduled`` set), even on
  diamond graphs where several dependents complete in the same batch.
* A target only starts after *all* of its in-scope dependencies finished
  successfully.
* Failure of a target transitively skips every dependent (``SKIPPED``) while
  healthy branches keep building under ``keep_going=True``.
* ``keep_going=False`` fails fast: pending futures are cancelled, already
  running ones are drained (bounded by action duration, never a deadlock),
  and every remaining target receives a final ``SKIPPED`` outcome so the
  result always accounts for the whole requested subgraph.
"""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import Callable

from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus


def _failure_outcome(name: str, exc: BaseException) -> TargetOutcome:
    return TargetOutcome(
        name=name,
        status=TargetStatus.FAILED,
        error=str(exc),
        reason="execution_error",
    )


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

    # ------------------------------------------------------------------ #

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
        tainted: set[str] = set()
        for name in order:
            if aborted:
                outcomes[name] = TargetOutcome(
                    name=name,
                    status=TargetStatus.SKIPPED,
                    reason="upstream_failed" if set(graph.targets[name].deps) & tainted else "aborted",
                )
                continue
            deps = graph.targets[name].deps
            if any(d in failed for d in deps):
                outcomes[name] = TargetOutcome(
                    name=name,
                    status=TargetStatus.SKIPPED,
                    reason="upstream_failed",
                )
                failed.add(name)
                continue
            outcome = run_one(name)
            outcomes[name] = outcome
            if outcome.status == TargetStatus.FAILED:
                failed.add(name)
                if not keep_going:
                    aborted = True
                    tainted = self._tainted_set(graph, failed)
        return outcomes

    @staticmethod
    def _tainted_set(graph: BuildGraph, failed: set[str]) -> set[str]:
        """Failed targets plus all their transitive dependents."""
        tainted = set(failed)
        stack = list(failed)
        while stack:
            cur = stack.pop()
            for dep_target in graph.dependents.get(cur, []):
                if dep_target not in tainted:
                    tainted.add(dep_target)
                    stack.append(dep_target)
        return tainted

    def _remaining_outcome(self, graph: BuildGraph, name: str, tainted: set[str]) -> TargetOutcome:
        """Outcome for a target that never got to run after a fail-fast abort."""
        reason = "upstream_failed" if set(graph.targets[name].deps) & tainted else "aborted"
        return TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason=reason)

    # ------------------------------------------------------------------ #

    def _execute_parallel(
        self,
        graph: BuildGraph,
        order: list[str],
        run_one: Callable[[str], TargetOutcome],
        workers: int,
        keep_going: bool,
    ) -> dict[str, TargetOutcome]:
        order_set = set(order)
        outcomes: dict[str, TargetOutcome] = {}
        completed: set[str] = set()
        failed: set[str] = set()
        scheduled: set[str] = set()
        in_flight: dict[Future[TargetOutcome], str] = {}

        def skip_subtree(name: str) -> None:
            """Mark all unscheduled dependents of ``name`` SKIPPED."""
            stack = [name]
            while stack:
                cur = stack.pop()
                for dep_target in graph.dependents.get(cur, []):
                    if dep_target in outcomes or dep_target in scheduled:
                        continue
                    outcomes[dep_target] = TargetOutcome(
                        name=dep_target,
                        status=TargetStatus.SKIPPED,
                        reason="upstream_failed",
                    )
                    failed.add(dep_target)
                    stack.append(dep_target)

        def schedule(name: str) -> None:
            if name in scheduled or name in outcomes:
                return
            tdeps = [d for d in graph.targets[name].deps if d in order_set]
            if any(d in failed for d in tdeps):
                outcomes[name] = TargetOutcome(
                    name=name,
                    status=TargetStatus.SKIPPED,
                    reason="upstream_failed",
                )
                failed.add(name)
                skip_subtree(name)
                return
            if all(d in completed for d in tdeps):
                scheduled.add(name)
                in_flight[pool.submit(run_one, name)] = name

        with ThreadPoolExecutor(max_workers=workers) as pool:
            for name in order:
                schedule(name)

            fail_fast = False
            tainted: set[str] = set()
            while in_flight and not fail_fast:
                done, _ = wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                for fut in done:
                    name = in_flight.pop(fut)
                    try:
                        outcome = fut.result()
                    except Exception as exc:  # pragma: no cover - defensive
                        outcome = _failure_outcome(name, exc)
                    outcomes[name] = outcome
                    if outcome.status == TargetStatus.FAILED:
                        failed.add(name)
                        if not keep_going:
                            fail_fast = True
                            tainted = self._tainted_set(graph, failed)
                            break
                        skip_subtree(name)
                    else:
                        completed.add(name)
                        for dep_target in graph.dependents.get(name, []):
                            schedule(dep_target)

            if fail_fast:
                # Cancel everything not yet started; drain what is running so
                # their outcomes are recorded, then account for the rest.
                for fut in list(in_flight.keys()):
                    fut.cancel()
                while in_flight:
                    done, _ = wait(list(in_flight.keys()))
                    for fut in done:
                        name = in_flight.pop(fut)
                        if fut.cancelled():
                            continue
                        try:
                            outcomes[name] = fut.result()
                        except Exception as exc:  # pragma: no cover - defensive
                            outcomes[name] = _failure_outcome(name, exc)
                # Recompute with any additional failures drained above.
                tainted = self._tainted_set(graph, failed)
                for name in order:
                    if name not in outcomes:
                        outcomes[name] = self._remaining_outcome(graph, name, tainted)

        return outcomes
