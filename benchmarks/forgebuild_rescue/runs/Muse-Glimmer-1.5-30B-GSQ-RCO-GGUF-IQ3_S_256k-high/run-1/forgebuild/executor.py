"""DAG target execution engine (sequential and parallel).

Parallel scheduling is driven by a ready-set: a target is submitted exactly
once, only when every dependency in the requested order has completed
successfully.  Failures/skips propagate transitively; with
``keep_going=False`` in-flight work is drained, then every unstarted target
is marked SKIPPED (no hangs, no missing outcomes).
"""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor, wait, FIRST_COMPLETED
from typing import Callable

from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus


def _deps_in(graph: BuildGraph, name: str, order_set: set[str]) -> list[str]:
    return [d for d in graph.targets[name].deps if d in order_set]


class DAGExecutor:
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

    def _execute_sequential(self, graph, order, run_one, keep_going):
        outcomes: dict[str, TargetOutcome] = {}
        failed: set[str] = set()
        for idx, name in enumerate(order):
            if any(d in failed for d in graph.targets[name].deps):
                outcomes[name] = TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason="upstream_failed")
                failed.add(name)
                continue
            outcome = run_one(name)
            outcomes[name] = outcome
            if outcome.status == TargetStatus.FAILED:
                failed.add(name)
                if not keep_going:
                    for rest in order[idx + 1:]:
                        if rest not in outcomes:
                            outcomes[rest] = TargetOutcome(
                                name=rest, status=TargetStatus.SKIPPED, reason="upstream_failed"
                            )
                    break
        return outcomes

    def _execute_parallel(self, graph, order, run_one, workers, keep_going):
        order_set = set(order)
        outcomes: dict[str, TargetOutcome] = {}
        completed: set[str] = set()
        failed: set[str] = set()  # failed or skipped
        in_flight: dict[Future, str] = {}
        submitted: set[str] = set()
        abort = False

        def propagate_skip(start: str) -> None:
            """Mark transitive dependents of a failed/skipped target SKIPPED."""
            stack = list(graph.dependents.get(start, []))
            while stack:
                cur = stack.pop()
                if cur not in order_set or cur in outcomes or cur in submitted:
                    continue
                if any(d in failed for d in _deps_in(graph, cur, order_set)):
                    outcomes[cur] = TargetOutcome(
                        name=cur, status=TargetStatus.SKIPPED, reason="upstream_failed"
                    )
                    failed.add(cur)
                    stack.extend(graph.dependents.get(cur, []))

        def maybe_submit(name: str) -> None:
            if name in submitted or name in outcomes:
                return
            tdeps = _deps_in(graph, name, order_set)
            if any(d in failed for d in tdeps):
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                )
                failed.add(name)
                propagate_skip(name)
                return
            if all(d in completed for d in tdeps):
                submitted.add(name)
                in_flight[pool.submit(run_one, name)] = name

        with ThreadPoolExecutor(max_workers=workers) as pool:
            for name in order:
                if not _deps_in(graph, name, order_set):
                    maybe_submit(name)
            while in_flight:
                done, _ = wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                for fut in done:
                    name = in_flight.pop(fut)
                    try:
                        outcome = fut.result()
                    except Exception as exc:
                        outcome = TargetOutcome(
                            name=name, status=TargetStatus.FAILED, error=str(exc),
                            reason="execution_error",
                        )
                    outcomes[name] = outcome
                    if outcome.status == TargetStatus.FAILED:
                        failed.add(name)
                        propagate_skip(name)
                        if not keep_going and not abort:
                            abort = True
                            # Drain in-flight, then skip everything unstarted.
                            while in_flight:
                                d2, _ = wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                                for f2 in d2:
                                    n2 = in_flight.pop(f2)
                                    try:
                                        outcomes[n2] = f2.result()
                                    except Exception as exc:
                                        outcomes[n2] = TargetOutcome(
                                            name=n2, status=TargetStatus.FAILED,
                                            error=str(exc), reason="execution_error",
                                        )
                                    if outcomes[n2].status == TargetStatus.FAILED:
                                        failed.add(n2)
                                    else:
                                        completed.add(n2)
                            for rest in order:
                                if rest not in outcomes:
                                    outcomes[rest] = TargetOutcome(
                                        name=rest, status=TargetStatus.SKIPPED,
                                        reason="upstream_failed",
                                    )
                            return outcomes
                    elif outcome.status == TargetStatus.SKIPPED:
                        failed.add(name)
                    else:
                        completed.add(name)
                    if not abort:
                        for dep_target in graph.dependents.get(name, []):
                            maybe_submit(dep_target)
        # Any target never reached (should not happen, but be exhaustive).
        for name in order:
            if name not in outcomes:
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                )
        return outcomes
