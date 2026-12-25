"""DAG target execution engine (sequential and parallel) — Ticket #2 fixes.

- Each target is scheduled exactly once (a `scheduled` set plus a
  `remaining_deps` counter prevents the diamond double-submit race).
- Failures cascade: transitive dependents of a FAILED or SKIPPED target are
  marked SKIPPED deterministically, while independent branches run to
  completion under keep_going=True.
- keep_going=False stops scheduling, cancels queued work, waits only for
  in-flight targets, and fills every remaining target with SKIPPED — no hangs,
  no missing outcomes.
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
        outcomes = (
            self._execute_sequential(graph, order, run_one, keep_going)
            if workers <= 1
            else self._execute_parallel(graph, order, run_one, workers, keep_going)
        )
        # Contract: every requested target gets a terminal outcome.
        for name in order:
            outcomes.setdefault(
                name,
                TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason="cancelled"),
            )
        return {name: outcomes[name] for name in order}

    def _deps_in_scope(self, graph: BuildGraph, name: str, order_set: set[str]) -> list[str]:
        return [d for d in graph.targets[name].deps if d in order_set]

    def _execute_sequential(
        self,
        graph: BuildGraph,
        order: list[str],
        run_one: Callable[[str], TargetOutcome],
        keep_going: bool,
    ) -> dict[str, TargetOutcome]:
        outcomes: dict[str, TargetOutcome] = {}
        failed: set[str] = set()
        cancelled = False
        for name in order:
            deps = self._deps_in_scope(graph, name, set(order))
            if any(d in failed for d in deps):
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                )
                failed.add(name)
                continue
            if cancelled:
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="cancelled"
                )
                continue
            outcome = run_one(name)
            outcomes[name] = outcome
            if outcome.status == TargetStatus.FAILED:
                failed.add(name)
                if not keep_going:
                    cancelled = True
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
        outcomes: dict[str, TargetOutcome] = {}
        completed: set[str] = set()
        failed: set[str] = set()
        scheduled: set[str] = set()
        ready: list[str] = []
        remaining_deps: dict[str, int] = {}
        in_flight: dict[Future[TargetOutcome], str] = {}
        stop_scheduling = False

        def cascade_skip(name: str) -> None:
            # Deterministically skip transitive dependents of any failed/skipped
            # target; independent dependents are untouched and keep building.
            stack = list(graph.dependents.get(name, []))
            while stack:
                dep = stack.pop()
                if dep not in order_set or dep in outcomes or dep in scheduled:
                    continue
                outcomes[dep] = TargetOutcome(
                    name=dep, status=TargetStatus.SKIPPED, reason="upstream_failed"
                )
                failed.add(dep)
                stack.extend(graph.dependents.get(dep, []))

        with ThreadPoolExecutor(max_workers=workers) as pool:
            for name in order:
                ndeps = self._deps_in_scope(graph, name, order_set)
                remaining_deps[name] = len(ndeps)
                if not ndeps:
                    ready.append(name)

            while True:
                if not stop_scheduling:
                    while ready:
                        name = ready.pop(0)
                        if name in outcomes or name in scheduled:
                            continue
                        scheduled.add(name)
                        in_flight[pool.submit(run_one, name)] = name
                if not in_flight:
                    break
                done, _pending = wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                for fut in done:
                    name = in_flight.pop(fut)
                    if fut.cancelled():
                        outcomes[name] = TargetOutcome(
                            name=name, status=TargetStatus.SKIPPED, reason="cancelled"
                        )
                        continue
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
                    if outcome.status in (TargetStatus.FAILED, TargetStatus.SKIPPED):
                        failed.add(name)
                        if outcome.status == TargetStatus.FAILED and not keep_going:
                            stop_scheduling = True
                            for f in in_flight:
                                f.cancel()
                    else:
                        completed.add(name)
                        for dependent in graph.dependents.get(name, []):
                            if (
                                dependent in order_set
                                and dependent not in outcomes
                                and dependent not in scheduled
                            ):
                                remaining_deps[dependent] -= 1
                                if remaining_deps[dependent] <= 0:
                                    ready.append(dependent)
                    if name in failed and not stop_scheduling:
                        cascade_skip(name)
        return outcomes
