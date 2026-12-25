"""DAG target execution engine (sequential and parallel).

Parallel execution guarantees:
- a target is submitted at most once (scheduled set),
- a target starts only after ALL its in-order deps have completed
  successfully,
- failed deps cause transitive dependents to be SKIPPED (keep_going),
- keep_going=False stops scheduling new work, drains in-flight work,
  then marks every unstarted target SKIPPED -- never hangs.
"""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import Callable

from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus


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

    def _execute_sequential(
        self,
        graph: BuildGraph,
        order: list[str],
        run_one: Callable[[str], TargetOutcome],
        keep_going: bool,
    ) -> dict[str, TargetOutcome]:
        outcomes: dict[str, TargetOutcome] = {}
        failed: set[str] = set()
        for name in order:
            deps = graph.targets[name].deps
            if any(d in failed for d in deps):
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                )
                failed.add(name)
                continue
            outcome = run_one(name)
            outcomes[name] = outcome
            if outcome.status == TargetStatus.FAILED:
                failed.add(name)
                if not keep_going:
                    break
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
        failed: set[str] = set()  # failed or skipped
        scheduled: set[str] = set()
        in_flight: dict[Future[TargetOutcome], str] = {}
        stop_scheduling = False

        def deps_of(name: str) -> list[str]:
            return [d for d in graph.targets[name].deps if d in order_set]

        def propagate_skips() -> bool:
            changed = False
            for name in order:
                if name in outcomes or name in scheduled:
                    continue
                if any(d in failed for d in deps_of(name)):
                    outcomes[name] = TargetOutcome(
                        name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                    )
                    failed.add(name)
                    changed = True
            return changed

        def try_schedule() -> None:
            if stop_scheduling:
                return
            for name in order:
                if name in outcomes or name in scheduled:
                    continue
                tdeps = deps_of(name)
                if any(d in failed for d in tdeps):
                    continue  # handled by propagate_skips
                if all(d in completed for d in tdeps):
                    scheduled.add(name)
                    in_flight[pool.submit(run_one, name)] = name

        with ThreadPoolExecutor(max_workers=workers) as pool:
            propagate_skips()
            try_schedule()
            while in_flight:
                done, _ = wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                for fut in done:
                    name = in_flight.pop(fut)
                    try:
                        outcome = fut.result()
                    except Exception as exc:
                        outcome = TargetOutcome(
                            name=name, status=TargetStatus.FAILED,
                            error=str(exc), reason="execution_error",
                        )
                    outcomes[name] = outcome
                    if outcome.status == TargetStatus.FAILED:
                        failed.add(name)
                        if not keep_going:
                            stop_scheduling = True
                    elif outcome.status == TargetStatus.SKIPPED:
                        failed.add(name)
                    else:
                        completed.add(name)
                # Cascade skips, then (if allowed) schedule ready work.
                while propagate_skips():
                    pass
                if not stop_scheduling:
                    try_schedule()
            # Fail-fast: cancel/skip everything never started.
            if stop_scheduling:
                for name in order:
                    if name not in outcomes:
                        reason = "upstream_failed" if any(d in failed for d in deps_of(name)) else "cancelled"
                        outcomes[name] = TargetOutcome(
                            name=name, status=TargetStatus.SKIPPED, reason=reason
                        )
            else:
                # Safety net: any leftover (should not happen) -> skip.
                for name in order:
                    if name not in outcomes:
                        outcomes[name] = TargetOutcome(
                            name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                        )
        return outcomes
