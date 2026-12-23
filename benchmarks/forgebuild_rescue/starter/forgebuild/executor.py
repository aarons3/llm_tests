"""DAG target execution engine (sequential and parallel)."""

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
        for name in order:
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
        failed: set[str] = set()
        in_flight: dict[Future[TargetOutcome], str] = {}

        with ThreadPoolExecutor(max_workers=workers) as pool:
            # Kick off targets with no dependencies
            for name in order:
                deps = [d for d in graph.targets[name].deps if d in order_set]
                if not deps:
                    fut = pool.submit(run_one, name)
                    in_flight[fut] = name

            while in_flight:
                done, _ = wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                for fut in done:
                    name = in_flight.pop(fut)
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
                            # Stop scheduling further work
                            return outcomes
                    else:
                        completed.add(name)

                    # Schedule dependents whose dependencies appear ready
                    for dep_target in graph.dependents.get(name, []):
                        if dep_target not in order_set:
                            continue
                        if dep_target in outcomes:
                            continue
                        tdeps = [d for d in graph.targets[dep_target].deps if d in order_set]
                        if any(d in failed for d in tdeps):
                            outcomes[dep_target] = TargetOutcome(
                                name=dep_target,
                                status=TargetStatus.SKIPPED,
                                reason="upstream_failed",
                            )
                            failed.add(dep_target)
                        elif all(d in completed for d in tdeps):
                            nfut = pool.submit(run_one, dep_target)
                            in_flight[nfut] = dep_target
        return outcomes
