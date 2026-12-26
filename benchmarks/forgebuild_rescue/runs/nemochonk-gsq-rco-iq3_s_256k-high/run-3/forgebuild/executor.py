"""Sequential and parallel DAG execution without duplicate scheduling."""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import Callable

from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus


_SUCCESS = {TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT}


class DAGExecutor:
    """Execute each selected target at most once, after all selected deps."""

    def execute(
        self,
        graph: BuildGraph,
        order: list[str],
        run_one: Callable[[str], TargetOutcome],
        workers: int = 1,
        keep_going: bool = False,
    ) -> dict[str, TargetOutcome]:
        if workers < 1:
            raise ValueError("workers must be at least 1")
        if workers == 1:
            return self._execute_sequential(graph, order, run_one, keep_going)
        return self._execute_parallel(graph, order, run_one, workers, keep_going)

    @staticmethod
    def _exception_outcome(name: str, exc: Exception) -> TargetOutcome:
        return TargetOutcome(
            name=name,
            status=TargetStatus.FAILED,
            error=str(exc),
            reason="execution_error",
        )

    def _execute_sequential(
        self,
        graph: BuildGraph,
        order: list[str],
        run_one: Callable[[str], TargetOutcome],
        keep_going: bool,
    ) -> dict[str, TargetOutcome]:
        outcomes: dict[str, TargetOutcome] = {}
        blocked: set[str] = set()
        aborted = False
        selected = set(order)
        for name in order:
            deps = [dep for dep in graph.targets[name].deps if dep in selected]
            if any(dep in blocked for dep in deps):
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                )
                blocked.add(name)
                continue
            if aborted:
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="fail_fast"
                )
                blocked.add(name)
                continue
            try:
                outcome = run_one(name)
            except Exception as exc:
                outcome = self._exception_outcome(name, exc)
            outcomes[name] = outcome
            if outcome.status not in _SUCCESS:
                blocked.add(name)
                if outcome.status == TargetStatus.FAILED and not keep_going:
                    aborted = True
        return {name: outcomes[name] for name in order if name in outcomes}

    def _execute_parallel(
        self,
        graph: BuildGraph,
        order: list[str],
        run_one: Callable[[str], TargetOutcome],
        workers: int,
        keep_going: bool,
    ) -> dict[str, TargetOutcome]:
        selected = set(order)
        outcomes: dict[str, TargetOutcome] = {}
        scheduled: set[str] = set()
        completed: set[str] = set()
        blocked: set[str] = set()
        in_flight: dict[Future[TargetOutcome], str] = {}
        aborted = False

        with ThreadPoolExecutor(max_workers=workers) as pool:
            while len(outcomes) < len(order):
                progressed = False
                # Scan in topological order.  A target is submitted only once,
                # and only after every selected dependency completed successfully.
                for name in order:
                    if name in outcomes or name in scheduled:
                        continue
                    deps = [dep for dep in graph.targets[name].deps if dep in selected]
                    if any(dep in blocked for dep in deps):
                        outcomes[name] = TargetOutcome(
                            name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                        )
                        blocked.add(name)
                        progressed = True
                        continue
                    if aborted:
                        outcomes[name] = TargetOutcome(
                            name=name, status=TargetStatus.SKIPPED, reason="fail_fast"
                        )
                        blocked.add(name)
                        progressed = True
                        continue
                    if all(dep in completed for dep in deps):
                        future = pool.submit(run_one, name)
                        scheduled.add(name)
                        in_flight[future] = name
                        progressed = True

                if in_flight:
                    done, _ = wait(list(in_flight), return_when=FIRST_COMPLETED)
                    for future in done:
                        name = in_flight.pop(future)
                        scheduled.discard(name)
                        try:
                            outcome = future.result()
                        except Exception as exc:
                            outcome = self._exception_outcome(name, exc)
                        outcomes[name] = outcome
                        if outcome.status in _SUCCESS:
                            completed.add(name)
                        else:
                            blocked.add(name)
                            if outcome.status == TargetStatus.FAILED and not keep_going:
                                aborted = True
                    continue

                if not progressed:
                    # This is only a defensive fallback for an invalid order;
                    # BuildGraph normally detects cycles before execution.
                    for name in order:
                        if name not in outcomes and name not in scheduled:
                            outcomes[name] = TargetOutcome(
                                name=name,
                                status=TargetStatus.SKIPPED,
                                reason="dependency_not_ready",
                            )
                            blocked.add(name)
                    break
        return {name: outcomes[name] for name in order if name in outcomes}
