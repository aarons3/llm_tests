"""Deterministic sequential and parallel DAG execution."""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import Callable

from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus


class DAGExecutor:
    """Execute each target at most once and explicitly account for every node."""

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

    @staticmethod
    def _skipped(name: str, reason: str) -> TargetOutcome:
        return TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason=reason)

    def _execute_sequential(
        self,
        graph: BuildGraph,
        order: list[str],
        run_one: Callable[[str], TargetOutcome],
        keep_going: bool,
    ) -> dict[str, TargetOutcome]:
        outcomes: dict[str, TargetOutcome] = {}
        blocked: set[str] = set()
        order_set = set(order)
        cancelled = False
        for name in order:
            deps = [d for d in graph.targets[name].deps if d in order_set]
            if any(d in blocked for d in deps):
                outcomes[name] = self._skipped(name, "upstream_failed")
                blocked.add(name)
                continue
            if cancelled:
                outcomes[name] = self._skipped(name, "cancelled")
                continue
            try:
                outcome = run_one(name)
            except Exception as exc:  # a callback must not strand the DAG
                outcome = TargetOutcome(
                    name=name, status=TargetStatus.FAILED, error=str(exc), reason="execution_error"
                )
            outcomes[name] = outcome
            if outcome.status in (TargetStatus.FAILED, TargetStatus.SKIPPED):
                blocked.add(name)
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
        deps = {
            name: {d for d in graph.targets[name].deps if d in order_set}
            for name in order
        }
        outcomes: dict[str, TargetOutcome] = {}
        completed: set[str] = set()
        blocked: set[str] = set()
        scheduled: set[str] = set()
        in_flight: dict[Future[TargetOutcome], str] = {}
        abort = False

        def propagate_blocked() -> None:
            changed = True
            while changed:
                changed = False
                for name in order:
                    if name in outcomes or name in scheduled or name in blocked:
                        continue
                    if any(dep in blocked for dep in deps[name]):
                        outcomes[name] = self._skipped(name, "upstream_failed")
                        blocked.add(name)
                        changed = True

        def submit_ready(pool: ThreadPoolExecutor) -> None:
            for name in order:
                if name in outcomes or name in scheduled or name in blocked:
                    continue
                if deps[name].issubset(completed):
                    future = pool.submit(run_one, name)
                    in_flight[future] = name
                    scheduled.add(name)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            submit_ready(pool)
            while in_flight:
                done, _ = wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                for future in done:
                    name = in_flight.pop(future)
                    scheduled.discard(name)
                    try:
                        outcome = future.result()
                    except Exception as exc:
                        outcome = TargetOutcome(
                            name=name,
                            status=TargetStatus.FAILED,
                            error=str(exc),
                            reason="execution_error",
                        )
                    outcomes[name] = outcome
                    if outcome.status == TargetStatus.FAILED:
                        blocked.add(name)
                        if not keep_going:
                            abort = True
                    elif outcome.status == TargetStatus.SKIPPED:
                        blocked.add(name)
                    else:
                        completed.add(name)

                propagate_blocked()
                if not abort:
                    submit_ready(pool)

            # Fail-fast permits already-running work to finish, but never starts
            # more work.  Drain those futures before constructing the result.
            if abort:
                for name in order:
                    if name in outcomes or name in scheduled:
                        continue
                    reason = "upstream_failed" if any(d in blocked for d in deps[name]) else "cancelled"
                    outcomes[name] = self._skipped(name, reason)
                    blocked.add(name)
        return {name: outcomes[name] for name in order if name in outcomes}
