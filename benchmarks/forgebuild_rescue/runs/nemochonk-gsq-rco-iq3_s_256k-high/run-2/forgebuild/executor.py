"""Dependency-correct sequential and parallel DAG execution."""

from __future__ import annotations

from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import Callable

from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus


class DAGExecutor:
    """Execute each target at most once, only after all in-order deps finish."""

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
    def _failed_outcome(name: str, exc: Exception) -> TargetOutcome:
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
        order_set = set(order)
        fail_fast = False
        for name in order:
            deps = [dep for dep in graph.targets[name].deps if dep in order_set]
            if any(dep in blocked for dep in deps):
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                )
                blocked.add(name)
                continue
            if fail_fast:
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="fail_fast"
                )
                blocked.add(name)
                continue
            try:
                outcome = run_one(name)
            except Exception as exc:
                outcome = self._failed_outcome(name, exc)
            outcomes[name] = outcome
            if outcome.status == TargetStatus.FAILED:
                blocked.add(name)
                if not keep_going:
                    fail_fast = True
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
        blocked: set[str] = set()
        scheduled: set[str] = set()
        in_flight: dict[Future[TargetOutcome], str] = {}
        fail_fast = False

        def deps_for(name: str) -> list[str]:
            # Deps outside a watch-mode subgraph are prepared by the engine.
            return [dep for dep in graph.targets[name].deps if dep in order_set]

        remaining = {name: len(deps_for(name)) for name in order}
        ready = deque(name for name in order if remaining[name] == 0)

        def skip_branch(start: str, reason: str = "upstream_failed") -> None:
            # Iterative propagation avoids recursion on deep dependency chains.
            stack = [(start, reason)]
            while stack:
                name, why = stack.pop()
                if name not in order_set or name in outcomes or name in scheduled:
                    continue
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason=why
                )
                blocked.add(name)
                stack.extend(
                    (child, "upstream_failed")
                    for child in graph.dependents.get(name, [])
                )

        with ThreadPoolExecutor(max_workers=workers) as pool:
            def schedule_ready() -> None:
                if fail_fast:
                    return
                # Only fill free worker slots.  Queuing the entire ready frontier
                # would prevent fail-fast from cancelling unstarted work.
                capacity = max(0, workers - len(in_flight))
                while capacity > 0 and ready:
                    name = ready.popleft()
                    if name in outcomes or name in scheduled:
                        continue
                    deps = deps_for(name)
                    if any(dep in blocked for dep in deps):
                        skip_branch(name)
                        continue
                    if not all(dep in completed for dep in deps):
                        continue
                    scheduled.add(name)
                    future = pool.submit(run_one, name)
                    in_flight[future] = name
                    capacity -= 1

            def note_success(name: str) -> None:
                completed.add(name)
                for child in graph.dependents.get(name, []):
                    if child not in order_set or child in outcomes or child in scheduled:
                        continue
                    remaining[child] -= 1
                    if remaining[child] == 0:
                        ready.append(child)

            schedule_ready()
            while in_flight:
                done, _ = wait(list(in_flight), return_when=FIRST_COMPLETED)
                for future in done:
                    name = in_flight.pop(future)
                    try:
                        outcome = future.result()
                    except Exception as exc:
                        outcome = self._failed_outcome(name, exc)
                    outcomes[name] = outcome
                    if outcome.status == TargetStatus.FAILED:
                        blocked.add(name)
                        if not keep_going:
                            fail_fast = True
                        for child in graph.dependents.get(name, []):
                            skip_branch(child)
                    else:
                        note_success(name)
                schedule_ready()

            # Fill every unstarted node so callers get a complete deterministic
            # result rather than a partial dictionary.
            for name in order:
                if name in outcomes:
                    continue
                deps = deps_for(name)
                if any(dep in blocked for dep in deps):
                    skip_branch(name)
                else:
                    reason = "fail_fast" if fail_fast else "dependency_not_ready"
                    outcomes[name] = TargetOutcome(
                        name=name, status=TargetStatus.SKIPPED, reason=reason
                    )
                    blocked.add(name)

        return {name: outcomes[name] for name in order if name in outcomes}
