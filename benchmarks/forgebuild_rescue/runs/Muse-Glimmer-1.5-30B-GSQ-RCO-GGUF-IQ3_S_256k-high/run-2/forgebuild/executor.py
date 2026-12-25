"""DAG target execution engine (sequential and parallel, race-free)."""
from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import Callable

from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus


class DAGExecutor:
    def execute(self, graph, order, run_one, workers: int = 1, keep_going: bool = False):
        if workers <= 1:
            return self._execute_sequential(graph, order, run_one, keep_going)
        return self._execute_parallel(graph, order, run_one, workers, keep_going)

    def _execute_sequential(self, graph, order, run_one, keep_going):
        outcomes: dict[str, TargetOutcome] = {}
        failed: set[str] = set()
        fail_fast = False
        for name in order:
            if fail_fast:
                outcomes[name] = TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason="fail_fast")
                continue
            deps = graph.targets[name].deps
            if any(d in failed for d in deps):
                outcomes[name] = TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason="upstream_failed")
                failed.add(name)
                continue
            try:
                outcome = run_one(name)
            except Exception as exc:
                outcome = TargetOutcome(name=name, status=TargetStatus.FAILED, error=str(exc), reason="execution_error")
            outcomes[name] = outcome
            if outcome.status == TargetStatus.FAILED:
                failed.add(name)
                if not keep_going:
                    fail_fast = True
        return outcomes

    def _execute_parallel(self, graph, order, run_one, workers, keep_going):
        order_set = set(order)
        outcomes: dict[str, TargetOutcome] = {}
        completed: set[str] = set()
        failed: set[str] = set()  # failed + skipped
        scheduled: set[str] = set()  # submitted, completed, or skipped
        in_flight: dict[Future, str] = {}
        fail_fast = False

        def deps_in(name: str) -> list[str]:
            return [d for d in graph.targets[name].deps if d in order_set]

        def propagate_skip(start: str) -> None:
            # BFS through dependents, marking SKIPPED transitively.
            queue = [start]
            while queue:
                cur = queue.pop(0)
                for dep_t in graph.dependents.get(cur, []):
                    if dep_t not in order_set or dep_t in scheduled or dep_t in outcomes:
                        continue
                    if any(d in failed for d in deps_in(dep_t)):
                        outcomes[dep_t] = TargetOutcome(name=dep_t, status=TargetStatus.SKIPPED, reason="upstream_failed")
                        scheduled.add(dep_t)
                        failed.add(dep_t)
                        queue.append(dep_t)

        def try_submit(name: str) -> None:
            if name in scheduled or name in outcomes:
                return
            if any(d in failed for d in deps_in(name)):
                outcomes[name] = TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason="upstream_failed")
                scheduled.add(name); failed.add(name)
                propagate_skip(name)
                return
            if all(d in completed for d in deps_in(name)):
                scheduled.add(name)
                in_flight[pool.submit(run_one, name)] = name

        with ThreadPoolExecutor(max_workers=workers) as pool:
            for name in order:
                if not deps_in(name):
                    scheduled.add(name)
                    in_flight[pool.submit(run_one, name)] = name
            while in_flight:
                done, _ = wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                for fut in done:
                    name = in_flight.pop(fut)
                    try:
                        outcome = fut.result()
                    except Exception as exc:
                        outcome = TargetOutcome(name=name, status=TargetStatus.FAILED, error=str(exc), reason="execution_error")
                    outcomes[name] = outcome
                    if outcome.status == TargetStatus.FAILED:
                        failed.add(name)
                        if not keep_going:
                            fail_fast = True
                        else:
                            propagate_skip(name)
                    elif outcome.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT):
                        completed.add(name)
                        if not fail_fast:
                            for dep_t in graph.dependents.get(name, []):
                                if dep_t in order_set:
                                    try_submit(dep_t)
                    else:
                        # SKIPPED returned by run_one (shouldn't happen); treat as failed.
                        failed.add(name)
                        if not fail_fast:
                            propagate_skip(name)
                # After batch, if fail_fast, do not schedule new work.
            if fail_fast:
                for name in order:
                    if name not in outcomes:
                        outcomes[name] = TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason="fail_fast")
            # Any remaining unprocessed (e.g. dependents of failed in keep_going
            # that were not propagated because no completion triggered them)
            for name in order:
                if name not in outcomes:
                    if any(d in failed for d in deps_in(name)):
                        outcomes[name] = TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason="upstream_failed")
                    else:
                        outcomes[name] = TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason="upstream_failed")
        return outcomes
