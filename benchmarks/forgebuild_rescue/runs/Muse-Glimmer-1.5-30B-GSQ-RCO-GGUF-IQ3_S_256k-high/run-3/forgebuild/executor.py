"""DAG target execution engine (sequential and parallel)."""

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
        fail_fast = False
        for name in order:
            if fail_fast:
                outcomes[name] = TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason="fail_fast")
                failed.add(name)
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
        submitted: set[str] = set()
        in_flight: dict[Future, str] = {}

        def deps_in_order(name: str) -> list[str]:
            return [d for d in graph.targets[name].deps if d in order_set]

        def schedule_ready(pool: ThreadPoolExecutor) -> None:
            # Iterate in topological order repeatedly so SKIPPED propagation
            # cascades; submit each target at most once (submitted guard).
            changed = True
            while changed:
                changed = False
                for name in order:
                    if name in outcomes or name in submitted:
                        continue
                    tdeps = deps_in_order(name)
                    if any(d in failed for d in tdeps):
                        outcomes[name] = TargetOutcome(
                            name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                        )
                        failed.add(name)
                        changed = True
                    elif all(d in completed for d in tdeps):
                        submitted.add(name)
                        in_flight[pool.submit(run_one, name)] = name
                        changed = True

        with ThreadPoolExecutor(max_workers=workers) as pool:
            schedule_ready(pool)
            fail_fast_triggered = False
            while in_flight:
                done, _pending = wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                for fut in done:
                    name = in_flight.pop(fut)
                    try:
                        outcome = fut.result()
                    except Exception as exc:
                        outcome = TargetOutcome(
                            name=name, status=TargetStatus.FAILED, error=str(exc), reason="execution_error"
                        )
                    outcomes[name] = outcome
                    if outcome.status == TargetStatus.FAILED:
                        failed.add(name)
                        if not keep_going and not fail_fast_triggered:
                            fail_fast_triggered = True
                    elif outcome.status == TargetStatus.SKIPPED:
                        failed.add(name)
                    else:
                        completed.add(name)
                if fail_fast_triggered:
                    # Cancel queued (not yet started) futures; drain running ones.
                    for fut in list(in_flight.keys()):
                        fut.cancel()
                    while in_flight:
                        done2, _ = wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                        for fut in done2:
                            nm = in_flight.pop(fut)
                            if fut.cancelled():
                                continue
                            try:
                                outcome = fut.result()
                            except Exception as exc:
                                outcome = TargetOutcome(name=nm, status=TargetStatus.FAILED, error=str(exc), reason="execution_error")
                            outcomes[nm] = outcome
                            if outcome.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT):
                                completed.add(nm)
                            else:
                                failed.add(nm)
                    break
                schedule_ready(pool)
            # Any target never submitted/completed (fail-fast or unreachable) -> SKIPPED
            for name in order:
                if name not in outcomes:
                    reason = "fail_fast" if fail_fast_triggered else "upstream_failed"
                    outcomes[name] = TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason=reason)
        # Return in topological order for determinism
        return {name: outcomes[name] for name in order if name in outcomes}
