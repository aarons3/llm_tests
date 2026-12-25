"""DAG target execution engine (sequential and parallel)."""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import Callable

from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus


def _is_success(status: TargetStatus) -> bool:
    return status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT)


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
        aborted = False
        for name in order:
            deps = graph.targets[name].deps
            if aborted:
                reason = "upstream_failed" if any(d in failed for d in deps) else "cancelled"
                outcomes[name] = TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason=reason)
                failed.add(name)
                continue
            if any(d in failed for d in deps):
                outcomes[name] = TargetOutcome(
                    name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                )
                failed.add(name)
                continue
            try:
                outcome = run_one(name)
            except Exception as exc:
                outcome = TargetOutcome(
                    name=name, status=TargetStatus.FAILED, error=str(exc), reason="execution_error"
                )
            outcomes[name] = outcome
            if outcome.status == TargetStatus.FAILED:
                failed.add(name)
                if not keep_going:
                    aborted = True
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
        completed: set[str] = set()  # successful
        failed: set[str] = set()  # failed or skipped
        scheduled: set[str] = set()
        pending: set[str] = set(order)  # not yet started and not resolved

        def deps_in_order(name: str) -> list[str]:
            return [d for d in graph.targets[name].deps if d in order_set]

        def propagate_skips() -> None:
            """Mark pending targets with a failed/skipped dep as SKIPPED,
            iteratively, until fixpoint. Returns whether any were marked."""
            changed = True
            while changed:
                changed = False
                for name in list(pending):
                    if any(d in failed for d in deps_in_order(name)):
                        pending.discard(name)
                        outcomes[name] = TargetOutcome(
                            name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"
                        )
                        failed.add(name)
                        changed = True

        def ready_names() -> list[str]:
            return [
                name
                for name in order  # preserve topological-ish order
                if name in pending and all(d in completed for d in deps_in_order(name))
            ]

        with ThreadPoolExecutor(max_workers=workers) as pool:
            in_flight: dict[Future[TargetOutcome], str] = {}
            abort = False

            propagate_skips()
            # initial schedule
            for name in ready_names():
                if abort:
                    break
                pending.discard(name)
                scheduled.add(name)
                in_flight[pool.submit(run_one, name)] = name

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
                    if _is_success(outcome.status):
                        completed.add(name)
                    else:
                        # FAILED (or any unexpected non-success)
                        if outcome.status != TargetStatus.FAILED:
                            outcome.status = TargetStatus.FAILED
                        failed.add(name)
                        if not keep_going:
                            abort = True

                if abort:
                    # Do not schedule new work; wait for remaining in-flight
                    # to drain, then skip everything pending below.
                    continue

                propagate_skips()
                for name in ready_names():
                    if name in scheduled:
                        continue
                    pending.discard(name)
                    scheduled.add(name)
                    in_flight[pool.submit(run_one, name)] = name

            # Anything still pending: either aborted (fail-fast) or
            # (should not happen) unresolved deps. Skip them cleanly.
            for name in order:
                if name in pending:
                    pending.discard(name)
                    reason = "upstream_failed" if any(d in failed for d in deps_in_order(name)) else "cancelled"
                    outcomes[name] = TargetOutcome(
                        name=name, status=TargetStatus.SKIPPED, reason=reason
                    )
                    failed.add(name)
            return outcomes
