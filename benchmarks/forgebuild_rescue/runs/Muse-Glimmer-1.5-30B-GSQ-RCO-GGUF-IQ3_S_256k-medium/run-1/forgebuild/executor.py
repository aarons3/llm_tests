"""DAG executor sequential + parallel, fail-fast / keep-going."""
from __future__ import annotations
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from typing import Callable
from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus

class DAGExecutor:
    def execute(self, graph, order, run_one, workers=1, keep_going=False):
        if workers <= 1: return self._seq(graph, order, run_one, keep_going)
        return self._par(graph, order, run_one, workers, keep_going)
    def _seq(self, graph, order, run_one, keep_going):
        outcomes={}; failed=set()
        for name in order:
            if any(d in failed for d in graph.targets[name].deps):
                outcomes[name]=TargetOutcome(name=name,status=TargetStatus.SKIPPED,reason="upstream_failed"); failed.add(name); continue
            try: out=run_one(name)
            except Exception as exc: out=TargetOutcome(name=name,status=TargetStatus.FAILED,error=str(exc),reason="execution_error")
            outcomes[name]=out
            if out.status==TargetStatus.FAILED:
                failed.add(name)
                if not keep_going: break
        return outcomes
    def _par(self, graph, order, run_one, workers, keep_going):
        order_set=set(order); outcomes={}; completed=set(); failed=set()
        in_flight={}; scheduled=set()
        # remaining dep counts within order
        pending_deps={n: set(d for d in graph.targets[n].deps if d in order_set) for n in order}
        def skip_propagation(start):
            # mark dependents (transitive) as skipped if not scheduled/completed/outcome
            stack=[start]
            while stack:
                cur=stack.pop()
                for depd in graph.dependents.get(cur,[]):
                    if depd not in order_set or depd in outcomes or depd in scheduled: continue
                    outcomes[depd]=TargetOutcome(name=depd,status=TargetStatus.SKIPPED,reason="upstream_failed")
                    failed.add(depd); stack.append(depd)
        def try_schedule(n):
            if n in outcomes or n in scheduled: return
            if any(d in failed for d in pending_deps[n]): skip_propagation(n); return
            if all(d in completed for d in pending_deps[n]):
                scheduled.add(n); in_flight[pool.submit(run_one,n)]=n
        pool=ThreadPoolExecutor(max_workers=workers)
        try:
            for n in order:
                if not pending_deps[n]: try_schedule(n)
            stop=False
            while in_flight and not stop:
                done,_=wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                for fut in done:
                    name=in_flight.pop(fut)
                    try: out=fut.result()
                    except Exception as exc: out=TargetOutcome(name=name,status=TargetStatus.FAILED,error=str(exc),reason="execution_error")
                    outcomes[name]=out
                    if out.status==TargetStatus.FAILED:
                        failed.add(name)
                        if not keep_going:
                            # drain in-flight but schedule nothing new; mark rest? Wait for drain below
                            stop=True
                        else:
                            skip_propagation(name)
                    else:
                        completed.add(name)
                        if not stop:
                            for depd in graph.dependents.get(name,[]):
                                if depd in order_set: try_schedule(depd)
                # if stop, drain remaining in_flight without scheduling
                if stop and in_flight:
                    while in_flight:
                        done,_=wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                        for fut in done:
                            name=in_flight.pop(fut)
                            try: out=fut.result()
                            except Exception as exc: out=TargetOutcome(name=name,status=TargetStatus.FAILED,error=str(exc),reason="execution_error")
                            outcomes[name]=out
                            if out.status==TargetStatus.FAILED: failed.add(name)
                            else: completed.add(name)
            # Unstarted targets when fail-fast: mark as SKIPPED? Spec says skip/cancel remaining unstarted.
            # Only if failure caused stop and keep_going False: remaining not in outcomes -> SKIPPED
            if not keep_going and failed:
                for n in order:
                    if n not in outcomes:
                        outcomes[n]=TargetOutcome(name=n,status=TargetStatus.SKIPPED,reason="upstream_failed")
            elif keep_going:
                # any remaining unstarted due to failed deps already skipped via propagation; safety
                for n in order:
                    if n not in outcomes and any(d in failed for d in pending_deps[n]):
                        outcomes[n]=TargetOutcome(name=n,status=TargetStatus.SKIPPED,reason="upstream_failed")
            return outcomes
        finally:
            pool.shutdown(wait=True, cancel_futures=True)
