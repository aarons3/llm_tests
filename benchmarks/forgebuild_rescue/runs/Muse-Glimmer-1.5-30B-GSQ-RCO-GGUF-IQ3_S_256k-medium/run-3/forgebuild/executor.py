"""DAG executor: exactly-once scheduling, fail-fast / keep-going semantics."""
from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from typing import Callable
from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus

class DAGExecutor:
    def execute(self, graph, order, run_one, workers=1, keep_going=False):
        if workers<=1: return self._seq(graph, order, run_one, keep_going)
        return self._par(graph, order, run_one, workers, keep_going)

    def _seq(self, graph, order, run_one, keep_going):
        outcomes={}; failed=set()
        for i,name in enumerate(order):
            deps=graph.targets[name].deps
            if any(d in failed for d in deps):
                outcomes[name]=TargetOutcome(name=name, status=TargetStatus.SKIPPED, reason="upstream_failed"); failed.add(name); continue
            out=run_one(name); outcomes[name]=out
            if out.status==TargetStatus.FAILED:
                failed.add(name)
                if not keep_going:
                    for rest in order[i+1:]:
                        outcomes[rest]=TargetOutcome(name=rest, status=TargetStatus.SKIPPED, reason="upstream_failed")
                    break
        return outcomes

    def _par(self, graph, order, run_one, workers, keep_going):
        order_set=set(order); outcomes={}; scheduled=set(); completed=set(); failed=set()
        remaining={n: sum(1 for d in graph.targets[n].deps if d in order_set) for n in order}
        in_flight={}
        def skip_prop(name):
            # mark dependents (transitively via failed set) as skipped if not scheduled
            for depd in graph.dependents.get(name,[]):
                if depd not in order_set or depd in outcomes or depd in scheduled: continue
                if any(d in failed for d in graph.targets[depd].deps if d in order_set):
                    outcomes[depd]=TargetOutcome(name=depd, status=TargetStatus.SKIPPED, reason="upstream_failed")
                    failed.add(depd); skip_prop(depd)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for n in order:
                if remaining[n]==0:
                    scheduled.add(n); in_flight[pool.submit(run_one,n)]=n
            stop=False
            while in_flight:
                done,_=wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                for fut in done:
                    name=in_flight.pop(fut)
                    try: out=fut.result()
                    except Exception as exc:
                        out=TargetOutcome(name=name, status=TargetStatus.FAILED, error=str(exc), reason="execution_error")
                    outcomes[name]=out
                    if out.status==TargetStatus.FAILED:
                        failed.add(name)
                        if not keep_going:
                            stop=True
                        else:
                            skip_prop(name)
                    elif out.status==TargetStatus.SKIPPED:
                        failed.add(name); skip_prop(name)
                    else:
                        completed.add(name)
                        for depd in graph.dependents.get(name,[]):
                            if depd not in order_set or depd in outcomes or depd in scheduled: continue
                            remaining[depd]-=1
                            if remaining[depd]==0:
                                if any(d in failed for d in graph.targets[depd].deps if d in order_set):
                                    outcomes[depd]=TargetOutcome(name=depd, status=TargetStatus.SKIPPED, reason="upstream_failed"); failed.add(depd); skip_prop(depd)
                                elif not stop:
                                    scheduled.add(depd); in_flight[pool.submit(run_one,depd)]=depd
                if stop:
                    # wait in-flight to finish (they are in pool), then fill rest
                    while in_flight:
                        done,_=wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                        for fut in done:
                            nm=in_flight.pop(fut)
                            try: outcomes[nm]=fut.result()
                            except Exception as exc: outcomes[nm]=TargetOutcome(name=nm, status=TargetStatus.FAILED, error=str(exc), reason="execution_error")
                    break
            if stop:
                for n in order:
                    if n not in outcomes:
                        outcomes[n]=TargetOutcome(name=n, status=TargetStatus.SKIPPED, reason="upstream_failed")
        return outcomes
