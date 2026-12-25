"""DAG executor: correct parallel scheduling, fail-fast / keep-going."""
from __future__ import annotations
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from typing import Callable
from .graph import BuildGraph
from .models import TargetOutcome, TargetStatus

class DAGExecutor:
    def execute(self, graph, order, run_one, workers=1, keep_going=False):
        if workers <= 1:
            return self._seq(graph, order, run_one, keep_going)
        return self._par(graph, order, run_one, workers, keep_going)

    def _seq(self, graph, order, run_one, keep_going):
        outcomes={}; failed=set()
        for name in order:
            if any(d in failed for d in graph.targets[name].deps):
                outcomes[name]=TargetOutcome(name=name,status=TargetStatus.SKIPPED,reason="upstream_failed")
                failed.add(name); continue
            try: outcome=run_one(name)
            except Exception as exc:
                outcome=TargetOutcome(name=name,status=TargetStatus.FAILED,error=str(exc),reason="execution_error")
            outcomes[name]=outcome
            if outcome.status==TargetStatus.FAILED:
                failed.add(name)
                if not keep_going: break
        return outcomes

    def _par(self, graph, order, run_one, workers, keep_going):
        order_set=set(order)
        # deps restricted to order
        deps_of={n:[d for d in graph.targets[n].deps if d in order_set] for n in order}
        remaining={n:len(deps_of[n]) for n in order}
        outcomes: dict[str,TargetOutcome]={}
        submitted=set(); failed=set(); completed=set()
        # dependents within order
        dependents={n:[] for n in order}
        for n in order:
            for d in deps_of[n]: dependents[d].append(n)
        def mark_skipped(root):
            # cascade transitively
            stack=[root]
            while stack:
                cur=stack.pop()
                if cur in outcomes or cur in submitted: continue
                outcomes[cur]=TargetOutcome(name=cur,status=TargetStatus.SKIPPED,reason="upstream_failed")
                failed.add(cur)
                stack.extend(dependents.get(cur,[]))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            in_flight={}
            def maybe_submit(n):
                if n in submitted or n in outcomes: return
                if any(d in failed for d in deps_of[n]):
                    mark_skipped(n); return
                if all(d in completed for d in deps_of[n]):
                    submitted.add(n); in_flight[pool.submit(run_one,n)]=n
            for n in order:
                if remaining[n]==0: maybe_submit(n)
            stop=False
            while in_flight and not stop:
                done,_=wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                for fut in done:
                    name=in_flight.pop(fut)
                    try: outcome=fut.result()
                    except Exception as exc:
                        outcome=TargetOutcome(name=name,status=TargetStatus.FAILED,error=str(exc),reason="execution_error")
                    outcomes[name]=outcome
                    if outcome.status==TargetStatus.FAILED:
                        failed.add(name)
                        if not keep_going:
                            # drain in-flight, schedule nothing new
                            stop=True
                            # mark unsubmitted as skipped? Wait spec: skip/cancel remaining unstarted.
                            # Do after drain below.
                        else:
                            for dep in dependents.get(name,[]):
                                if dep not in outcomes and dep not in submitted:
                                    mark_skipped(dep)
                    else:
                        completed.add(name)
                        if not stop:
                            for dep in dependents.get(name,[]):
                                maybe_submit(dep)
                if stop:
                    # drain remaining in-flight without scheduling
                    while in_flight:
                        done,_=wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
                        for fut in done:
                            name=in_flight.pop(fut)
                            try: outcome=fut.result()
                            except Exception as exc:
                                outcome=TargetOutcome(name=name,status=TargetStatus.FAILED,error=str(exc),reason="execution_error")
                            outcomes[name]=outcome
                            if outcome.status!=TargetStatus.FAILED: completed.add(name)
                    break
            if stop:
                # mark all unsubmitted / not completed as SKIPPED
                for n in order:
                    if n not in outcomes:
                        outcomes[n]=TargetOutcome(name=n,status=TargetStatus.SKIPPED,reason="upstream_failed")
        return outcomes
