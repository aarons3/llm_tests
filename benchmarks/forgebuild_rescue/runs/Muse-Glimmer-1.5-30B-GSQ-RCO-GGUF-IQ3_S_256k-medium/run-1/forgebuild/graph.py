"""Dependency DAG validation and topological ordering (iterative, O(V+E))."""
from __future__ import annotations
from collections import deque
from .errors import GraphError
from .models import Target

class BuildGraph:
    def __init__(self, targets: dict[str, Target]) -> None:
        self.targets = dict(targets)
        self.dependents: dict[str, list[str]] = {name: [] for name in targets}
        for t in targets.values():
            for dep in t.deps:
                if dep not in targets:
                    raise GraphError(f"Target '{t.name}' depends on unknown target '{dep}'")
                self.dependents[dep].append(t.name)
        # detect cycles iteratively via Kahn on full graph
        self._check_cycles()

    def _check_cycles(self) -> None:
        indeg = {n: 0 for n in self.targets}
        for t in self.targets.values():
            for d in t.deps:
                indeg[t.name] += 1
        q = deque([n for n, d in indeg.items() if d == 0])
        seen = 0
        while q:
            n = q.popleft(); seen += 1
            for depd in self.dependents.get(n, []):
                indeg[depd] -= 1
                if indeg[depd] == 0:
                    q.append(depd)
        if seen != len(self.targets):
            remaining = sorted([n for n, d in indeg.items() if d > 0])
            raise GraphError(f"Dependency cycle detected involving: {', '.join(remaining)}")

    def subgraph(self, requested: list[str] | None = None) -> list[str]:
        roots = list(self.targets.keys()) if not requested else list(requested)
        for r in roots:
            if r not in self.targets:
                raise GraphError(f"Unknown requested target: {r}")
        # Collect reachable set iteratively
        reachable: set[str] = set()
        stack = list(roots)
        while stack:
            n = stack.pop()
            if n in reachable: continue
            reachable.add(n)
            stack.extend(self.targets[n].deps)
        indeg = {n: sum(1 for d in self.targets[n].deps if d in reachable) for n in reachable}
        q = deque([n for n in roots if indeg.get(n,0)==0])
        # Preserve deterministic order: use roots order then dependents discovery; Kahn with sorted? Use deque seeded by roots and also any zero indeg in insertion order
        if not q:
            # fallback seed in targets order
            q = deque([n for n in self.targets if n in reachable and indeg[n]==0])
        order: list[str] = []
        while q:
            n = q.popleft()
            if n in order: continue
            order.append(n)
            for depd in self.dependents.get(n, []):
                if depd not in reachable: continue
                indeg[depd] -= 1
                if indeg[depd] == 0:
                    q.append(depd)
        if len(order) != len(reachable):
            remaining = sorted([n for n in reachable if n not in set(order)])
            raise GraphError(f"Dependency cycle detected involving: {', '.join(remaining)}")
        return order

    def transitive_dependents(self, target_name: str) -> set[str]:
        result: set[str] = set()
        stack = list(self.dependents.get(target_name, []))
        while stack:
            cur = stack.pop()
            if cur in result: continue
            result.add(cur)
            stack.extend(self.dependents.get(cur, []))
        return result
