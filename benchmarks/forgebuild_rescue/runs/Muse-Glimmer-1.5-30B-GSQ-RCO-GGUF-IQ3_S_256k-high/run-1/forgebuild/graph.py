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
        # Validate acyclicity eagerly (iteratively) so cycles raise
        # GraphError at construction, not RecursionError later.
        self._topo(set(self.targets))

    def _closure(self, roots: list[str]) -> set[str]:
        seen: set[str] = set()
        stack = list(roots)
        while stack:
            name = stack.pop()
            if name in seen:
                continue
            if name not in self.targets:
                raise GraphError(f"Unknown requested target: {name}")
            seen.add(name)
            stack.extend(self.targets[name].deps)
        return seen

    def subgraph(self, requested: list[str] | None = None) -> list[str]:
        """Return target names in topological build order (dependencies first)."""
        roots = list(self.targets.keys()) if not requested else list(requested)
        return self._topo(self._closure(roots))

    def topo_subset(self, names: set[str] | list[str]) -> list[str]:
        """Topological order of exactly `names` (deps outside the set ignored)."""
        return self._topo(set(names))

    def _topo(self, nodes: set[str]) -> list[str]:
        # Kahn's algorithm, deterministic: manifest order among ready nodes.
        order_index = {name: i for i, name in enumerate(self.targets)}
        indegree: dict[str, int] = {}
        dependents_in: dict[str, list[str]] = {n: [] for n in nodes}
        for n in nodes:
            deps_in = [d for d in self.targets[n].deps if d in nodes]
            indegree[n] = len(deps_in)
            for d in deps_in:
                dependents_in[d].append(n)
        ready = sorted([n for n in nodes if indegree[n] == 0], key=lambda n: order_index[n])
        queue: deque[str] = deque(ready)
        result: list[str] = []
        while queue:
            n = queue.popleft()
            result.append(n)
            for m in sorted(dependents_in[n], key=lambda x: order_index[x]):
                indegree[m] -= 1
                if indegree[m] == 0:
                    queue.append(m)
            # Keep ready queue roughly manifest-ordered for determinism.
            queue = deque(sorted(queue, key=lambda x: order_index[x]))
        if len(result) != len(nodes):
            remaining = sorted(nodes - set(result))
            cycle = self._find_cycle(remaining)
            raise GraphError(
                f"Dependency cycle detected involving: {', '.join(cycle)}"
            )
        return result

    def _find_cycle(self, remaining: list[str]) -> list[str]:
        """Iterative DFS over remaining nodes to extract one cycle path."""
        rem = set(remaining)
        state: dict[str, int] = {}  # 0=unvisited implicit, 1=in-stack, 2=done
        for start in remaining:
            if state.get(start) == 2:
                continue
            stack: list[tuple[str, int]] = [(start, 0)]
            path: list[str] = []
            while stack:
                node, idx = stack[-1]
                if state.get(node) == 1:
                    # Already in current path (handled below via path check)
                    pass
                deps = [d for d in self.targets[node].deps if d in rem]
                if idx < len(deps):
                    stack[-1] = (node, idx + 1)
                    nxt = deps[idx]
                    if nxt in path:
                        return path[path.index(nxt):] + [nxt]
                    if state.get(nxt) in (None, 0):
                        state[nxt] = 1
                        path.append(nxt)
                        stack.append((nxt, 0))
                else:
                    state[node] = 2
                    stack.pop()
                    if path and path[-1] == node:
                        path.pop()
        return remaining

    def transitive_dependents(self, target_name: str) -> set[str]:
        result: set[str] = set()
        stack = list(self.dependents.get(target_name, []))
        while stack:
            cur = stack.pop()
            if cur in result:
                continue
            result.add(cur)
            stack.extend(self.dependents.get(cur, []))
        return result
