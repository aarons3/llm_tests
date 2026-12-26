"""Iterative dependency DAG validation and topological ordering."""

from __future__ import annotations

import heapq
from typing import Iterable

from .errors import GraphError
from .models import Target


class BuildGraph:
    def __init__(self, targets: dict[str, Target]) -> None:
        self.targets = dict(targets)
        self._index = {name: i for i, name in enumerate(targets)}
        self.dependents: dict[str, list[str]] = {name: [] for name in targets}
        for t in targets.values():
            for dep in t.deps:
                if dep not in targets:
                    raise GraphError(f"Target '{t.name}' depends on unknown target '{dep}'")
                self.dependents[dep].append(t.name)
        # Validate eagerly, but without recursion so a 1,200-node chain is safe.
        self._topological(set(self.targets))

    def _find_cycle(self, nodes: set[str]) -> list[str]:
        state: dict[str, int] = {}
        for root in nodes:
            if state.get(root, 0):
                continue
            state[root] = 1
            path = [root]
            stack = [(root, iter(self.targets[root].deps))]
            while stack:
                node, dependencies = stack[-1]
                try:
                    dep = next(dependencies)
                except StopIteration:
                    state[node] = 2
                    stack.pop()
                    path.pop()
                    continue
                if dep not in nodes:
                    continue
                if state.get(dep, 0) == 1:
                    start = path.index(dep)
                    return path[start:] + [dep]
                if state.get(dep, 0) == 0:
                    state[dep] = 1
                    path.append(dep)
                    stack.append((dep, iter(self.targets[dep].deps)))
        return sorted(nodes)

    def _topological(self, nodes: set[str]) -> list[str]:
        indegree = {
            name: sum(1 for dep in self.targets[name].deps if dep in nodes)
            for name in nodes
        }
        ready = [(self._index[name], name) for name in nodes if indegree[name] == 0]
        heapq.heapify(ready)
        order: list[str] = []
        while ready:
            _, name = heapq.heappop(ready)
            order.append(name)
            for dependent in self.dependents.get(name, []):
                if dependent not in nodes:
                    continue
                indegree[dependent] -= 1
                if indegree[dependent] == 0:
                    heapq.heappush(ready, (self._index[dependent], dependent))
        if len(order) != len(nodes):
            cycle = self._find_cycle(set(nodes) - set(order))
            raise GraphError("Dependency cycle detected: " + " -> ".join(cycle))
        return order

    def subgraph(self, requested: list[str] | None = None, include_dependencies: bool = True) -> list[str]:
        """Return a deterministic topological order for a target subgraph.

        By default requested targets include their complete dependency closure,
        preserving the original API.  Watch-mode uses ``include_dependencies=False``
        when it wants to report only the affected targets.
        """
        roots = list(self.targets.keys()) if not requested else list(dict.fromkeys(requested))
        for root in roots:
            if root not in self.targets:
                raise GraphError(f"Unknown requested target: {root}")
        if include_dependencies:
            nodes = set(roots)
            stack = list(roots)
            while stack:
                name = stack.pop()
                for dep in self.targets[name].deps:
                    if dep not in nodes:
                        nodes.add(dep)
                        stack.append(dep)
        else:
            nodes = set(roots)
        return self._topological(nodes)

    def transitive_dependents(self, target_name: str) -> set[str]:
        result: set[str] = set()
        stack = list(self.dependents.get(target_name, []))
        while stack:
            current = stack.pop()
            if current in result:
                continue
            result.add(current)
            stack.extend(self.dependents.get(current, []))
        return result

    def affected_order(self, directly_affected: Iterable[str]) -> list[str]:
        affected: set[str] = set()
        for name in directly_affected:
            affected.add(name)
            affected.update(self.transitive_dependents(name))
        if not affected:
            return []
        return self.subgraph(list(affected), include_dependencies=False)
