"""Iterative dependency DAG validation and topological ordering."""

from __future__ import annotations

from collections import deque

from .errors import GraphError
from .models import Target


class BuildGraph:
    def __init__(self, targets: dict[str, Target]) -> None:
        self.targets = dict(targets)
        self.dependents: dict[str, list[str]] = {name: [] for name in targets}
        for target in targets.values():
            for dependency in target.deps:
                if dependency not in targets:
                    raise GraphError(f"Target '{target.name}' depends on unknown target '{dependency}'")
                self.dependents[dependency].append(target.name)
        self._manifest_index = {name: index for index, name in enumerate(targets)}

    def _cycle_description(self, remaining: set[str]) -> str:
        """Find one cycle without recursive DFS (remaining nodes are cyclic or blocked by one)."""
        if not remaining:
            return "unknown"
        start = next(name for name in self.targets if name in remaining)
        path: list[str] = []
        positions: dict[str, int] = {}
        current = start
        while current not in positions and current in remaining:
            positions[current] = len(path)
            path.append(current)
            candidates = [dep for dep in self.targets[current].deps if dep in remaining]
            if not candidates:
                break
            current = candidates[0]
        if current in positions:
            cycle = path[positions[current] :] + [current]
            return " -> ".join(cycle)
        return " -> ".join(path + [current])

    def subgraph(self, requested: list[str] | None = None) -> list[str]:
        """Return an iterative topological order for the requested dependency closure."""
        roots = list(self.targets) if requested is None or not requested else list(requested)
        for root in roots:
            if root not in self.targets:
                raise GraphError(f"Unknown requested target: {root}")

        needed: set[str] = set()
        stack = list(roots)
        while stack:
            name = stack.pop()
            if name in needed:
                continue
            needed.add(name)
            stack.extend(self.targets[name].deps)

        indegree = {
            name: sum(1 for dep in self.targets[name].deps if dep in needed)
            for name in needed
        }
        induced_dependents: dict[str, list[str]] = {name: [] for name in needed}
        for name in needed:
            for dep in self.targets[name].deps:
                if dep in needed:
                    induced_dependents[dep].append(name)
        for children in induced_dependents.values():
            children.sort(key=self._manifest_index.__getitem__)

        ready = deque(name for name in self.targets if name in needed and indegree[name] == 0)
        order: list[str] = []
        while ready:
            name = ready.popleft()
            order.append(name)
            for child in induced_dependents[name]:
                indegree[child] -= 1
                if indegree[child] == 0:
                    ready.append(child)

        if len(order) != len(needed):
            remaining = set(needed) - set(order)
            raise GraphError(f"Dependency cycle detected: {self._cycle_description(remaining)}")
        return order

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
