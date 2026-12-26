"""Dependency DAG validation and iterative topological ordering."""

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

    def _selected(self, requested: list[str] | None, include_dependencies: bool) -> set[str]:
        roots = list(self.targets.keys()) if not requested else list(requested)
        for root in roots:
            if root not in self.targets:
                raise GraphError(f"Unknown requested target: {root}")
        if not include_dependencies:
            return set(roots)
        selected: set[str] = set()
        stack = list(roots)
        while stack:
            name = stack.pop()
            if name in selected:
                continue
            selected.add(name)
            stack.extend(self.targets[name].deps)
        return selected

    def _cycle_error(self, selected: set[str], ordered: list[str]) -> GraphError:
        """Find a concrete cycle without using recursive DFS."""
        remaining = selected - set(ordered)
        if not remaining:
            return GraphError("Dependency cycle detected")
        start = next(name for name in self.targets if name in remaining)
        path: list[str] = []
        positions: dict[str, int] = {}
        current = start
        while current not in positions:
            positions[current] = len(path)
            path.append(current)
            next_deps = [d for d in self.targets[current].deps if d in remaining]
            if not next_deps:
                break
            current = next_deps[0]
        if current in positions:
            cycle = path[positions[current] :] + [current]
            return GraphError("Dependency cycle detected: " + " -> ".join(cycle))
        return GraphError("Dependency cycle detected involving: " + ", ".join(sorted(remaining)))

    def subgraph(
        self, requested: list[str] | None = None, include_dependencies: bool = True
    ) -> list[str]:
        """Return a deterministic topological order.

        By default requested targets include their dependency closure, as in the
        original API.  ``include_dependencies=False`` is used by watch-mode builds
        to build exactly the affected set while still respecting selected edges.
        Kahn's algorithm avoids Python's recursion limit on deep DAGs.
        """
        selected = self._selected(requested, include_dependencies)
        indegree = {
            name: sum(1 for dep in self.targets[name].deps if dep in selected)
            for name in selected
        }
        ready = deque(name for name in self.targets if name in selected and indegree[name] == 0)
        order: list[str] = []
        while ready:
            name = ready.popleft()
            order.append(name)
            for dependent in self.dependents[name]:
                if dependent not in selected:
                    continue
                indegree[dependent] -= 1
                if indegree[dependent] == 0:
                    ready.append(dependent)
        if len(order) != len(selected):
            raise self._cycle_error(selected, order)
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
