"""Dependency DAG validation and topological ordering."""

from __future__ import annotations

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

    def subgraph(self, requested: list[str] | None = None) -> list[str]:
        """Return target names in topological build order (dependencies first)."""
        roots = list(self.targets.keys()) if not requested else list(requested)
        for r in roots:
            if r not in self.targets:
                raise GraphError(f"Unknown requested target: {r}")

        visited: set[str] = set()
        visiting: set[str] = set()
        order: list[str] = []

        # Traverse dependency subgraph in post-order
        def dfs(name: str) -> None:
            if name in visiting:
                raise GraphError(f"Dependency cycle detected at {name}")
            if name in visited:
                return
            visiting.add(name)
            for dep in self.targets[name].deps:
                dfs(dep)
            visiting.remove(name)
            visited.add(name)
            order.append(name)

        for r in roots:
            dfs(r)
        return order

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
