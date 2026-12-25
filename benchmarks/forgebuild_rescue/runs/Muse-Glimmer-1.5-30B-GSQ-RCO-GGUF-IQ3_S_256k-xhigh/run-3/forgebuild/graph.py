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
        """Return target names in topological build order (dependencies first).

        Iterative (explicit stack) so arbitrarily deep chains do not
        overflow the Python call stack. Cycles raise GraphError naming
        the offending edge.
        """
        roots = list(self.targets.keys()) if not requested else list(requested)
        for r in roots:
            if r not in self.targets:
                raise GraphError(f"Unknown requested target: {r}")

        visited: set[str] = set()
        visiting: set[str] = set()
        order: list[str] = []

        for root in roots:
            if root in visited:
                continue
            # Stack frames: (name, next_dep_index)
            stack: list[tuple[str, int]] = [(root, 0)]
            visiting.add(root)
            while stack:
                name, idx = stack[-1]
                deps = self.targets[name].deps
                if idx < len(deps):
                    stack[-1] = (name, idx + 1)
                    dep = deps[idx]
                    if dep in visited:
                        continue
                    if dep in visiting:
                        raise GraphError(
                            f"Dependency cycle detected: {name} -> {dep} "
                            f"(cycle involving '{dep}' via '{name}')"
                        )
                    visiting.add(dep)
                    stack.append((dep, 0))
                else:
                    stack.pop()
                    visiting.discard(name)
                    visited.add(name)
                    order.append(name)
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
