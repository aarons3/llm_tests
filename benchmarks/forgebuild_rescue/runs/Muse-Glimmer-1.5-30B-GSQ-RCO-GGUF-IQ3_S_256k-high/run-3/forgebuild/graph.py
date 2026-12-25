"""Dependency DAG validation and topological ordering (iterative)."""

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
        # Validate cycles eagerly (iterative, no recursion)
        self.subgraph()

    def subgraph(self, requested: list[str] | None = None) -> list[str]:
        """Return target names in topological build order (dependencies first).

        Iterative DFS (explicit stack) so deep chains do not hit recursion limits.
        Cycles raise GraphError naming the cycle.
        """
        roots = list(self.targets.keys()) if not requested else list(requested)
        for r in roots:
            if r not in self.targets:
                raise GraphError(f"Unknown requested target: {r}")

        visited: set[str] = set()
        order: list[str] = []

        for root in roots:
            if root in visited:
                continue
            # Stack of frames: [name, next_dep_index]
            stack: list[list] = [[root, 0]]
            visiting: set[str] = {root}
            while stack:
                frame = stack[-1]
                name, idx = frame[0], frame[1]
                deps = self.targets[name].deps
                if idx < len(deps):
                    frame[1] = idx + 1
                    dep = deps[idx]
                    if dep in visited:
                        continue
                    if dep in visiting:
                        # Reconstruct cycle path from visiting stack
                        path = [f[0] for f in stack]
                        cycle_start = path.index(dep) if dep in path else 0
                        cycle = path[cycle_start:] + [dep]
                        raise GraphError(
                            "Dependency cycle detected: " + " -> ".join(cycle)
                        )
                    stack.append([dep, 0])
                    visiting.add(dep)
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
