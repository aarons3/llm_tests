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

        Iterative DFS (no recursion) so deep chains do not hit RecursionError.
        Cycles raise GraphError identifying the cycle.
        """
        roots = list(self.targets.keys()) if not requested else list(requested)
        for r in roots:
            if r not in self.targets:
                raise GraphError(f"Unknown requested target: {r}")

        order: list[str] = []
        visited: set[str] = set()  # fully processed
        visiting: set[str] = set()  # on current DFS stack
        # Stack frames: (name, iterator over deps). Use list as stack.
        for root in roots:
            if root in visited:
                continue
            # Iterative DFS with explicit stack
            stack: list[tuple[str, object]] = [(root, iter(self.targets[root].deps))]
            visiting.add(root)
            while stack:
                name, it = stack[-1]
                # Advance iterator
                try:
                    dep = next(it)  # type: ignore[arg-type]
                except StopIteration:
                    stack.pop()
                    visiting.discard(name)
                    if name not in visited:
                        visited.add(name)
                        order.append(name)
                    continue
                if dep in visited:
                    continue
                if dep in visiting:
                    # Build cycle path from stack
                    names = [frame[0] for frame in stack]
                    cycle = names[names.index(dep):] + [dep] if dep in names else names + [dep]
                    raise GraphError(
                        "Dependency cycle detected: " + " -> ".join(cycle)
                    )
                visiting.add(dep)
                stack.append((dep, iter(self.targets[dep].deps)))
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
