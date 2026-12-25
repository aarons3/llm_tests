"""Dependency DAG validation and topological ordering.

All traversals are iterative so that very deep dependency chains (thousands
of nodes) never hit Python's recursion limit.
"""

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

        Iterative post-order DFS over the dependency closure of ``requested``
        (or all targets).  Raises :class:`GraphError` identifying the cycle
        path when the manifest contains a dependency cycle.
        """
        roots = list(self.targets.keys()) if not requested else list(requested)
        for r in roots:
            if r not in self.targets:
                raise GraphError(f"Unknown requested target: {r}")

        # 0 = unvisited, 1 = on current DFS stack, 2 = finished
        state: dict[str, int] = {}
        order: list[str] = []

        for root in roots:
            if state.get(root) == 2:
                continue
            stack: list[tuple[str, list[str], int]] = [
                (root, list(self.targets[root].deps), 0)
            ]
            state[root] = 1
            while stack:
                node, deps, i = stack[-1]
                if i >= len(deps):
                    state[node] = 2
                    order.append(node)
                    stack.pop()
                    continue
                stack[-1] = (node, deps, i + 1)
                dep = deps[i]
                s = state.get(dep, 0)
                if s == 1:
                    # Back edge -> cycle.  Reconstruct the cycle path.
                    path = [n for n, _, _ in stack]
                    start = path.index(dep)
                    cycle = " -> ".join(path[start:] + [dep])
                    raise GraphError(f"Dependency cycle detected: {cycle}")
                if s == 0:
                    state[dep] = 1
                    stack.append((dep, list(self.targets[dep].deps), 0))
                # s == 2: already ordered, skip.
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
