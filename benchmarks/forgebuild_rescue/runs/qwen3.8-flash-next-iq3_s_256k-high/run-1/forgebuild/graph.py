"""Dependency DAG validation and topological ordering (Ticket #4: iterative, cycle-safe)."""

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

        Iterative post-order DFS: a 1,200-node chain does not recurse, and any
        cycle raises GraphError identifying the exact cycle path.
        """
        if requested:
            roots = list(requested)
            for r in roots:
                if r not in self.targets:
                    raise GraphError(f"Unknown requested target: {r}")
        else:
            roots = list(self.targets.keys())

        order: list[str] = []
        state: dict[str, int] = {}  # 0/absent = unvisited, 1 = on stack, 2 = done

        for root in roots:
            if state.get(root, 0) == 2:
                continue
            if state.get(root, 0) == 1:
                continue
            stack: list[tuple[str, tuple[str, ...], int]] = [
                (root, tuple(self.targets[root].deps), 0)
            ]
            path: list[str] = [root]
            state[root] = 1
            while stack:
                node, deps, idx = stack[-1]
                advanced = False
                while idx < len(deps):
                    dep = deps[idx]
                    idx += 1
                    st = state.get(dep, 0)
                    if st == 2:
                        continue
                    if st == 1:
                        cycle_start = path.index(dep)
                        cycle = path[cycle_start:] + [dep]
                        raise GraphError(
                            "Dependency cycle detected: " + " -> ".join(cycle)
                        )
                    stack[-1] = (node, deps, idx)
                    stack.append((dep, tuple(self.targets[dep].deps), 0))
                    path.append(dep)
                    state[dep] = 1
                    advanced = True
                    break
                if not advanced:
                    stack.pop()
                    path.pop()
                    state[node] = 2
                    order.append(node)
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
