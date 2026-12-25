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
        # validate acyclicity iteratively (detect cycles with path)
        self._check_acyclic()

    def _check_acyclic(self) -> None:
        WHITE, GREY, BLACK = 0, 1, 2
        color = {n: WHITE for n in self.targets}
        for root in self.targets:
            if color[root] != WHITE:
                continue
            stack: list[tuple[str, int]] = [(root, 0)]  # node, next dep index
            path = [root]
            color[root] = GREY
            while stack:
                node, idx = stack[-1]
                deps = self.targets[node].deps
                if idx < len(deps):
                    stack[-1] = (node, idx + 1)
                    dep = deps[idx]
                    if color[dep] == GREY:
                        # cycle: path from dep ... node -> dep
                        cyc = path[path.index(dep):] + [dep]
                        raise GraphError(f"Dependency cycle detected: {' -> '.join(cyc)}")
                    if color[dep] == WHITE:
                        color[dep] = GREY
                        stack.append((dep, 0))
                        path.append(dep)
                else:
                    stack.pop()
                    color[node] = BLACK
                    if path and path[-1] == node:
                        path.pop()

    def subgraph(self, requested: list[str] | None = None) -> list[str]:
        roots = list(self.targets.keys()) if not requested else list(requested)
        for r in roots:
            if r not in self.targets:
                raise GraphError(f"Unknown requested target: {r}")
        visited: set[str] = set()
        order: list[str] = []
        for root in roots:
            if root in visited:
                continue
            # iterative DFS post-order
            stack: list[tuple[str, bool]] = [(root, False)]
            while stack:
                name, expanded = stack.pop()
                if expanded:
                    if name not in visited:
                        visited.add(name)
                        order.append(name)
                    continue
                if name in visited:
                    continue
                stack.append((name, True))
                for dep in reversed(self.targets[name].deps):
                    if dep not in visited:
                        stack.append((dep, False))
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
