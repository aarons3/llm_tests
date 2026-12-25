"""Dependency DAG validation and topological ordering (iterative only)."""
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
        # Validate acyclicity eagerly (iteratively) so cyclic manifests fail
        # with GraphError at load time, not RecursionError later.
        try:
            self.subgraph(list(self.targets.keys()))
        except GraphError:
            raise
        except RecursionError as exc:  # pragma: no cover
            raise GraphError('Dependency cycle detected') from exc

    def subgraph(self, requested: list[str] | None = None) -> list[str]:
        """Topological order (dependencies first) for requested roots, iterative.

        Cycle detection via iterative DFS with an explicit stack; raises
        GraphError naming the cycle instead of RecursionError.
        """
        roots = list(self.targets.keys()) if not requested else list(requested)
        for r in roots:
            if r not in self.targets:
                raise GraphError(f"Unknown requested target: {r}")

        visited: set[str] = set()
        order: list[str] = []
        # Iterative post-order DFS per root.
        for root in roots:
            if root in visited:
                continue
            # Stack of (name, state): 0=enter, 1=exit
            stack: list[tuple[str, int, tuple[str, ...]]] = [(root, 0, ())]
            path: list[str] = []
            in_path: set[str] = set()
            while stack:
                name, state, _ = stack.pop()
                if state == 1:
                    in_path.discard(name)
                    if name in path:
                        path.remove(name)
                    if name not in visited:
                        visited.add(name)
                        order.append(name)
                    continue
                if name in visited:
                    continue
                if name in in_path:
                    cycle = path[path.index(name):] + [name] if name in path else [name, name]
                    raise GraphError(f"Dependency cycle detected: {' -> '.join(cycle)}")
                in_path.add(name)
                path.append(name)
                stack.append((name, 1, ()))
                for dep in reversed(self.targets[name].deps):
                    if dep in visited:
                        continue
                    if dep in in_path:
                        cycle = path[path.index(dep):] + [dep] if dep in path else [dep, dep]
                        raise GraphError(f"Dependency cycle detected: {' -> '.join(cycle)}")
                    stack.append((dep, 0, ()))
        return order

    def topo_subset(self, names: set[str] | list[str]) -> list[str]:
        """Topological order restricted to exactly `names` (deps outside ignored)."""
        names_set = set(names)
        indeg: dict[str, int] = {n: 0 for n in names_set}
        for n in names_set:
            for d in self.targets[n].deps:
                if d in names_set:
                    indeg[n] += 1
        # Preserve manifest order for determinism.
        queue: deque[str] = deque([n for n in self.targets if n in names_set and indeg[n] == 0])
        out: list[str] = []
        while queue:
            cur = queue.popleft()
            out.append(cur)
            for dep_t in self.dependents.get(cur, []):
                if dep_t not in names_set:
                    continue
                indeg[dep_t] -= 1
                if indeg[dep_t] == 0:
                    queue.append(dep_t)
        if len(out) != len(names_set):
            raise GraphError("Dependency cycle detected in affected set")
        return out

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
