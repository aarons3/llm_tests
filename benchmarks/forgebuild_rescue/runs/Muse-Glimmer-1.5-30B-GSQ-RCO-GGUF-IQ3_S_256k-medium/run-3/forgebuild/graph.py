"""Dependency DAG validation and topological ordering (iterative)."""
from __future__ import annotations
from .errors import GraphError
from .models import Target

class BuildGraph:
    def __init__(self, targets):
        self.targets = dict(targets)
        self.dependents = {name: [] for name in targets}
        for t in targets.values():
            for dep in t.deps:
                if dep not in targets:
                    raise GraphError(f"Target '{t.name}' depends on unknown target '{dep}'")
                self.dependents[dep].append(t.name)
        self._check_cycles()

    def subgraph(self, requested=None):
        roots = list(self.targets.keys()) if not requested else list(requested)
        for r in roots:
            if r not in self.targets: raise GraphError(f"Unknown requested target: {r}")
        visited=set(); order=[]
        for root in roots:
            if root in visited: continue
            # iterative DFS with state: (name, entered)
            stack=[(root, False)]
            while stack:
                name, entered = stack.pop()
                if entered:
                    if name not in visited:
                        visited.add(name); order.append(name)
                    continue
                if name in visited: continue
                # check cycle via path stack marker: use explicit visiting set
                # We track visiting via stack sentinel approach below
                stack.append((name, True))
                for dep in reversed(self.targets[name].deps):
                    if dep in visited: continue
                    # cycle detection: if dep is currently on the DFS path
                    if any(n==dep and not e for n,e in stack):
                        raise GraphError(f"Dependency cycle detected at {dep}: cycle involving {name} -> {dep}")
                    stack.append((dep, False))
        # The above cycle check is imperfect for deep diamonds? Verify with iterative coloring pass:
        self._check_cycles()
        return order

    def _check_cycles(self):
        color={}  # 0 unvisited,1 in stack,2 done
        for root in self.targets:
            if color.get(root,0)!=0: continue
            stack=[(root, iter(self.targets[root].deps))]
            color[root]=1
            path=[root]
            while stack:
                node, it = stack[-1]
                try: nxt=next(it)
                except StopIteration:
                    stack.pop(); color[node]=2
                    if path and path[-1]==node: path.pop()
                    continue
                if color.get(nxt,0)==1:
                    raise GraphError(f"Dependency cycle detected: {' -> '.join(path+[nxt])}")
                if color.get(nxt,0)==0:
                    color[nxt]=1; stack.append((nxt, iter(self.targets[nxt].deps))); path.append(nxt)
        # Note: path maintenance may be off on backtrack for non-top; cycle detection via color is correct regardless.

    def topo_subset(self, names):
        """Topological order restricted to names (deps outside set ignored)."""
        names_set=set(names)
        # Kahn iterative
        indeg={n:0 for n in names}
        for n in names:
            for d in self.targets[n].deps:
                if d in names_set: indeg[n]+=1
        # preserve original target order for determinism
        queue=[n for n in self.targets if n in names_set and indeg[n]==0]
        out=[]
        while queue:
            n=queue.pop(0); out.append(n)
            for depd in self.dependents.get(n,[]):
                if depd in names_set and depd not in out:
                    indeg[depd]-=1
                    if indeg[depd]==0: queue.append(depd)
        if len(out)!=len(names):
            raise GraphError("Dependency cycle detected in subset")
        return out

    def transitive_dependents(self, target_name):
        result=set(); stack=list(self.dependents.get(target_name, []))
        while stack:
            cur=stack.pop()
            if cur in result: continue
            result.add(cur); stack.extend(self.dependents.get(cur, []))
        return result
