"""Randomized differential test: incremental builds must match clean builds.

Generates random DAGs (multiple seeds), mutates files over several rounds,
then byte-compares every target's materialized output against a from-scratch
clean build in a brand-new cache/output directory. Also asserts convergence
(a second no-op build yields all cache hits).
"""

from __future__ import annotations

import random
import shutil
import unittest
from pathlib import Path

from helpers import FbTestCase

from forgebuild import BuildEngine, TargetStatus

ACTIONS = ["concat", "upper", "copy", "json_summary"]


class TestDifferentialIncrementalVsClean(FbTestCase):
    def make_workspace(self, rng: random.Random, ws: Path, n_targets: int, n_sources: int) -> dict:
        sources = [f"src{i}.txt" for i in range(n_sources)]
        for i in range(n_sources):
            self.write_file(ws, sources[i], f"v0-{i}\n")
        targets = []
        for i in range(n_targets):
            entry = {
                "name": f"n{i}",
                "action": rng.choice(ACTIONS),
                "sources": rng.sample(sources, k=rng.randint(0, 2)),
                "outputs": [f"n{i}.out"],
            }
            if i:
                k = rng.randint(0, min(3, i))
                entry["deps"] = rng.sample([f"n{j}" for j in range(i)], k=k)
            targets.append(entry)
        return {"targets": targets}

    def read_all_outputs(self, eng: BuildEngine) -> dict[str, str]:
        return {
            name: eng.output_path(name).read_text(encoding="utf-8")
            for name in eng.targets
        }

    def test_several_random_dags_with_mutations(self) -> None:
        for seed in range(4):
            rng = random.Random(seed)
            with self.subTest(seed=seed):
                ws = self.ws(f"ws{seed}")
                manifest = self.make_workspace(rng, ws, n_targets=14, n_sources=6)
                eng = self.engine(
                    ws, manifest, cache_dir=ws / ".c1", build_dir=ws / ".o1"
                )
                r = eng.build(workers=2)
                self.assertTrue(r.ok, f"seed {seed}: {[(k, v.error) for k, v in r.outcomes.items() if v.status == TargetStatus.FAILED]}")

                for round_no in range(3):
                    # mutate 1-3 source files: append or same-length rewrite
                    for fname in rng.sample(sorted({s for t in manifest["targets"] for s in t["sources"]}) or ["src0.txt"], k=rng.randint(1, 3)):
                        p = ws / fname
                        if rng.random() < 0.5:
                            p.write_text(p.read_text(encoding="utf-8") + f"r{round_no}\n", encoding="utf-8")
                        else:
                            p.write_text("X" * max(1, p.stat().st_size), encoding="utf-8")

                    r2 = eng.build(workers=2)
                    self.assertTrue(r2.ok, f"seed {seed} round {round_no}: {r2.outcomes}")
                    for o in r2.outcomes.values():
                        self.assertIn(o.status, (TargetStatus.BUILT, TargetStatus.CACHE_HIT), o.name)

                incremental_outputs = self.read_all_outputs(eng)

                # convergence: another no-op build must be all cache hits
                r3 = eng.build(workers=2)
                self.assertTrue(r3.ok)
                for o in r3.outcomes.values():
                    self.assertEqual(o.status, TargetStatus.CACHE_HIT, o.name)

                # clean build in a pristine cache/output dir must match byte-for-byte
                clean = self.engine(ws, manifest, cache_dir=ws / ".clean_cas", build_dir=ws / ".clean_out")
                rc = clean.build(workers=1)
                self.assertTrue(rc.ok)
                clean_outputs = self.read_all_outputs(clean)
                self.assertEqual(incremental_outputs, clean_outputs, f"seed {seed}: incremental != clean")

    def test_same_length_mutations_reach_every_dependent(self) -> None:
        rng = random.Random(99)
        ws = self.ws("chain")
        manifest = self.make_workspace(rng, ws, n_targets=20, n_sources=3)
        eng = self.engine(ws, manifest, cache_dir=ws / ".c", build_dir=ws / ".o")
        eng.build()
        # every source edited with identical length
        for i in range(3):
            p = ws / f"src{i}.txt"
            p.write_text("Y" * p.stat().st_size, encoding="utf-8")
        r = eng.build()
        self.assertTrue(r.ok)
        # every target whose closure touches a source must rebuild; targets with
        # no inputs at all may stay cached, so only the outputs must match clean.
        clean = self.engine(ws, manifest, cache_dir=ws / ".c2", build_dir=ws / ".o2")
        clean.build()
        self.assertEqual(self.read_all_outputs(eng), self.read_all_outputs(clean))


if __name__ == "__main__":
    unittest.main()
