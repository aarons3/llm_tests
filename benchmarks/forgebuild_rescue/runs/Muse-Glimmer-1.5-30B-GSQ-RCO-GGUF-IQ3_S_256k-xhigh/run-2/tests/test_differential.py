from __future__ import annotations

import random
import shutil
import tempfile
from pathlib import Path

from forgebuild import BuildEngine
from helpers import TempWorkspace


def _snapshot_outputs(eng, names):
    return {n: eng.output_path(n).read_text(encoding="utf-8") for n in names}


class TestDifferential(TempWorkspace):
    def test_random_incremental_matches_clean(self):
        rng = random.Random(42)
        n = 30
        names = [f"t{i}" for i in range(n)]
        targets = []
        for i, name in enumerate(names):
            self.write(f"src{i}.txt", f"init{i}")
            deps = [names[j] for j in rng.sample(range(i), min(i, rng.randint(0, 2))) ] if i else []
            action = rng.choice(["concat", "upper"])
            targets.append({"name": name, "action": action,
                            "sources": [f"src{i}.txt"], "deps": deps, "outputs": [f"{name}.out"]})
        manifest = {"targets": targets}
        eng = BuildEngine(self.tmp, manifest=manifest)
        self.assertTrue(eng.build().ok)

        # Mutate some sources, then compare incremental vs fresh clean build.
        for i in rng.sample(range(n), 6):
            self.write(f"src{i}.txt", f"mutated-{i}-{rng.randint(0, 999)}")

        incremental = eng.build()
        self.assertTrue(incremental.ok)
        inc_outputs = _snapshot_outputs(eng, names)

        clean_tmp = Path(tempfile.mkdtemp(prefix="fb_clean_"))
        self.addCleanup(lambda: shutil.rmtree(clean_tmp, ignore_errors=True))
        # Copy mutated workspace sources into clean workspace.
        for i in range(n):
            shutil.copy(self.tmp / f"src{i}.txt", clean_tmp / f"src{i}.txt")
        clean_eng = BuildEngine(clean_tmp, manifest=manifest)
        self.assertTrue(clean_eng.build().ok)
        clean_outputs = _snapshot_outputs(clean_eng, names)
        self.assertEqual(inc_outputs, clean_outputs)

    def test_random_edits_sequential_rounds(self):
        rng = random.Random(7)
        n = 12
        names = [f"r{i}" for i in range(n)]
        targets = []
        for i, name in enumerate(names):
            self.write(f"f{i}.txt", f"v{i}")
            deps = [names[i - 1]] if i else []
            targets.append({"name": name, "action": "concat",
                            "sources": [f"f{i}.txt"], "deps": deps, "outputs": [f"{name}.out"]})
        eng = BuildEngine(self.tmp, manifest={"targets": targets})
        eng.build()
        for _round in range(3):
            idx = rng.randrange(n)
            self.write(f"f{idx}.txt", f"round{ _round }-{idx}")
            r = eng.build()
            self.assertTrue(r.ok)
            # Downstream of the edited target must have rebuilt (or hit only if
            # its content coincidentally matches, which it cannot here).
            self.assertEqual(r.status_of(names[idx]).value, "BUILT")
            for j in range(idx + 1, n):
                self.assertEqual(r.status_of(names[j]).value, "BUILT")
            for j in range(idx):
                self.assertEqual(r.status_of(names[j]).value, "CACHE_HIT")
