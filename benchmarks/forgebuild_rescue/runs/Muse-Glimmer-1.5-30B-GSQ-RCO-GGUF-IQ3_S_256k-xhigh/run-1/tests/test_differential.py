import random
import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine


class Differential(unittest.TestCase):
    def setUp(self):
        self.base = Path(tempfile.mkdtemp(prefix="fb_diff_"))

    def tearDown(self):
        shutil.rmtree(self.base, ignore_errors=True)

    def _build_workspace(self, root, rng):
        root.mkdir(parents=True)
        targets = []
        # Chain of 12 targets, each with its own source file
        for i in range(12):
            (root / f"f{i}.txt").write_text(f"content-{i}-{rng.randint(0, 999)}", encoding="utf-8")
            if i == 0:
                targets.append({"name": f"t{i}", "action": "upper", "sources": [f"f{i}.txt"], "outputs": [f"t{i}.out"]})
            else:
                targets.append({"name": f"t{i}", "action": "concat", "sources": [f"f{i}.txt"],
                                "deps": [f"t{i-1}"], "outputs": [f"t{i}.out"]})
        return {"targets": targets}

    def test_incremental_matches_clean(self):
        rng = random.Random(12345)
        ws_inc = self.base / "inc"
        manifest = self._build_workspace(ws_inc, rng)
        eng_inc = BuildEngine(ws_inc, manifest=manifest)
        self.assertTrue(eng_inc.build().ok)

        for round_no in range(5):
            # Mutate a random subset of source files (sometimes same-length)
            mutated = {}
            for i in range(12):
                if rng.random() < 0.4:
                    old = (ws_inc / f"f{i}.txt").read_text(encoding="utf-8")
                    if rng.random() < 0.5 and len(old) > 2:
                        # Same length replacement
                        new = old[:-1] + ("X" if old[-1] != "X" else "Y")
                    else:
                        new = f"round{round_no}-t{i}-{rng.randint(0, 9999)}"
                    (ws_inc / f"f{i}.txt").write_text(new, encoding="utf-8")
                    mutated[i] = new
            # Incremental build
            r_inc = eng_inc.build(workers=2)
            self.assertTrue(r_inc.ok, f"round {round_no}")

            # Clean build: fresh workspace + fresh cache with identical files
            ws_clean = self.base / f"clean{round_no}"
            ws_clean.mkdir()
            for i in range(12):
                shutil.copy(ws_inc / f"f{i}.txt", ws_clean / f"f{i}.txt")
            eng_clean = BuildEngine(ws_clean, manifest=manifest)
            r_clean = eng_clean.build()
            self.assertTrue(r_clean.ok)

            for i in range(12):
                inc_out = (ws_inc / ".forge" / "out" / f"t{i}" / f"t{i}.out").read_bytes()
                clean_out = (ws_clean / ".forge" / "out" / f"t{i}" / f"t{i}.out").read_bytes()
                self.assertEqual(inc_out, clean_out, f"round {round_no} target t{i} diverged")


if __name__ == "__main__":
    unittest.main()
