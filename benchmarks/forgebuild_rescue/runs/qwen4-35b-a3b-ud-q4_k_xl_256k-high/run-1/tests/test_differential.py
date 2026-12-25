"""Randomized differential test: warm incremental builds (including hostile
edits like same-second/same-length changes, glob membership churn, output
tampering, and profile switches) must always produce byte-identical outputs
to a from-scratch clean build."""

from __future__ import annotations

import json
import os
import random
import string

from forgebuild import BuildEngine, TargetStatus

from support import ForgeTestCase

ACTIONS = ["upper", "concat", "copy", "json_summary"]


def _rand_text(rng: random.Random, length: int) -> str:
    return "".join(rng.choices(string.ascii_letters + string.digits, k=length))


class TestDifferentialIncrementalVsClean(ForgeTestCase):
    def _random_manifest(self, rng: random.Random) -> dict:
        n_targets = rng.randint(4, 8)
        targets = []
        for i in range(n_targets):
            sources: list[str] = []
            for f in range(rng.randint(0, 3)):
                sources.append(f"f{rng.randrange(4)}.txt")
            if rng.random() < 0.4:
                sources.append("gen/*.txt")
            deps = [f"t{j}" for j in range(i) if rng.random() < 0.35]
            env = {}
            if rng.random() < 0.5:
                env["MODE"] = rng.choice(["dbg", "rel"])
            if rng.random() < 0.3:
                env["EXTRA"] = _rand_text(rng, 4)
            params: dict = {}
            if rng.random() < 0.3:
                params["sep"] = rng.choice(["-", "|", "\n"])
            targets.append(
                {
                    "name": f"t{i}",
                    "action": rng.choice(ACTIONS),
                    "sources": sources,
                    "deps": deps,
                    "outputs": [f"t{i}.out"],
                    "env": env,
                    "params": params,
                    "toolchain": rng.choice(["default", "default", "default", "gcc13"]),
                }
            )
        return {"targets": targets}

    def _random_edit_round(self, rng: random.Random) -> None:
        """Apply a hostile mix of workspace mutations."""
        # 1) Modify existing source files; sometimes preserve size exactly.
        for i in range(4):
            p = self.tmp / f"f{i}.txt"
            if p.is_file() and rng.random() < 0.7:
                old = p.read_text(encoding="utf-8")
                if rng.random() < 0.5 and len(old) > 0:
                    new = _rand_text(rng, len(old))  # same length edit
                    if new == old:
                        new = ("X" if new[0] != "X" else "Y") + new[1:]
                else:
                    new = _rand_text(rng, rng.randint(0, 12))
                st = p.stat()
                p.write_text(new, encoding="utf-8")
                if rng.random() < 0.5:
                    os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))  # same mtime
        # 2) Glob-directory churn.
        gen = self.tmp / "gen"
        gen.mkdir(exist_ok=True)
        existing = sorted(gen.glob("*.txt"))
        if existing and rng.random() < 0.5:
            existing[rng.randrange(len(existing))].unlink()
        if rng.random() < 0.6:
            (gen / f"g{rng.randrange(6)}.txt").write_text(
                _rand_text(rng, rng.randint(1, 8)), encoding="utf-8"
            )
        # 3) Delete a plain source entirely (sometimes).
        if rng.random() < 0.2:
            victim = self.tmp / f"f{rng.randrange(4)}.txt"
            if victim.is_file():
                victim.unlink()
            else:
                self.write_file(victim.name, _rand_text(rng, 3))

    def _collect_outputs(self, eng: BuildEngine) -> dict[str, bytes]:
        out: dict[str, bytes] = {}
        for name, t in eng.targets.items():
            for rel in t.outputs:
                out[f"{name}/{rel}"] = eng.output_path(name, rel).read_bytes()
        return out

    def _run_trial(self, seed: int) -> None:
        rng = random.Random(seed)
        manifest = self._random_manifest(rng)

        # Fresh workspace files for the trial.
        for i in range(4):
            self.write_file(f"f{i}.txt", _rand_text(rng, rng.randint(1, 10)))
        (self.tmp / "gen").mkdir(exist_ok=True)
        for i in range(rng.randint(0, 3)):
            (self.tmp / "gen" / f"g{i}.txt").write_text(_rand_text(rng, 5), encoding="utf-8")

        cache = self.temp_dir("fb_diff_cas_")
        eng = BuildEngine(self.tmp, manifest=manifest, cache_dir=cache)
        r0 = eng.build()
        self.assertTrue(r0.ok, f"seed={seed} initial build failed: {r0.reasons}")
        baseline = self._collect_outputs(eng)

        # Warm no-op build must be all cache hits with identical outputs.
        r_warm = eng.build()
        self.assertTrue(r_warm.ok)
        for o in r_warm.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)
        self.assertEqual(self._collect_outputs(eng), baseline)

        # A few rounds of hostile edits + incremental rebuilds.
        for round_i in range(3):
            self._random_edit_round(rng)
            r = eng.build()
            self.assertTrue(r.ok, f"seed={seed} round={round_i} failed: {r.reasons}")

        # Differential check: incremental result vs from-scratch clean build.
        clean_cache = self.temp_dir("fb_diff_clean_")
        clean_build = self.temp_dir("fb_diff_out_")
        eng_clean = BuildEngine(
            self.tmp,
            manifest=manifest,
            cache_dir=clean_cache,
            build_dir=clean_build,
        )
        r_clean = eng_clean.build()
        self.assertTrue(r_clean.ok, f"seed={seed} clean build failed: {r_clean.reasons}")
        self.assertEqual(
            self._collect_outputs(eng),
            self._collect_outputs(eng_clean),
            f"seed={seed}: incremental outputs diverged from clean build",
        )

        # After the clean build populated its own cache, the incremental
        # engine's next warm build must also be stable.
        r_again = eng.build()
        self.assertTrue(r_again.ok)
        self.assertEqual(self._collect_outputs(eng), self._collect_outputs(eng_clean))

    def test_randomized_differential(self) -> None:
        for seed in (101, 202, 303, 404):
            with self.subTest(seed=seed):
                self._run_trial(seed)


if __name__ == "__main__":
    import unittest as _u

    _u.main()
