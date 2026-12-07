# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Exercise the model CLI with the frozen four-validator fixture."""
import csv
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from inputs import ROOT, load_inputs


def records(path):
    with path.open() as f:
        return list(csv.DictReader(f))


class TrialTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def trial(self, label, *, role="stock", blocks=1, batch=1, offset=0, submit=0,
              weights=None, detail=False, output=None, pairs="-", site=0,
              return_ns=None, error=None, roster="smoke", slot_ns=20_000_000, handoff=None):
        base, count, observer, draws = load_inputs(roster, 307)
        submissions = self.root / (label + ".txt")
        submissions.write_text(f"{submit}\n")
        dest = output or self.root / label
        command = [ROOT / "target/release/alpenglow-model", role, count, observer,
                   slot_ns, 25, batch, blocks, 1]
        if return_ns is not None:
            command.append(return_ns)
        command.extend([weights or base / "weights.txt", base / "matrix.bin", draws,
                        offset, submissions, dest, pairs, int(detail)])
        env = {**os.environ, "MODEL_SITE_BPS": str(site)}
        env.pop("MODEL_HANDOFF", None)
        if handoff is not None:
            env["MODEL_HANDOFF"] = handoff
        run = subprocess.run(list(map(str, command)), capture_output=True, text=True, env=env)
        if error is None:
            self.assertEqual(run.returncode, 0, run.stderr)
        else:
            self.assertNotEqual(run.returncode, 0)
            self.assertIn(error, run.stderr)
        return dest

    def check_handoff(self, role, duration, early):
        for rule in (None, "reference"):
            label = f"{role}-{duration}-{rule}"
            trial = self.trial(label, role=role, blocks=6, slot_ns=duration,
                               detail=True, handoff=rule)
            blocks = records(trial / "blocks.csv")
            child = blocks[4]
            start = int(child["start_ns"])
            deadline = start + duration
            with (trial / "consensus.csv").open() as trace:
                # First qualifying parent certificate accepted and broadcast by the incoming leader.
                ready = min(int(ns) for ns, op, h, node, _, kind, _ in csv.reader(trace)
                            if op == "S" and h == "3" and node == child["leader"] and kind in ("2", "3", "4"))
            self.assertGreater(ready, start)
            self.assertEqual(ready < deadline, early)
            self.assertEqual(int(child["first_shred_ns"]), start + duration // 4)
            expected = max(ready, deadline) if rule is None else ready + duration
            self.assertEqual(int(child["seal_ns"]), expected)
            for index in (0, 1, 2, 3, 5):
                block = blocks[index]
                self.assertEqual(int(block["seal_ns"]) - int(block["start_ns"]), duration)

    def test_stock_handoff(self):
        self.check_handoff("stock", 400_000_000, early=True)
        self.check_handoff("stock", 20_000_000, early=False)
        self.trial("invalid-rule", handoff="unknown", error="MODEL_HANDOFF")

    def test_offset(self):
        self.trial("unaligned", blocks=5, offset=3, error="four")
        self.trial("single", offset=3)
        self.trial("aligned", blocks=5, offset=4)

    def test_isolated_submission(self):
        immediate = self.trial("immediate")
        delayed = self.trial("delayed", submit=100_000_000)
        first, = records(immediate / "clients.csv")
        later, = records(delayed / "clients.csv")
        for name in ["submit_ns", "at_leader_ns", "included_ns", "soft_ns"]:
            self.assertEqual(int(later[name]) - int(first[name]), 100_000_000)

    def test_overflowing_stake(self):
        weights = self.root / "weights"
        weights.write_text("18446744073709551615\n1\n1\n1\n")
        self.trial("overflow", weights=weights, error="total stake")

    def test_reused_directory(self):
        dest = self.trial("first", blocks=5, detail=True)
        before = {p.name: p.read_bytes() for p in dest.iterdir()}
        self.trial("second", output=dest, error="already exists")
        self.assertEqual(before, {p.name: p.read_bytes() for p in dest.iterdir()})
        fresh = self.root / "stale"
        fresh.mkdir()
        (fresh / "replicas.csv").write_text("old trace")
        self.trial("third", output=fresh, error="already exists")
        self.assertFalse((fresh / "blocks.csv").exists())

    def test_return_route(self):
        route = self.trial("route")
        explicit = self.trial("explicit", return_ns=100_000_000)
        first, = records(route / "blocks.csv")
        later, = records(explicit / "blocks.csv")
        self.assertEqual(int(later.pop("receipt_ns")) - int(first.pop("receipt_ns")), 99_000_000)
        self.assertEqual(first, later)
        self.trial("negative", return_ns=-1, error="nonnegative")


if __name__ == "__main__":
    unittest.main()
