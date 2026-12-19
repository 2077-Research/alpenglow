# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Compare the event calendar with an independent binary heap on a geographic trial."""
from pathlib import Path
import shutil
import subprocess
import tempfile

from inputs import ROOT
from suite import OUTPUT, Trial
from streaming import check_trial, run


def main():
    case = Trial("diverse", 0.5, 25, 307)
    report = [case.key + "; independent stable heap vs Rust calendar, exact nanoseconds"]
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        # Compile a temporary copy, leaving the executable used by the sweep intact.
        for name in ("Cargo.toml", "Cargo.lock", "README.md"):
            shutil.copyfile(ROOT.parent / name, root / name)
        for name in ("src", "benches", ".cargo"):
            shutil.copytree(ROOT.parent / name, root / name)
        simulator = root / "src/bin/simulations/discrete_event_simulator.rs"
        text = simulator.read_text()
        start = text.index("/// The queued unit")
        end = text.index("/// Information about the environment", start)
        simulator.write_text(text[:start] + (ROOT / "checks/heap.rs").read_text() + text[end:])
        target = ROOT / "target/heap"
        subprocess.run(["cargo", "build", "--release", "--offline", "--locked", "--features",
                        "cli,simulations", "--bin", "simulations", "--target-dir", target, "-j", "4"],
                       cwd=root, check=True)
        binary = target / "release/simulations"

        heap = run(case, root=root / "heap", binary=binary)
        calendar = run(case, root=root / "calendar")
        report.extend(check_trial(calendar, heap))
    (OUTPUT / "clock-check.txt").write_text("\n".join(report) + "\n")
    print(report[0])


if __name__ == "__main__":
    main()
