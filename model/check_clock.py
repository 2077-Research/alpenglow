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
        pipeline = root / "src/bin/simulations/alpenglow/latency/study/pipeline.rs"
        source = pipeline.read_text()
        calendar_import = "use crate::discrete_event_simulator::Calendar;"
        if source.count(calendar_import) != 1:
            raise RuntimeError("cannot identify the pipeline calendar import")
        shutil.copyfile(ROOT / "checks/heap.rs", pipeline.with_name("heap.rs"))
        heap_import = '#[path = "heap.rs"] mod heap; use heap::Calendar;'
        pipeline.write_text(source.replace(calendar_import, heap_import))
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
