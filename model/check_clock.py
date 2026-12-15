# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Compare the event calendar with an independent binary heap on a geographic trial."""
from pathlib import Path
import shutil
import subprocess
import tempfile

from inputs import ROOT
from streaming import OUTPUT, check_trial, run


def main():
    case = ("diverse", 0.5, 25, 307, "stream", 128, 16)
    key = "-".join(map(str, case))
    report = [key + "; independent stable heap vs Rust calendar, exact nanoseconds"]
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        source = root / "src"
        shutil.copytree(ROOT / "src", source)
        shutil.copyfile(ROOT / "checks/heap.rs", source / "clock.rs")
        binary = root / "heap-model"
        subprocess.run(["rustc", "--edition=2024", "-O", source / "main.rs", "-o", binary], check=True)

        heap = run(case, root=root / "heap", binary=binary)
        calendar = run(case, root=root / "calendar")
        report.extend(check_trial(calendar, heap))
    (OUTPUT / "clock-check.txt").write_text("\n".join(report) + "\n")
    print(report[0])


if __name__ == "__main__":
    main()
