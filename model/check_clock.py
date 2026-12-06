# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Compare the event calendar with an independent binary heap on a geographic trial."""
import hashlib
from pathlib import Path
import shutil
import subprocess
import tempfile
from unittest.mock import patch

from inputs import ROOT
from streaming import OUTPUT, run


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

        heap = root / "heap"
        calendar = root / "calendar"
        heap.mkdir()
        calendar.mkdir()
        with patch("streaming.cache", return_value=heap), patch("streaming.BINARY", binary):
            run(case)
        with patch("streaming.cache", return_value=calendar):
            run(case)

        for name in ("clients.csv.gz", "blocks.csv.gz", "windows.json"):
            path = Path("runs-1") / key / name
            actual = (calendar / path).read_bytes()
            if actual != (heap / path).read_bytes():
                raise ValueError(f"event heap and calendar differ in {name}")
            report.append(f"{hashlib.sha256(actual).hexdigest()} {name}")
    (OUTPUT / "clock-check.txt").write_text("\n".join(report) + "\n")
    print(report[0])


if __name__ == "__main__":
    main()
