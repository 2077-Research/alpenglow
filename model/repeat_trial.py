# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Repeat one 512-block geographic comparison in a fresh directory and compare raw bytes."""
import tempfile
from pathlib import Path

from inputs import cache
from suite import LONG, OUTPUT, Trial
from streaming import check_trial, run


def main():
    case = Trial("diverse", 20., 25, 307, heights=LONG)
    expected = case.directory(cache())
    if not expected.is_dir():
        raise SystemExit("Run the 504-validator, 20 ms, seed 307 headline first.")
    with tempfile.TemporaryDirectory(dir=cache()) as tmp:
        actual = run(case, root=Path(tmp))
        report = [case.key, *check_trial(actual, expected)]
    (OUTPUT / "repeat.txt").write_text("\n".join(report) + "\n")
    print(*report, sep="\n")


if __name__ == "__main__":
    main()
