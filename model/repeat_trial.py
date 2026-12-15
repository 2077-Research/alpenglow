# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Repeat one 512-block geographic comparison in a fresh directory and compare raw bytes."""
import tempfile
from pathlib import Path

from inputs import cache
from streaming import OUTPUT, check_trial, run

def main():
    base=cache()
    case=("diverse",20.0,25,307,"stream",512,16)
    key="-".join(map(str,case))
    expected=base/"runs-1"/key
    if not expected.is_dir():
        raise SystemExit("Run the 504-validator, 20 ms, seed 307 headline first.")
    report=[key]
    with tempfile.TemporaryDirectory(dir=base) as tmp:
        actual = run(case, root=Path(tmp))
        report.extend(check_trial(actual, expected))
    text="\n".join(report)+"\n"
    (OUTPUT/"repeat.txt").write_text(text)
    print(text,end="")

if __name__=="__main__":
    main()
