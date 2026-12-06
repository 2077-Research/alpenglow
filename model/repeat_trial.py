# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Repeat one 512-block geographic comparison in a fresh directory and compare raw bytes."""
import hashlib
import tempfile
from pathlib import Path
from unittest.mock import patch

from inputs import cache
from streaming import OUTPUT, run

def main():
    base=cache()
    case=("diverse",20.0,25,307,"stream",512,16)
    key="-".join(map(str,case))
    expected=base/"runs-1"/key
    if not expected.is_dir():
        raise SystemExit("Run the 504-validator, 20 ms, seed 307 headline first.")
    report=[key]
    with tempfile.TemporaryDirectory(dir=base) as tmp:
        # Only isolate the trial output. The immutable permutation and link inputs stay paired.
        with patch("streaming.cache",return_value=Path(tmp)):
            run(case)
        for name in ("clients.csv.gz","blocks.csv.gz","windows.json"):
            data=(Path(tmp)/"runs-1"/key/name).read_bytes()
            if data!=(expected/name).read_bytes():
                raise ValueError(f"Repeated {name} differs")
            report.append(f"{hashlib.sha256(data).hexdigest()} {name}")
    text="\n".join(report)+"\n"
    (OUTPUT/"repeat.txt").write_text(text)
    print(text,end="")

if __name__=="__main__":
    main()
