# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Check the stock model output against pinned deadline-handoff traces."""
import hashlib
import json
import subprocess
import tempfile
from pathlib import Path
from inputs import ROOT, load_inputs, model_command


def main():
    expected = json.loads((ROOT / "checks/stock.json").read_text())["rosters"]
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        times = root / "submissions"
        times.write_text("".join(f"{i * 3_000_000}\n" for i in range(3000)))
        for roster, digests in expected.items():
            name, seed = roster.split("-")
            dest = root / roster
            command = model_command(load_inputs(name, int(seed)), "stock", times, dest,
                                    blocks=16, detail=name == "smoke")
            subprocess.run(command, check=True)
            actual = {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in dest.iterdir()}
            if actual != digests:
                raise ValueError(f"{roster} differs from the stock oracle")
            print(f"{roster}: {len(actual)} identical output files")


if __name__ == "__main__":
    main()
