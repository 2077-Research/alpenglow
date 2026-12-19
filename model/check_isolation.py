# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Check the same baseline alone, in the shared queue and optionally from its own branch."""
import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile

from inputs import BINARY, MAPS, load_inputs
from check_trials import records


def main():
    for name in MAPS:
        path, n, observer, _ = load_inputs(name, 307)
        with tempfile.TemporaryDirectory() as tmp:
            paired = Path(tmp) / "paired"
            args = ["--fixture", path, "--blocks", "16", "--detail", "--observer", str(observer)]
            subprocess.run([BINARY, *args, "--paired", "--output", paired], check=True)
            for i, exe in enumerate([BINARY, *sys.argv[1:]]):
                alone = Path(tmp) / str(i)
                subprocess.run([exe, *args, "--output", alone], check=True)
                for file, count in (("blocks.csv", 16), ("replicas.csv", 16*n)):
                    expected = records(alone / "stock" / file)
                    actual = records(paired / "stock" / file)
                    assert len(expected) == len(actual) == count
                    for left, right in zip(expected, actual):
                        assert all(right[k] == v for k, v in left.items()), (left, right)
            digest = hashlib.sha256((paired / "stock/replicas.csv").read_bytes()).hexdigest()
            print(name, n * 16, "replica rows agree", digest)


if __name__ == "__main__":
    main()
