# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Check every Rust trial against a supplied C++ results directory."""
import argparse
import csv
import json
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent

def compare(reference):
    current=ROOT/"results"
    comparisons={}
    for name in ("trials.zip","site-trials.zip","smoke.zip"):
        with zipfile.ZipFile(reference/name) as a, zipfile.ZipFile(current/name) as b:
            if set(a.namelist()) != set(b.namelist()):
                raise ValueError(f"{name}: member lists differ")
            for member in a.namelist():
                if a.read(member) != b.read(member):
                    raise ValueError(f"{name}: {member} differs")
            comparisons[name]=len(a.namelist())
    for name in ("summary.csv","seeds.csv","site.csv","precision.csv"):
        if (reference/name).read_bytes()!=(current/name).read_bytes():
            raise ValueError(f"{name}: table bytes differ")
        with (current/name).open() as f: comparisons[name]=sum(1 for _ in csv.DictReader(f))
    return comparisons

if __name__=="__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("reference",type=Path)
    args=ap.parse_args()
    print(json.dumps(compare(args.reference),indent=2))
