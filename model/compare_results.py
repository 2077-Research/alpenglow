# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Check every Rust trial against a supplied C++ results directory."""
import argparse
import csv
import json
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent

def check_wan_blocks(old, new, replay_ends):
    """Check the new replay column independently and map the old readiness column."""
    before = csv.DictReader(old.decode().splitlines())
    after = csv.DictReader(new.decode().splitlines())
    if after.fieldnames != [*before.fieldnames, "checkpoint_ready_ns"]:
        raise ValueError("unexpected WAN block columns")
    for prior, current, end in zip(before, after, replay_ends, strict=True):
        ready = current.pop("checkpoint_ready_ns")
        if int(current["executed_ns"]) != end or end > int(ready):
            raise ValueError(f"incorrect replay time or readiness at checkpoint {current['slot']}")
        current["executed_ns"] = ready
        if current != prior:
            raise ValueError(f"WAN checkpoint {current['slot']} differs from the reference")


def is_wan_block(path):
    return path.name == "blocks.csv" and path.parent.name in ("wan1", "wan8")


def compare(reference, current):
    manifest = json.loads((current / "run.json").read_text())
    if manifest.get("source_handoff", "reference") != "reference":
        raise ValueError("C++ comparison requires a reference-timer Rust archive; pass --rust-results")
    comparisons={}
    checked_traces=[]
    for name in ("trials.zip","site-trials.zip","smoke.zip"):
        with zipfile.ZipFile(reference/name) as a, zipfile.ZipFile(current/name) as b:
            if set(a.namelist()) != set(b.namelist()):
                raise ValueError(f"{name}: member lists differ")
            for member in a.namelist():
                path = Path(member)
                if name == "smoke.zip" and is_wan_block(path):
                    batch = int(path.parent.name[3:])
                    trace = a.read(str(path.with_name("replay.csv"))).decode().splitlines()
                    ends = (int(r["replay_end_ns"]) for r in csv.DictReader(trace)
                            if int(r["node"]) == 0 and int(r["height"]) % batch == 0)
                    check_wan_blocks(a.read(member), b.read(member), ends)
                    checked_traces.append(member)
                elif a.read(member) != b.read(member):
                    raise ValueError(f"{name}: {member} differs")
            comparisons[name]=len(a.namelist())
    for name in ("summary.csv","seeds.csv","site.csv","precision.csv"):
        if (reference/name).read_bytes()!=(current/name).read_bytes():
            raise ValueError(f"{name}: table bytes differ")
        with (current/name).open() as f: comparisons[name]=sum(1 for _ in csv.DictReader(f))
    comparisons["smoke_wan_traces_with_separate_replay_and_readiness"] = sorted(checked_traces)
    return comparisons

if __name__=="__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("reference",type=Path)
    ap.add_argument("--rust-results", type=Path, default=ROOT/"results")
    args=ap.parse_args()
    print(json.dumps(compare(args.reference, args.rust_results),indent=2))
