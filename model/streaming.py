# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Reproduce paired Alpenglow runs from the frozen rosters and upstream draws."""
import argparse
import bisect
import csv
import errno
import hashlib
import gzip
import io
import json
import random
import os
import subprocess
import tempfile
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from itertools import product
from pathlib import Path
from typing import NamedTuple

from inputs import ROOT, BINARY, MAPS, cache, load_inputs

PACES = (200, 100, 50, 20, 10, 1, 0.5, 0)
PAIRED = (307, 331, 359)
MS = 1000000
OUTPUT = ROOT / "results"
MODES = ("stock", "one", "eight")
TICK = 1
HEIGHTS = 128
ISOLATED_DRAWS = 16
LONG = 512
DEFAULT_SENDS = 512
FILES = ("clients.csv.gz", "blocks.csv.gz", "windows.json")


class Trial(NamedTuple):
    roster: str
    slot_ms: float
    replay_pct: int
    seed: int
    load: str = "stream"
    heights: int = HEIGHTS
    draws: int = ISOLATED_DRAWS
    sends: int = DEFAULT_SENDS
    nominal: bool = False

    @property
    def key(self):
        return "-".join(map(str, (*self[:-1], "nominal" if self.nominal else "measured")))

    def directory(self, base, tick_ns=TICK):
        return base / f"runs-{tick_ns}" / self.key


def rows(path):
    with path.open() as f:
        return [{k: int(v) for k, v in r.items()} for r in csv.DictReader(f)]


def archive_csv(path, records):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(records[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(records)
    path.write_bytes(gzip.compress(buf.getvalue().encode(), mtime=0))


def measure(source, checkpoints, batch, load):
    blocks = rows(source / "blocks.csv")
    wan = blocks if source == checkpoints else rows(checkpoints / "blocks.csv")
    hard = [row["receipt_ns"] for row in wan for _ in range(batch)]
    assert len(hard) == len(blocks)
    assert all(t >= r["seal_ns"] for r, t in zip(blocks, hard))
    events = [dict(height=i+1, open_ns=r["start_ns"], seal_ns=r["seal_ns"], hard_ns=t)
              for i, (r,t) in enumerate(zip(blocks, hard))]
    clients = rows(source / "clients.csv")
    for p in clients:
        p["hard_ns"] = hard[p["slot"]]
        assert p["submit_ns"] <= p["at_leader_ns"] <= p["included_ns"] <= p["hard_ns"]
        assert p["soft_ns"] >= p["included_ns"]
    if load == "idle":
        assert clients[0]["submit_ns"] == 0 and len(clients) == 1
        return clients, events, {}
    lo, hi, rates = production_window(events)
    keep = [r for r in clients if lo <= r["submit_ns"] < hi]
    assert keep and clients[-1]["submit_ns"] >= hi
    return keep, events, rates


def production_window(events):
    """Count seals and client receipts during the middle half of block production."""
    seals = [r["seal_ns"] for r in events]
    deliveries = sorted(r["hard_ns"] for r in events)
    lo, hi = seals[len(seals)//4], seals[len(seals)*3//4]
    assert lo < hi and seals == sorted(seals)

    def counts(at):
        return bisect.bisect_right(seals, at), bisect.bisect_right(deliveries, at)

    start, mid, end = map(counts, (lo, (lo + hi) // 2, hi))
    rates = dict(window_ns=hi - lo, produced=end[0] - start[0], finalized=end[1] - start[1],
                 backlog_start=start[0] - start[1], backlog_mid=mid[0] - mid[1],
                 backlog_end=end[0] - end[1], heights=len(seals))
    return lo, hi, rates


def sample_clients(source, case, tick_ns, validators):
    """Tag a subset of the fixed background payload without changing block sizes."""
    blocks = rows(source / "blocks.csv")
    tags = iter([0]) if case.load == "idle" else tag_times(case.seed, blocks[-1]["seal_ns"] + 1)
    submit = next(tags)
    free = 0
    with (source / "clients.csv").open("w") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(("submit_ns", "at_leader_ns", "included_ns", "slot", "soft_ns"))
        for block in blocks:
            for group in range(1, 5):
                deadline = block["start_ns"] + int(case.slot_ms * MS) * group // 4
                release = block["seal_ns"] if group == 4 else -(-deadline // tick_ns) * tick_ns
                for _ in range(case.sends // 4):
                    start = max(submit, free)
                    arrival = start + block["access_ns"] + (block["leader"] + 1) * 1024
                    if arrival > release:
                        break
                    writer.writerow((submit, arrival, release, block["slot"], block["soft_ns"]))
                    free = start + validators * 1024
                    submit = next(tags, None)
                    if submit is None:
                        return


def run_nodes(work, inputs, case, index=0, tick_ns=TICK, binary=BINARY, *, detail=False):
    idle = case.load == "idle"
    command = [binary, "--fixture", inputs[0], "--output", work, "--paired",
               "--blocks", str(8 if idle else case.heights), "--offset", str(4 * index),
               "--observer", str(inputs[2]), "--slot-ns", str(int(case.slot_ms * MS)),
               "--replay-pct", str(case.replay_pct), "--tick-ns", str(tick_ns),
               "--sends-per-block", str(case.sends),
               "--site-bps", os.environ.get("MODEL_SITE_BPS", "0")]
    if case.nominal:
        command.append("--nominal-consensus")
    if idle:
        command.append("--idle")
    if detail:
        command.append("--detail")
    subprocess.run(command, check=True)
    stock, lan = work / "stock", work / "lan"
    first = work / "single" if idle else lan
    for source in dict.fromkeys((stock, lan, first)):
        sample_clients(source, case, tick_ns, inputs[1])
    return {"stock": (stock, stock, 1), "one": (first, work / "one", 1), "eight": (lan, work / "eight", 8)}


def publish(source, dest):
    """Concurrent workers can publish the same trial only if every file agrees."""
    try:
        source.rename(dest)
    except OSError as error:
        if error.errno not in (errno.EEXIST, errno.ENOTEMPTY):
            raise
        compare_files(source, dest)


def compare_files(left, right):
    def files(folder):
        return sorted(p.relative_to(folder) for p in folder.rglob("*") if p.is_file())

    names = files(left)
    if not names or names != files(right):
        raise ValueError(f"Trial files differ in {left} and {right}")
    digests = {}
    for name in names:
        data = (left / name).read_bytes()
        if data != (right / name).read_bytes():
            raise ValueError(f"Trial output differs for {name} in {left} and {right}")
        digests[str(name)] = hashlib.sha256(data).hexdigest()
    return digests


def check_trial(actual, expected):
    digests = compare_files(actual, expected)
    return [f"{digests[name]} {name}" for name in FILES]


def tag_times(seed, end):
    rng = random.Random(seed ^ 9121)
    for t in range(0, end, 5 * MS):
        yield t + rng.randrange(5 * MS)


def run(case: Trial, tick_ns=TICK, *, root=None, binary=BINARY):
    idle = case.load == "idle"
    if root is None and binary != BINARY:
        raise ValueError("alternative binaries need a separate trial directory")
    base = cache() if root is None else root
    dest = case.directory(base, tick_ns)
    if all((dest / name).is_file() for name in FILES):
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    inputs = load_inputs(case.roster, case.seed)
    with tempfile.TemporaryDirectory(dir=base) as tmp:
        work = Path(tmp)
        export = work / "export"
        export.mkdir()
        clients, blocks, windows = [], [], []
        for i in range(case.draws if idle else 1):
            paths = run_nodes(work / f"case-{i}", inputs, case, i, tick_ns, binary)
            for mode, paths_for_mode in paths.items():
                probes, events, window = measure(*paths_for_mode, case.load)
                clients.extend(dict(mode=mode,draw=i,**r) for r in probes)
                blocks.extend(dict(mode=mode,draw=i,**r) for r in events)
                if window:
                    windows.append(dict(mode=mode, **window))
        archive_csv(export / "clients.csv.gz", clients)
        archive_csv(export / "blocks.csv.gz", blocks)
        (export/"windows.json").write_text(json.dumps(windows)+"\n")
        publish(export, dest)
    print(case.key, flush=True)
    return dest


def smoke():
    base = cache()
    with tempfile.TemporaryDirectory(dir=base) as tmp:
        work = Path(tmp) / "trial"
        smoke_trial(work)
        publish(work, base / "smoke")


def smoke_trial(work):
    case = Trial("smoke", 20., 25, 307, heights=64)
    inputs = load_inputs(case.roster, case.seed)
    paths = run_nodes(work, inputs, case, detail=True)
    result = {mode: measure(*files, "stream") for mode, files in paths.items()}
    _, count, observer, _ = inputs
    source = rows(work / "lan/replicas.csv")
    starts = rows(work / "lan/blocks.csv")
    assert len(source) == count * len(starts) == 256
    assert all(row["first_shred_ns"] < row["seal_ns"] for row in starts)
    from check_trials import check_stock
    check_stock(work / "stock", 20 * MS)
    check_stock(work / "lan", 20 * MS)
    assert all(row["soft_ns"] == row["receipt_ns"] for row in starts)
    assert rows(work / "one/replay.csv") == rows(work / "eight/replay.csv")

    for batch in (1, 8):
        path = work / ("one" if batch == 1 else "eight")
        replay = rows(path / "replay.csv")
        previous = [0] * count
        for block, delivery in zip(replay, source, strict=True):
            node = block["node"]
            assert (block["height"], node) == (delivery["slot"] + 1, delivery["node"])
            assert block["arrival_ns"] > delivery["final_ns"]
            assert block["replay_start_ns"] == max(previous[node], block["arrival_ns"])
            assert block["replay_end_ns"] == block["replay_start_ns"] + 5 * MS
            previous[node] = block["replay_end_ns"]

        blocks = rows(path / "blocks.csv")
        for replica in rows(path / "replicas.csv"):
            slot, node = replica["slot"], replica["node"]
            last = (slot + 1) * batch - 1
            end = replay[last * count + node]["replay_end_ns"]
            ready = max(end, replica["proposal_received_ns"])
            assert replica["executed_ns"] == end
            assert replica["vote_ns"] >= ready
            if node == observer:
                assert blocks[slot]["executed_ns"] == end
                assert blocks[slot]["checkpoint_ready_ns"] == ready

    h8 = rows(work / "eight/blocks.csv")[0]
    assert any(row["height"] == 1 and row["replay_start_ns"] < starts[7]["seal_ns"]
               for row in rows(work / "eight/replay.csv"))
    assert starts[8]["start_ns"] < h8["final_ns"]
    assert any(h8["start_ns"] < block["seal_ns"] < h8["final_ns"] for block in starts[8:])
    assert result["one"][0][0]["soft_ns"] == result["eight"][0][0]["soft_ns"]

    assert result["eight"][1][0]["hard_ns"] >= starts[7]["seal_ns"]
    print("PASS four pairs, 64 blocks, 256 certified transfers, overlapping replay and gated votes")


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("action",choices=["smoke","run"])
    ap.add_argument("--workers",type=int,default=3)
    clock=ap.add_mutually_exclusive_group()
    clock.add_argument("--tick-us",type=int)
    clock.add_argument("--tick-ns",type=int,default=TICK)
    ap.add_argument("--heights",type=int,default=HEIGHTS)
    ap.add_argument("--sends-per-block", type=int, nargs="+", default=[DEFAULT_SENDS])
    ap.add_argument("--nominal-consensus", action="store_true")
    ap.add_argument("--draws",type=int,default=ISOLATED_DRAWS)
    ap.add_argument("--maps",nargs="+",choices=MAPS,default=MAPS)
    ap.add_argument("--paces",nargs="+",type=float,default=PACES)
    ap.add_argument("--replay",nargs="+",type=int,choices=(0,25,50),default=(25,0,50))
    ap.add_argument("--seeds",nargs="+",type=int,default=PAIRED)
    ap.add_argument("--loads",nargs="+",choices=("idle","stream"),default=("stream","idle"))
    args=ap.parse_args()
    tick=args.tick_ns if args.tick_us is None else args.tick_us*1000
    if tick <= 0 or not 16 <= args.heights <= 768 or args.heights % 8 or not 0 < args.draws <= 96:
        ap.error("use a positive tick, 16–768 heights in multiples of 8 and 1–96 draws")
    if any(n < 4 or n > 1020 or n % 4 for n in args.sends_per_block):
        ap.error("sends per block must be a multiple of 4 in 4..=1020")
    if args.action == "smoke":
        smoke()
        return
    cases = [Trial(m, float(p), r, s, load, args.heights, args.draws, sends, args.nominal_consensus)
             for m, p, r, s, load, sends in product(args.maps, args.paces, args.replay, args.seeds, args.loads, args.sends_per_block)]
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        list(pool.map(partial(run,tick_ns=tick),cases,chunksize=1))


if __name__=="__main__":
    main()
