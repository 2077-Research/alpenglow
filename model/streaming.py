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
import subprocess
import tempfile
from concurrent.futures import ProcessPoolExecutor
from itertools import product
from pathlib import Path

from inputs import BINARY, MAPS, cache, load_inputs, site_rate
from check_trials import check_stock, records as rows
from suite import (DEFAULT_SENDS, FILES, HEIGHTS, ISOLATED_DRAWS, MS, OUTPUT,
                   PACES, PAIRED, TICK, Trial, archives)


def write_rows(out, records):
    writer = csv.DictWriter(out, fieldnames=list(records[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(records)


def archive_csv(path, records):
    buf = io.StringIO()
    write_rows(buf, records)
    path.write_bytes(gzip.compress(buf.getvalue().encode(), mtime=0))


def measure(blocks, tags, wan, batch, load):
    hard = [row["receipt_ns"] for row in wan for _ in range(batch)]
    assert len(hard) == len(blocks)
    assert all(t >= r["seal_ns"] for r, t in zip(blocks, hard))
    events = [dict(height=i+1, open_ns=r["start_ns"], seal_ns=r["seal_ns"], hard_ns=t)
              for i, (r,t) in enumerate(zip(blocks, hard))]
    clients = [dict(tag, hard_ns=hard[tag["slot"]]) for tag in tags]
    for p in clients:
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


def sample_clients(blocks, case, tick_ns, validators):
    """Tag a subset of the fixed background payload without changing block sizes."""
    tags = iter([0]) if case.load == "idle" else tag_times(case.seed, blocks[-1]["seal_ns"] + 1)
    submit = next(tags)
    free = 0
    for block in blocks:
        for group in range(1, 5):
            deadline = block["start_ns"] + int(case.slot_ms * MS) * group // 4
            release = block["seal_ns"] if group == 4 else -(-deadline // tick_ns) * tick_ns
            for _ in range(case.sends // 4):
                start = max(submit, free)
                arrival = start + block["access_ns"] + (block["leader"] + 1) * 1024
                if arrival > release:
                    break
                yield dict(submit_ns=submit, at_leader_ns=arrival, included_ns=release,
                           slot=block["slot"], soft_ns=block["soft_ns"])
                free = start + validators * 1024
                submit = next(tags, None)
                if submit is None:
                    return


def run_nodes(work, inputs, case, index=0, tick_ns=TICK, binary=BINARY, *, detail=False, site_bps=0):
    idle = case.load == "idle"
    command = [binary, "--fixture", inputs[0], "--output", work, "--paired",
               "--blocks", str(8 if idle else case.heights), "--offset", str(4 * index),
               "--observer", str(inputs[2]), "--slot-ns", str(int(case.slot_ms * MS)),
               "--replay-pct", str(case.replay_pct), "--tick-ns", str(tick_ns),
               "--sends-per-block", str(case.sends),
               "--site-bps", str(site_bps)]
    if case.nominal:
        command.append("--nominal-consensus")
    if idle:
        command.append("--idle")
    if detail:
        command.append("--detail")
    subprocess.run(command, check=True)

    def source(name):
        blocks = rows(work / name / "blocks.csv")
        tags = list(sample_clients(blocks, case, tick_ns, inputs[1]))
        if detail:
            with (work / name / "clients.csv").open("w") as out:
                write_rows(out, tags)
        return blocks, tags

    stock = source("stock")
    lan = source("lan")
    first = source("single") if idle else lan
    return {
        "stock": measure(*stock, stock[0], 1, case.load),
        "one": measure(*first, rows(work / "one/blocks.csv"), 1, case.load),
        "eight": measure(*lan, rows(work / "eight/blocks.csv"), 8, case.load),
    }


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


def run(case: Trial, tick_ns=TICK, site_bps=0, *, root=None, binary=BINARY):
    idle = case.load == "idle"
    if root is None and binary != BINARY:
        raise ValueError("alternative binaries need a separate trial directory")
    base = cache(site_bps) if root is None else root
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
            result = run_nodes(work / f"case-{i}", inputs, case, i, tick_ns, binary, site_bps=site_bps)
            for mode, (probes, events, window) in result.items():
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
    result = run_nodes(work, inputs, case, detail=True)
    _, count, observer, _ = inputs
    source = rows(work / "lan/replicas.csv")
    starts = rows(work / "lan/blocks.csv")
    assert len(source) == count * len(starts) == 256
    assert all(row["first_shred_ns"] < row["seal_ns"] for row in starts)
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
    commands = ap.add_subparsers(dest="action", required=True)
    commands.add_parser("smoke")
    suite = commands.add_parser("suite", help="run all published cases once")
    run_parser = commands.add_parser("run", help="run a custom grid")
    for command in (suite, run_parser):
        command.add_argument("--workers", type=int, default=3)
    run_parser.add_argument("--site-bps", type=int, default=site_rate())
    clock=run_parser.add_mutually_exclusive_group()
    clock.add_argument("--tick-us",type=int)
    clock.add_argument("--tick-ns",type=int,default=TICK)
    run_parser.add_argument("--heights",type=int,default=HEIGHTS)
    run_parser.add_argument("--sends-per-block", type=int, nargs="+", default=[DEFAULT_SENDS])
    run_parser.add_argument("--nominal-consensus", action="store_true")
    run_parser.add_argument("--draws",type=int,default=ISOLATED_DRAWS)
    run_parser.add_argument("--maps",nargs="+",choices=MAPS,default=MAPS)
    run_parser.add_argument("--paces",nargs="+",type=float,default=PACES)
    run_parser.add_argument("--replay",nargs="+",type=int,choices=(0,25,50),default=(25,0,50))
    run_parser.add_argument("--seeds",nargs="+",type=int,default=PAIRED)
    run_parser.add_argument("--loads",nargs="+",choices=("idle","stream"),default=("stream","idle"))
    args=ap.parse_args()
    if args.action == "smoke":
        smoke()
        return
    if args.action == "suite":
        jobs = dict.fromkeys((case, tick, rate) for _, rate, trials in archives()
                             for case, tick in trials)
    else:
        tick=args.tick_ns if args.tick_us is None else args.tick_us*1000
        if tick <= 0 or not 16 <= args.heights <= 768 or args.heights % 8 or not 0 < args.draws <= 96:
            ap.error("use a positive tick, 16–768 heights in multiples of 8 and 1–96 draws")
        if any(n < 4 or n > 1020 or n % 4 for n in args.sends_per_block):
            ap.error("sends per block must be a multiple of 4 in 4..=1020")
        if not 0 <= args.site_bps < 2**64:
            ap.error("site bandwidth must fit in a nonnegative u64")
        axes = args.maps, args.paces, args.replay, args.seeds, args.loads, args.sends_per_block
        jobs = [(Trial(m, float(p), r, seed, load, args.heights, args.draws, sends,
                       args.nominal_consensus), tick, args.site_bps)
                for m, p, r, seed, load, sends in product(*axes)]
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        list(pool.map(run, *zip(*jobs)))


if __name__ == "__main__":
    main()
