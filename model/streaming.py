# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Reproduce paired Alpenglow runs from the frozen rosters and upstream draws."""
import argparse
import bisect
import csv
import errno
import gzip
import io
import json
import random
import struct
import subprocess
import tempfile
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from itertools import product
from pathlib import Path

from inputs import ROOT, BINARY, MAPS, cache, load_inputs

PACES = (200, 100, 50, 20, 10, 1, 0.5, 0)
PAIRED = (307, 331, 359)
MS = 1000000
OUTPUT = ROOT / "results"
MODES = ("stock", "one", "eight")
TICK = 1
HEIGHTS = 128
ISOLATED_DRAWS = 16


def rows(path):
    with path.open() as f:
        return [{k: int(v) for k, v in r.items()} for r in csv.DictReader(f)]


def archive_csv(path, records):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(records[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(records)
    path.write_bytes(gzip.compress(buf.getvalue().encode(), mtime=0))


def execute(work, inputs, role, pace, pct, batch, count, offset, times, pair_input="-", detail=False, tick_ns=TICK, receipt_return_ns=None):
    base, n, observer, draws = inputs
    dest = work / (role + str(batch))
    dest.mkdir(exist_ok=True)
    command = [BINARY, role, n, observer, int(pace*MS), pct, batch, count, tick_ns]
    if receipt_return_ns is not None:
        command.append(receipt_return_ns)
    command.extend([base/"weights.txt", base/"matrix.bin", draws, offset,
               times, dest, pair_input, int(detail)])
    subprocess.run(list(map(str, command)), check=True)
    return dest


def measure(source, checkpoints, batch, load):
    blocks = rows(source / "blocks.csv")
    wan = rows(checkpoints / "blocks.csv")
    hard = [t for t in (r["receipt_ns"] for r in wan) for _ in range(batch)]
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
    seals = [r["seal_ns"] for r in blocks]
    lo, hi = seals[len(seals)//4], seals[len(seals)*3//4]
    assert lo < hi
    deliveries=sorted(hard)
    def prefix(t):
        return bisect.bisect_right(seals,t), bisect.bisect_right(deliveries,t)
    produced_start, hard_start = prefix(lo)
    produced_end, hard_end = prefix(hi)
    keep = [r for r in clients if lo <= r["submit_ns"] < hi]
    assert keep and clients[-1]["submit_ns"] >= hi
    depth = [p-f for p,f in map(prefix,(lo,(lo+hi)//2,hi))]
    rates = dict(window_ns=hi-lo, produced=produced_end-produced_start,
                 finalized=hard_end-hard_start, backlog_start=depth[0],
                 backlog_mid=depth[1], backlog_end=depth[2], heights=len(seals))
    return keep, events, rates


def simulate(work, inputs, pace, pct, index, count, times, load, detail=False, tick_ns=TICK):
    offset = 4*index
    stock = execute(work, inputs, "stock", pace, pct, 1, count if load=="stream" else 1,
                    offset, times, detail=detail, tick_ns=tick_ns)
    lan = execute(work, inputs, "lan", pace, pct, 1, count, offset, times, detail=detail, tick_ns=tick_ns)
    results = {}
    for mode, batch in zip(MODES, (1,1,8)):
        if mode == "stock":
            results[mode] = measure(stock, stock, 1, load)
            continue
        # In an isolated one-block trial future LAN traffic would contaminate the idle network.
        source = lan
        blocks = count
        if mode=="one" and load=="idle":
            single = work/"single"
            single.mkdir()
            blocks = 1
            source = execute(single, inputs, "lan", pace, pct, 1, blocks,
                             offset, times, detail=detail, tick_ns=tick_ns)
        wan = execute(work, inputs, "wan", pace, pct, batch, blocks, offset, times,
                      source/"pairs.bin", detail=detail, tick_ns=tick_ns)
        results[mode] = measure(source, wan, batch, load)
    return results


def run(case, tick_ns=TICK):
    name, pace, pct, seed, load, count, draws = case
    key = f"{name}-{pace}-{pct}-{seed}-{load}-{count}-{draws}"
    dest = cache() / f"runs-{tick_ns}" / key
    if (dest/"windows.json").exists():
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    inputs = load_inputs(name, seed)
    with tempfile.TemporaryDirectory(dir=cache()) as tmp:
        root = Path(tmp)
        export = root/"export"
        export.mkdir()
        clients, blocks, windows = [], [], []
        rng = random.Random(seed ^ 9121)
        times = root/"submissions"
        if load=="stream":
            # Tags sample the background of full blocks and share capacity with ordinary sends.
            times.write_text("".join(f"{t+rng.randrange(5*MS)}\n" for t in range(0, (count+16)*500*MS, 5*MS)))
        else:
            times.write_text("0\n")
        for i in range(draws if load=="idle" else 1):
            work=root/f"case-{i}"
            work.mkdir()
            outcome=simulate(work,inputs,pace,pct,i,count if load=="stream" else 8,times,load,tick_ns=tick_ns)
            for mode,(probes,events,window) in outcome.items():
                clients.extend(dict(mode=mode,draw=i,**r) for r in probes)
                blocks.extend(dict(mode=mode,draw=i,**r) for r in events)
                if window:
                    windows.append(dict(mode=mode, **window))
        archive_csv(export/"clients.csv.gz",clients)
        archive_csv(export/"blocks.csv.gz",blocks)
        (export/"windows.json").write_text(json.dumps(windows)+"\n")
        try:
            export.rename(dest)
        except OSError as error:
            if error.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                raise
            # Two workers can finish the same deterministic trial at the same time.
            for name in ("blocks.csv.gz", "clients.csv.gz", "windows.json"):
                if (export / name).read_bytes() != (dest / name).read_bytes():
                    raise ValueError(f"concurrent exports differ for {key}/{name}") from error
    print(key, flush=True)


def smoke():
    # Validate a fresh run even when a complete smoke trace already exists.
    with tempfile.TemporaryDirectory(dir=cache()) as tmp:
        work = Path(tmp) / "trial"
        work.mkdir()
        smoke_trial(work)
        dest = cache() / "smoke"
        try:
            work.rename(dest)
        except OSError as error:
            if error.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                raise
            for path in work.rglob("*"):
                if path.is_file() and path.read_bytes() != (dest / path.relative_to(work)).read_bytes():
                    raise ValueError(f"archived smoke output differs: {path.name}") from error


def smoke_trial(work):
    times=work/"submissions"
    times.write_text("".join(f"{t}\n" for t in range(0,20000*MS,5*MS)))
    inputs=load_inputs("smoke",307)
    result=simulate(work,inputs,20,25,0,64,times,"stream",detail=True)
    source=rows(work/"lan1/replicas.csv")
    starts=rows(work/"lan1/blocks.csv")
    assert len(source)==4*64
    assert all(r["first_shred_ns"]<r["seal_ns"] for r in starts)
    for r in source:
        assert r["decoded_ns"] <= r["executed_ns"] and (r["first_vote_ns"]<0 or r["first_vote_ns"]>=r["executed_ns"])
        assert r["executed_ns"] <= r["cert_ready_ns"] <= r["send_ns"] < r["arrival_ns"]
        assert r["replay_start_ns"]<=r["executed_ns"]
    for batch in (1,8):
        path=work/f"wan{batch}"
        replay=rows(path/"replay.csv")
        assert len(replay)==len(source)
        for i,(p,s) in enumerate(zip(replay,source)):
            assert p["arrival_ns"]==s["arrival_ns"] and p["node"]==s["node"]
            previous=0 if i<4 else replay[i-4]["replay_end_ns"]
            assert p["replay_start_ns"]==max(previous,p["arrival_ns"])
            assert p["replay_end_ns"]-p["replay_start_ns"]==5*MS
        replicas = rows(path/"replicas.csv")
        for v in replicas:
            p=replay[((v["slot"]+1)*batch-1)*4+v["node"]]
            assert v["first_vote_ns"]==-1 or v["first_vote_ns"]>=max(v["proposal_received_ns"],p["replay_end_ns"])
        for block in rows(path/"blocks.csv"):
            h = block["slot"]
            observer = inputs[2]
            end = replay[((h+1)*batch-1)*inputs[1]+observer]["replay_end_ns"]
            replica = replicas[h*inputs[1]+observer]
            assert block["executed_ns"] == end
            assert block["checkpoint_ready_ns"] == max(end, replica["proposal_received_ns"])
        hard=result["one" if batch==1 else "eight"][1]
        assert all(r["hard_ns"]>=r["seal_ns"] for r in hard)
    assert any(r["height"]==1 and r["replay_start_ns"]<starts[7]["seal_ns"]
               for r in rows(work/"wan8/replay.csv"))
    h8=rows(work/"wan8/blocks.csv")[0]
    assert starts[8]["start_ns"]<h8["final_ns"]
    assert any(h8["start_ns"]<b["seal_ns"]<h8["final_ns"] for b in starts[8:])
    assert result["one"][0][0]["soft_ns"]==result["eight"][0][0]["soft_ns"]
    # Delay one parent at a follower to exercise both dependencies, even on lossless links.
    delayed = work/"delayed"
    delayed.mkdir(exist_ok=True)
    raw = bytearray((work/"lan1/pairs.bin").read_bytes())
    observer = inputs[2]
    observer=(h8["leader"]+1)%inputs[1]
    first_proposal = rows(work/"wan8/replicas.csv")[observer]["proposal_received_ns"]
    struct.pack_into("<q", raw, observer*16, first_proposal + 40*MS)
    pair_file = delayed/"arrivals.bin"
    pair_file.write_bytes(raw)
    wan = execute(delayed,inputs,"wan",20,25,8,len(starts),0,times,pair_file,detail=True)
    chain = [r for r in rows(wan/"replay.csv") if r["node"]==observer]
    assert chain[1]["arrival_ns"] < chain[0]["arrival_ns"]
    assert chain[1]["replay_start_ns"] == chain[0]["replay_end_ns"]
    vote = rows(wan/"replicas.csv")[observer]
    assert vote["proposal_received_ns"] < chain[7]["replay_end_ns"] <= vote["first_vote_ns"]
    assert result["eight"][1][0]["hard_ns"]>=starts[7]["seal_ns"]
    print("PASS: four pairs, 64 blocks, 256 certified transfers, overlap, out-of-order arrivals and replay-gated voting")


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("action",choices=["smoke","run"])
    ap.add_argument("--workers",type=int,default=3)
    clock=ap.add_mutually_exclusive_group()
    clock.add_argument("--tick-us",type=int)
    clock.add_argument("--tick-ns",type=int,default=TICK)
    ap.add_argument("--heights",type=int,default=HEIGHTS)
    ap.add_argument("--draws",type=int,default=ISOLATED_DRAWS)
    ap.add_argument("--maps",nargs="+",choices=MAPS,default=MAPS)
    ap.add_argument("--paces",nargs="+",type=float,default=PACES)
    ap.add_argument("--replay",nargs="+",type=int,choices=(0,25,50),default=(25,0,50))
    ap.add_argument("--seeds",nargs="+",type=int,default=PAIRED)
    ap.add_argument("--loads",nargs="+",choices=("idle","stream"),default=("stream","idle"))
    args=ap.parse_args()
    tick=args.tick_ns if args.tick_us is None else args.tick_us*1000
    assert tick>0
    assert args.heights>=16 and args.heights%8==0 and args.heights<=768
    assert 0<args.draws<=96
    cache()
    if args.action=="smoke":
        smoke()
        return
    cases=[(m,float(p),r,s,l,args.heights,args.draws) for r,l,m,p,s in
           product(args.replay,args.loads,args.maps,args.paces,args.seeds)]
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        list(pool.map(partial(run,tick_ns=tick),cases,chunksize=1))


if __name__=="__main__":
    main()
