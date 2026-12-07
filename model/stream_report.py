# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Archive paired trials and rebuild their statistics directly from client and block events."""
import argparse
import bisect
import csv
import gzip
import hashlib
import io
import json
import math
import random
import zipfile
from collections import defaultdict
from itertools import product

from inputs import cache
from streaming import HEIGHTS, ISOLATED_DRAWS, MAPS, MODES, MS, OUTPUT, PACES, PAIRED, TICK

LONG = 512
PERCENTILES = ((50, .5), (95, .95), (99, .99), (999, .999))
RAW = OUTPUT/"trials.zip"


def cases():
    for name, pace, seed in product(MAPS, PACES, PAIRED):
        for pct, load in product((0,25,50), ("idle","stream")):
            yield name, float(pace), pct, seed, load, HEIGHTS
        yield name, float(pace), 25, seed, "stream", LONG


def key(case):
    return "-".join(map(str,(*case, ISOLATED_DRAWS)))


def member(z, name, data):
    z.writestr(zipfile.ZipInfo(str(name), (1980,1,1,0,0,0)), data)


def pack():
    OUTPUT.mkdir(parents=True,exist_ok=True)
    base = cache() / f"runs-{TICK}"
    missing = [key(c) for c in cases() if not (base/key(c)/"windows.json").exists()]
    if missing:
        raise SystemExit(f"{len(missing)} trial groups missing, starting with {missing[0]}")
    temporary=RAW.with_suffix(".tmp")
    with zipfile.ZipFile(temporary,"w") as z:
        for case in cases():
            folder=key(case)
            for file in ("blocks.csv.gz","clients.csv.gz","windows.json"):
                member(z, f"{folder}/{file}", (base/folder/file).read_bytes())
        for name in MAPS:
            folder=key((name,.5,25,307,"stream",HEIGHTS))
            for tick in (1000,10000):
                for file in ("blocks.csv.gz","clients.csv.gz","windows.json"):
                    member(z,f"tick-{tick}/{folder}/{file}",(cache()/f"runs-{tick}"/folder/file).read_bytes())
    temporary.replace(RAW)
    smoke=cache()/"smoke"
    with zipfile.ZipFile(OUTPUT/"smoke.zip","w",compression=zipfile.ZIP_DEFLATED) as z:
        for path in sorted(smoke.rglob("*.csv")):
            info=zipfile.ZipInfo(str(path.relative_to(smoke)),(1980,1,1,0,0,0))
            info.compress_type=zipfile.ZIP_DEFLATED
            z.writestr(info,path.read_bytes())
    inputs=[RAW,OUTPUT/"smoke.zip",OUTPUT/"parity.json"]
    (OUTPUT/"checksums.sha256").write_text("".join(f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n" for p in inputs))


def write_csv(name, records):
    with (OUTPUT/name).open("w") as f:
        w=csv.DictWriter(f,fieldnames=list(records[0]),lineterminator="\n")
        w.writeheader()
        w.writerows(records)


def csv_rows(z,path):
    data=gzip.decompress(z.read(path)).decode()
    for row in csv.DictReader(io.StringIO(data)):
        mode=row.pop("mode")
        yield mode,{k:int(v) for k,v in row.items()}


def quantiles(samples):
    values=sorted(samples)
    return [round(values[math.ceil(len(values)*p)-1]/MS,5) for _,p in PERCENTILES]


def summarize():
    samples=defaultdict(lambda: ([],[]))
    windows=defaultdict(list)
    per_seed=[]
    with zipfile.ZipFile(RAW) as z:
        assert z.testzip() is None
        for case in cases():
            name,pace,pct,seed,load,count=case
            folder=key(case)
            block_rows=defaultdict(list)
            for mode,r in csv_rows(z,folder+"/blocks.csv.gz"):
                block_rows[mode,r["draw"]].append(r)
            timing=defaultdict(list)
            tags=defaultdict(list)
            for mode,r in csv_rows(z,folder+"/clients.csv.gz"):
                block=block_rows[mode,r["draw"]][r["slot"]]
                assert block["hard_ns"]==r["hard_ns"] and r["included_ns"]<=block["seal_ns"]<=r["soft_ns"]
                assert r["submit_ns"]<=r["at_leader_ns"]<=r["included_ns"]
                timing[mode].append((r["soft_ns"]-r["submit_ns"],r["hard_ns"]-r["submit_ns"]))
                tags[mode].append((r["submit_ns"],r["soft_ns"]))
            if load=="stream":
                assert tags["one"]==tags["eight"]
            rates={r["mode"]:r for r in json.loads(z.read(folder+"/windows.json"))}
            if pace==0 and pct!=25 and count==HEIGHTS:
                other=key((name,pace,25,seed,load,count))
                for file in ("blocks.csv.gz","clients.csv.gz","windows.json"):
                    assert z.read(folder+"/"+file)==z.read(other+"/"+file)
            for mode in MODES:
                k=(name,pace,pct,load,count,mode)
                soft,hard=zip(*timing[mode])
                assert load=="stream" or len(soft)==ISOLATED_DRAWS
                samples[k][0].extend(soft)
                samples[k][1].extend(hard)
                base=dict(map=name,slot_ms=pace,replay_pct=pct,load=load,heights=count if load=="stream" else "",mode=mode)
                rec=dict(**base,seed=seed,samples=len(soft),soft_p50_ms=quantiles(soft)[0],hard_p50_ms=quantiles(hard)[0])
                details={}
                if load=="stream":
                    blocks=block_rows[mode,0]
                    assert len(blocks)==count
                    seals=[b["seal_ns"] for b in blocks]
                    receipts=[b["hard_ns"] for b in blocks]
                    assert seals==sorted(seals)
                    receipts=sorted(receipts)
                    i,j=count//4,3*count//4
                    lo,hi=seals[i],seals[j]
                    w=rates[mode]
                    hard_count=bisect.bisect_right(receipts,hi)-bisect.bisect_right(receipts,lo)
                    assert (hi-lo,hard_count)==(w["window_ns"],w["finalized"])
                    rng=random.Random(seed^9121)
                    expected=[t+rng.randrange(5*MS) for t in range(0,hi,5*MS)]
                    assert [t for t in expected if lo<=t<hi]==[t for t,_ in tags[mode]]
                    span=receipts[j]-receipts[i]
                    assert span>0
                    delta=w["backlog_end"]-w["backlog_start"]
                    details=dict(**{c:w[c] for c in ("window_ns","produced","finalized","backlog_start","backlog_mid","backlog_end")},
                                 backlog_delta=delta,growing=int(delta>max(2*(8 if mode=="eight" else 1),.05*w["produced"])),
                                 service_blocks=j-i,service_ns=span)
                    # A second rate uses exactly the same post-start wall clock in all modes.
                    last=min(block_rows[m,0][-1]["seal_ns"] for m in MODES)
                    lower=max(last//4,max(min(b["hard_ns"] for b in block_rows[m,0]) for m in MODES))
                    upper=3*last//4
                    details["common_ns"]=max(0,upper-lower)
                    details["common_blocks"]=sum(lower<b["hard_ns"]<=upper for b in blocks)
                    windows[k].append(details)
                per_seed.append({**rec,**details})
        precision=[]
        for name in MAPS:
            folder=key((name,.5,25,307,"stream",HEIGHTS))
            for tick,prefix in ((TICK,""),(1000,"tick-1000/"),(10000,"tick-10000/")):
                result=defaultdict(list)
                for mode,r in csv_rows(z,prefix+folder+"/clients.csv.gz"):
                    result[mode].append((r["soft_ns"]-r["submit_ns"],r["hard_ns"]-r["submit_ns"]))
                for mode,probes in result.items():
                    soft,hard=zip(*probes)
                    precision.append(dict(map=name,slot_ms=.5,seed=307,replay_pct=25,tick_ns=tick,mode=mode,
                                          samples=len(probes),soft_p50_ms=quantiles(soft)[0],hard_p50_ms=quantiles(hard)[0]))
        write_csv("precision.csv",precision)
    fields=list(dict.fromkeys(f for r in per_seed for f in r))
    write_csv("seeds.csv",[{f:r.get(f,"") for f in fields} for r in per_seed])
    summary=[]
    for (name,pace,pct,load,count,mode),(soft,hard) in samples.items():
        row=dict(map=name,slot_ms=pace,replay_pct=pct,load=load,heights=count if load=="stream" else "",
                 mode=mode,seeds=len(PAIRED),samples=len(soft))
        for key_,times in (("soft",soft),("hard",hard)):
            for (p,_),q in zip(PERCENTILES,quantiles(times)):
                row[f"{key_}_p{p}_ms"]=q
        w=windows[name,pace,pct,load,count,mode]
        row.update(common_blocks_s="",common_seeds="",blocks_s="",production_s="",delivery_s="",growing_seeds="",min_backlog_delta="",max_backlog_delta="")
        if w:
            seconds=sum(r["window_ns"] for r in w)/1e9
            span=sum(r["common_ns"] for r in w)
            row["common_seeds"]=sum(r["common_ns"]>0 for r in w)
            row["common_blocks_s"]=round(sum(r["common_blocks"] for r in w)*1e9/span,4) if span else ""
            row.update(blocks_s=round(sum(r["finalized"] for r in w)/seconds,4),
                       production_s=round(sum(r["produced"] for r in w)/seconds,4),
                       delivery_s=round(1e9*sum(r["service_blocks"] for r in w)/sum(r["service_ns"] for r in w),4),
                       growing_seeds=sum(r["growing"] for r in w),
                       min_backlog_delta=min(r["backlog_delta"] for r in w),
                       max_backlog_delta=max(r["backlog_delta"] for r in w))
        summary.append(row)
    write_csv("summary.csv",summary)
    return summary


def change_range(row):
    low,high=row["min_backlog_delta"],row["max_backlog_delta"]
    return f"{low:+d}" if low==high else f"{low:+d} to {high:+d}"


def render(rows):
    source={(r["map"],r["slot_ms"],r["mode"]):r for r in rows if r["heights"]==LONG}
    text=["# Alpenglow and Collision event-model results","",
          "Stock and Collision LAN retain the original slot deadline at a leader handoff. The last shred group is released once both the deadline and matching parent evidence are present. Every source block carries 248 synthetic sends. Soft and hard latency include modeled delivery to the subscriber. [Earlier results with the timer restart](https://github.com/2077-Research/alpenglow/tree/9370b786a2d85f276148cdae5c69c024b8fa3054/model/results)","",
          "The tables show pooled client p50 in milliseconds and unique hard-finalized application blocks/s during each mode’s middle half of production. Each setting uses three seeded rosters, 512 source blocks per seed and 25% replay. A dagger marks a growing outstanding count in at least two seeds. A delivery rate can exceed the production rate for a finite window when previously produced blocks receive their proofs. The summary also gives rates for an identical post-start wall-clock interval where one exists. [Shared 10 Gbit/s site control](site.csv)","",
          "The observer’s client return leg is 0.5 ms on the LAN. For stock and WAN it is 1.000 ms on the equal-stake map and 3.192 ms on the Solana-weighted map. Stock soft is a modeled signed leader response. Collision soft is the LAN quorum response. Both return application data to the same subscribing client. During sustained production both Collision modes share the same LAN soft receipts. Stock hard and Collision hard require a hash-bound quorum proof. Each LAN replica pushes its complete certified block to its WAN partner, which begins replay once the block and parent state are available. [Method](METHOD.md)",""]
    for name,title in (("diverse","504 equal-stake validators per tier"),("solana","638 Solana-weighted validators per tier")):
        text.extend([f"## {title}","","| Slot ms | Stock soft ms | Collision soft ms | Stock hard ms | One-block hard ms | Eight-block hard ms | Stock blocks/s | One-block blocks/s | Eight-block blocks/s |",
                     "|---:|---:|---:|---:|---:|---:|---:|---:|---:|"])
        for pace in PACES:
            a,b,c=[source[name,pace,m] for m in MODES]
            assert b["soft_p50_ms"]==c["soft_p50_ms"]
            latency=[f'{r["hard_p50_ms"]:,.1f}'+("†" if r["growing_seeds"]>=2 else "") for r in (a,b,c)]
            rates=[f'{r["blocks_s"]:.1f}' for r in (a,b,c)]
            text.append("| "+" | ".join([f"{pace:g}",f'{a["soft_p50_ms"]:.1f}',f'{b["soft_p50_ms"]:.1f}',*latency,*rates])+" |")
        text.append("")
    text.extend(["## Isolated client at zero blocktime","",
                 "A client submits to an idle system. Production time and replay CPU are both zero. The eight-block checkpoint covers the tagged send in its first block. These p50 milliseconds still include network service and proof delivery. Each cell uses 48 observations.","",
                 "| Map | Stock soft | Stock hard | One-block soft | One-block hard | Eight-block soft | Eight-block hard |",
                 "|---|---:|---:|---:|---:|---:|---:|"])
    for name,label in (("diverse","504 equal stake"),("solana","638 Solana weights")):
        cells=[]
        for mode in MODES:
            row=next(r for r in rows if r["map"]==name and r["load"]=="idle" and r["slot_ms"]==0 and r["replay_pct"]==25 and r["mode"]==mode)
            cells.extend(f"{row[k]:.1f}" for k in ("soft_p50_ms","hard_p50_ms"))
        text.append("| "+" | ".join([label,*cells])+" |")
    text.append("")
    text.extend(["## What changes the result","",
                 "A one-block checkpoint needs one WAN decision for each source block. Eight-block checkpoints share that work across eight blocks and introduce a batch-fill wait. The hard latency therefore depends on both checkpoint cadence and how quickly the source produces blocks.",""])
    for name, label in (("diverse","On the equal-stake map"),("solana","On the Solana-weighted map")):
        stock=source[name,20,"stock"]
        one=source[name,20,"one"]
        eight=source[name,20,"eight"]
        short=next(r for r in rows if r["map"]==name and r["slot_ms"]==20 and r["heights"]==HEIGHTS and r["replay_pct"]==25 and r["mode"]=="one")
        text.extend([f'{label} at 20 ms, the eight-block checkpoint delivered {eight["blocks_s"]/stock["blocks_s"]:.2f}× the stock hard-finalized block rate during the measurement window. Median client hard latency was {stock["hard_p50_ms"]:.1f} ms for stock and {eight["hard_p50_ms"]:.1f} ms for the eight-block checkpoint. The change in outstanding blocks across individual seed windows was {change_range(eight)}.',""])
        text.extend([f'{label} at 20 ms, the LAN produced {one["production_s"]:.1f} blocks/s. One-block checkpoints finalized {one["blocks_s"]:.1f} blocks/s during that window, versus {eight["blocks_s"]:.1f} with eight-block checkpoints. The change in outstanding blocks with one-block checkpoints was {change_range(one)}. Its client hard p50 was {short["hard_p50_ms"]:,.1f} ms in the 128-block run and {one["hard_p50_ms"]:,.1f} ms over 512 blocks.',""])
    text.extend(["A zero-duration slot also gives zero modeled replay CPU. The remaining times include shred serialization, propagation, leader handoff, Votor votes, proof delivery and any outstanding work. Each step still uses its configured link and queue.","",
                 "### Replay sensitivity at a 20 ms slot","",
                 "The entries are continuous client hard p50 milliseconds for the eight-block checkpoint, with 128 source blocks per seed. The isolated rows and the full slot sweep for every replay budget are in the summary CSV.","",
                 "| Map | 0% replay | 25% replay | 50% replay |","|---|---:|---:|---:|"])
    for name,label in (("diverse","504 equal stake"),("solana","638 Solana weights")):
        selected=[next(r for r in rows if r["map"]==name and r["slot_ms"]==20 and r["heights"]==HEIGHTS and r["replay_pct"]==pct and r["mode"]=="eight") for pct in (0,25,50)]
        text.append("| "+" | ".join([label,*[f'{r["hard_p50_ms"]:,.1f}' for r in selected]])+" |")
    text.append("")
    with (OUTPUT/"precision.csv").open() as f:
        detail=[r for r in csv.DictReader(f) if r["mode"]=="eight" and r["map"]=="diverse"]
    control={int(r["tick_ns"]):r for r in detail}
    text.extend(["### Event clock check","",
                 "At a 0.5 ms slot, rounding delivery to coarse ticks changed both the order of queued events and which tagged sends fell inside the sampling window. This control fixes the 504-validator map, seed 307, 128 source blocks, 25% replay and an eight-block checkpoint.","",
                 "| Event resolution | Client samples | Hard p50 ms |","|---|---:|---:|"])
    for tick,label in ((10000,"10 µs"),(1000,"1 µs"),(1,"1 ns, used throughout the sweep")):
        r=control[tick]
        text.append(f'| {label} | {r["samples"]} | {float(r["hard_p50_ms"]):.1f} |')
    text.append("")
    text.extend(["[Method and reproduction commands](METHOD.md) · [All quantiles, counts and service rates](summary.csv) · [Shared 10 Gbit/s site control](site.csv) · [Seed variation and outstanding prefix](seeds.csv) · [Raw client and block events](trials.zip) · [Four-pair event trace](smoke.zip) · [Clock resolution control](precision.csv)",""])
    (OUTPUT/"README.md").write_text("\n".join(text))


if __name__=="__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("action",choices=("pack","report"))
    args=ap.parse_args()
    if args.action=="pack":
        pack()
    else:
        render(summarize())
