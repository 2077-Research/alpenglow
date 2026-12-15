# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Archive paired trials and rebuild their statistics directly from client and block events."""
import argparse
import csv
import gzip
import hashlib
import io
import json
import math
import zipfile
from collections import defaultdict
from itertools import product

from inputs import cache
from streaming import HEIGHTS, ISOLATED_DRAWS, MAPS, MODES, MS, OUTPUT, PACES, PAIRED, TICK, production_window, tag_times

LONG = 512
PERCENTILES = ((50, .5), (95, .95), (99, .99), (999, .999))
RAW = OUTPUT / "trials.zip"
FILES = ("blocks.csv.gz", "clients.csv.gz", "windows.json")
CONTROL_TICKS = (1000, 10000)


def cases():
    for name, pace, seed in product(MAPS, PACES, PAIRED):
        for pct, load in product((0,25,50), ("idle","stream")):
            yield name, float(pace), pct, seed, load, HEIGHTS
        yield name, float(pace), 25, seed, "stream", LONG


def key(case):
    return "-".join(map(str,(*case, ISOLATED_DRAWS)))


def pack_trials(destination, base, trials):
    """Publish only a complete archive. Timestamp and order are fixed for reproducibility."""
    temporary = destination.with_suffix(".tmp")
    with zipfile.ZipFile(temporary, "w") as z:
        for case, tick in trials:
            folder = key(case)
            prefix = "" if tick == TICK else f"tick-{tick}/"
            for file in FILES:
                data = (base / f"runs-{tick}" / folder / file).read_bytes()
                z.writestr(zipfile.ZipInfo(f"{prefix}{folder}/{file}"), data)
    temporary.replace(destination)


def controls(ticks):
    for name, tick in product(MAPS, ticks):
        yield (name, .5, 25, 307, "stream", HEIGHTS), tick


def pack():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    pack_trials(RAW, cache(), [(case, TICK) for case in cases()] + list(controls(CONTROL_TICKS)))
    smoke=cache()/"smoke"
    with zipfile.ZipFile(OUTPUT/"smoke.zip","w",compression=zipfile.ZIP_DEFLATED) as z:
        for path in sorted(smoke.rglob("*.csv")):
            info=zipfile.ZipInfo(str(path.relative_to(smoke)),(1980,1,1,0,0,0))
            info.compress_type=zipfile.ZIP_DEFLATED
            z.writestr(info,path.read_bytes())


def checksums():
    files = sorted(p for p in OUTPUT.iterdir() if p.suffix in (".zip", ".csv", ".json", ".txt"))
    lines = (f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n" for p in files)
    (OUTPUT / "checksums.sha256").write_text("".join(lines))


def write_csv(name, records):
    fields = dict.fromkeys(k for row in records for k in row)
    with (OUTPUT / name).open("w") as f:
        writer = csv.DictWriter(f, fieldnames=list(fields), lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)


def csv_rows(z,path):
    data=gzip.decompress(z.read(path)).decode()
    for row in csv.DictReader(io.StringIO(data)):
        mode=row.pop("mode")
        yield mode,{k:int(v) for k,v in row.items()}


def quantiles(samples, digits=5):
    values=sorted(samples)
    return [round(values[math.ceil(len(values)*p)-1]/MS,digits) for _,p in PERCENTILES]


def read_trial(z, case, tick=TICK):
    """Join each tagged send to its source block and validate the recorded window."""
    name, pace, pct, seed, load, count = case
    folder = ("" if tick == TICK else f"tick-{tick}/") + key(case)
    if pace == 0 and pct != 25 and count == HEIGHTS:
        other = key((name, pace, 25, seed, load, count))
        for file in FILES:
            assert z.read(f"{folder}/{file}") == z.read(f"{other}/{file}")

    blocks = defaultdict(list)
    for mode, row in csv_rows(z, folder + "/blocks.csv.gz"):
        blocks[mode, row["draw"]].append(row)
    clients = defaultdict(list)
    for mode, row in csv_rows(z, folder + "/clients.csv.gz"):
        block = blocks[mode, row["draw"]][row["slot"]]
        assert row["submit_ns"] <= row["at_leader_ns"] <= row["included_ns"] <= block["seal_ns"]
        assert row["hard_ns"] == block["hard_ns"] and block["seal_ns"] <= min(row["soft_ns"], row["hard_ns"])
        clients[mode].append(row)

    windows = json.loads(z.read(folder + "/windows.json"))
    if load == "idle":
        assert not windows and all(len(clients[m]) == ISOLATED_DRAWS for m in MODES)
        return clients, {}

    def tags(mode):
        return [(r["submit_ns"], r["soft_ns"]) for r in clients[mode]]

    assert tags("one") == tags("eight")
    # Use the same post-start wall clock for the secondary rate across all modes.
    last = min(blocks[m, 0][-1]["seal_ns"] for m in MODES)
    lower = max(last // 4, max(min(b["hard_ns"] for b in blocks[m, 0]) for m in MODES))
    upper = 3 * last // 4
    details = {}
    for mode, recorded in zip(MODES, windows, strict=True):
        events = blocks[mode, 0]
        lo, hi, w = production_window(events)
        assert len(events) == count and recorded == dict(mode=mode, **w)
        assert [t for t in tag_times(seed, hi) if lo <= t < hi] == [t for t, _ in tags(mode)]
        receipts = sorted(b["hard_ns"] for b in events)
        i, j = count // 4, 3 * count // 4
        assert receipts[j] > receipts[i]
        delta = w["backlog_end"] - w["backlog_start"]
        batch = 8 if mode == "eight" else 1
        del w["heights"]
        details[mode] = dict(**w, backlog_delta=delta, growing=int(delta > max(2 * batch, .05 * w["produced"])),
                             service_blocks=j-i, service_ns=receipts[j]-receipts[i],
                             common_ns=max(0, upper-lower), common_blocks=sum(lower < t <= upper for t in receipts))
    return clients, details


def latencies(clients):
    return ([r["soft_ns"] - r["submit_ns"] for r in clients],
            [r["hard_ns"] - r["submit_ns"] for r in clients])


def rates(windows):
    seconds = sum(w["window_ns"] for w in windows) / 1e9
    spans = sum(w["common_ns"] for w in windows)
    deltas = [w["backlog_delta"] for w in windows]
    return dict(common_blocks_s=round(sum(w["common_blocks"] for w in windows)*1e9/spans, 4) if spans else "",
                common_seeds=sum(w["common_ns"] > 0 for w in windows),
                blocks_s=round(sum(w["finalized"] for w in windows)/seconds, 4),
                production_s=round(sum(w["produced"] for w in windows)/seconds, 4),
                delivery_s=round(1e9*sum(w["service_blocks"] for w in windows)/sum(w["service_ns"] for w in windows), 4),
                growing_seeds=sum(w["growing"] for w in windows),
                min_backlog_delta=min(deltas), max_backlog_delta=max(deltas))


def medians(soft, hard):
    return dict(samples=len(soft), soft_p50_ms=quantiles(soft)[0], hard_p50_ms=quantiles(hard)[0])


def summarize():
    samples = defaultdict(lambda: ([], []))
    windows = defaultdict(list)
    per_seed = []
    with zipfile.ZipFile(RAW) as z:
        assert z.testzip() is None
        for case in cases():
            name, pace, pct, seed, load, count = case
            clients, details = read_trial(z, case)
            for mode in MODES:
                k = (name, pace, pct, load, count, mode)
                soft, hard = latencies(clients[mode])
                samples[k][0].extend(soft)
                samples[k][1].extend(hard)
                if details:
                    windows[k].append(details[mode])
                per_seed.append(dict(map=name, slot_ms=pace, replay_pct=pct, load=load,
                                     heights=count if details else "", mode=mode, seed=seed,
                                     **medians(soft, hard), **details.get(mode, {})))
        precision = []
        for case, tick in controls((TICK, *CONTROL_TICKS)):
            name, pace, pct, seed, _, _ = case
            clients, _ = read_trial(z, case, tick)
            for mode in MODES:
                precision.append(dict(map=name, slot_ms=pace, seed=seed, replay_pct=pct, tick_ns=tick,
                                      mode=mode, **medians(*latencies(clients[mode]))))
        write_csv("precision.csv", precision)
    write_csv("seeds.csv", per_seed)
    summary = []
    for group, (soft, hard) in samples.items():
        name, pace, pct, load, count, mode = group
        row = dict(map=name, slot_ms=pace, replay_pct=pct, load=load, heights=count if load == "stream" else "",
                   mode=mode, seeds=len(PAIRED), samples=len(soft))
        for label, times in (("soft", soft), ("hard", hard)):
            for (p, _), value in zip(PERCENTILES, quantiles(times), strict=True):
                row[f"{label}_p{p}_ms"] = value
        if load == "stream":
            row.update(rates(windows[group]))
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
        checksums()
    else:
        render(summarize())
