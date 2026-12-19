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

from inputs import ROOT, cache
from streaming import production_window, tag_times
from suite import (CONTROL_TICKS, FILES, HEIGHTS, LONG, MODES, MS, OUTPUT, PACES, PAIRED, TICK,
                   archives, cases, controls, site_groups, workload_groups)


PERCENTILES = ((50, .5), (95, .95), (99, .99), (999, .999))
RAW = OUTPUT / "trials.zip"
WORKLOADS = OUTPUT / "workloads.zip"
SITE = OUTPUT / "site-trials.zip"


def pack_trials(destination, base, trials):
    """Publish only a complete archive. Timestamp and order are fixed for reproducibility."""
    temporary = destination.with_suffix(".tmp")
    with zipfile.ZipFile(temporary, "w") as z:
        for case, tick in trials:
            folder = case.key
            prefix = "" if tick == TICK else f"tick-{tick}/"
            for file in sorted(FILES):
                data = (case.directory(base, tick) / file).read_bytes()
                z.writestr(zipfile.ZipInfo(f"{prefix}{folder}/{file}"), data)
    temporary.replace(destination)


def pack():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    for name, rate, trials in archives():
        pack_trials(OUTPUT / name, cache(rate), trials)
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
    folder = ("" if tick == TICK else f"tick-{tick}/") + case.key
    if case.slot_ms == 0 and case.replay_pct != 25 and case.heights == HEIGHTS:
        other = case._replace(replay_pct=25).key
        for file in sorted(FILES):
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
    if case.load == "idle":
        assert not windows and all(len(clients[m]) == case.draws for m in MODES)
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
        assert len(events) == case.heights and recorded == dict(mode=mode, **w)
        assert [t for t in tag_times(case.seed, hi) if lo <= t < hi] == [t for t, _ in tags(mode)]
        receipts = sorted(b["hard_ns"] for b in events)
        i, j = case.heights // 4, 3 * case.heights // 4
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


def pooled(trials):
    """Pools client observations and measurement windows across seeds, one mode at a time."""
    for mode in MODES:
        clients = [row for tags, _ in trials for row in tags[mode]]
        windows = [details[mode] for _, details in trials if details]
        soft, hard = latencies(clients)
        yield mode, soft, hard, rates(windows) if windows else {}


def workload_report():
    rows = []
    with zipfile.ZipFile(WORKLOADS) as z:
        assert z.testzip() is None
        for group in workload_groups():
            case = group[0]
            trials = [read_trial(z, c) for c in group]
            for mode, soft, hard, stats in pooled(trials):
                rows.append(dict(map=case.roster, slot_ms=case.slot_ms, sends=case.sends,
                                 application_kib=case.sends / 8, shred_bytes=case.sends + 303,
                                 consensus="nominal" if case.nominal else "measured", mode=mode,
                                 **medians(soft, hard), **stats))
    write_csv("workloads.csv", rows)


def site_report():
    rows = []
    with zipfile.ZipFile(RAW) as original, zipfile.ZipFile(SITE) as site:
        for inputs in site_groups():
            name, pace = inputs[0].roster, inputs[0].slot_ms
            independent = [read_trial(original, case) for case in inputs]
            capped = [read_trial(site, case) for case in inputs]
            for (before, _), (after, _) in zip(independent, capped, strict=True):
                assert before["stock"] == after["stock"]
            for label, trials in (("independent", independent), ("10 Gbit/s", capped)):
                for mode, _, hard, stats in pooled(trials):
                    rows.append(dict(map=name, slot_ms=pace, site=label, mode=mode, samples=len(hard),
                                     production_s=stats["production_s"], min_backlog_delta=stats["min_backlog_delta"],
                                     max_backlog_delta=stats["max_backlog_delta"], hard_p50_ms=quantiles(hard, 4)[0],
                                     blocks_s=stats["blocks_s"]))
    write_csv("site.csv", rows)


def summarize():
    site_report()
    workload_report()
    groups = defaultdict(list)
    for case in cases():
        groups[case.roster, case.slot_ms, case.replay_pct, case.load, case.heights].append(case)

    summary, per_seed = [], {}
    with zipfile.ZipFile(RAW) as z:
        assert z.testzip() is None
        for (name, pace, pct, load, count), group in groups.items():
            assert tuple(case.seed for case in group) == PAIRED
            config = dict(map=name, slot_ms=pace, replay_pct=pct, load=load,
                          heights=count if load == "stream" else "")
            trials = [read_trial(z, case) for case in group]
            for case, (clients, details) in zip(group, trials, strict=True):
                for mode in MODES:
                    per_seed[case, mode] = dict(**config, mode=mode, seed=case.seed,
                                                **medians(*latencies(clients[mode])),
                                                **details.get(mode, {}))
            for mode, soft, hard, stats in pooled(trials):
                row = dict(**config, mode=mode, seeds=len(group), samples=len(soft))
                for label, times in (("soft", soft), ("hard", hard)):
                    for (p, _), value in zip(PERCENTILES, quantiles(times), strict=True):
                        row[f"{label}_p{p}_ms"] = value
                summary.append(dict(**row, **stats))
        precision = []
        for case, tick in controls((TICK, *CONTROL_TICKS)):
            clients, _ = read_trial(z, case, tick)
            for mode in MODES:
                precision.append(dict(map=case.roster, slot_ms=case.slot_ms, seed=case.seed,
                                      replay_pct=case.replay_pct, tick_ns=tick,
                                      mode=mode, **medians(*latencies(clients[mode]))))
        write_csv("precision.csv", precision)
    write_csv("seeds.csv", [per_seed[c, mode] for c in cases() for mode in MODES])
    write_csv("summary.csv", summary)
    return summary


def change_range(row):
    low, high = row["min_backlog_delta"], row["max_backlog_delta"]
    return f"{low:+d}" if low == high else f"{low:+d} to {high:+d}"


def table_row(*fields):
    return "| " + " | ".join(fields) + " |"


def render(rows):
    data = {(r["map"], r["slot_ms"], r["replay_pct"], r["heights"], r["mode"]): r for r in rows}
    sections = {}
    idle, sensitivity, analysis = [], [], []
    for name, title, label in (("diverse", "504 equal stake", "On the equal-stake map"),
                               ("solana", "638 Solana weights", "On the Solana-weighted map")):
        sweep = []
        for pace in PACES:
            modes = [data[name, pace, 25, LONG, m] for m in MODES]
            stock, one, eight = modes
            assert one["soft_p50_ms"] == eight["soft_p50_ms"]
            soft = [f'{r["soft_p50_ms"]:.1f}' for r in (stock, one)]
            hard = [f'{r["hard_p50_ms"]:,.1f}' + ("†" if r["growing_seeds"] >= 2 else "") for r in modes]
            rates = [f'{r["blocks_s"]:.1f}' for r in modes]
            sweep.append(table_row(f"{pace:g}", *soft, *hard, *rates))
        sections[name] = "\n".join(sweep)

        isolated = [data[name, 0, 25, "", m] for m in MODES]
        idle.append(table_row(title, *(f"{r[k]:.1f}" for r in isolated for k in ("soft_p50_ms", "hard_p50_ms"))))
        replay = [data[name, 20, pct, HEIGHTS, "eight"] for pct in (0, 25, 50)]
        sensitivity.append(table_row(title, *(f'{r["hard_p50_ms"]:,.1f}' for r in replay)))

        stock, one, eight = (data[name, 20, 25, LONG, m] for m in MODES)
        short = data[name, 20, 25, HEIGHTS, "one"]
        analysis.append(f"""{label} at 20 ms, the eight-block checkpoint delivered {eight["blocks_s"]/stock["blocks_s"]:.2f}× the baseline hard-finalized block rate during the measurement window. Median client hard latency was {stock["hard_p50_ms"]:.1f} ms for the baseline and {eight["hard_p50_ms"]:.1f} ms for the eight-block checkpoint. The change in outstanding blocks across individual seed windows was {change_range(eight)}.

{label} at 20 ms, the LAN produced {one["production_s"]:.1f} blocks/s. One-block checkpoints finalized {one["blocks_s"]:.1f} blocks/s during that window, versus {eight["blocks_s"]:.1f} with eight-block checkpoints. The change in outstanding blocks with one-block checkpoints was {change_range(one)}. Its client hard p50 was {short["hard_p50_ms"]:,.1f} ms in the 128-block run and {one["hard_p50_ms"]:,.1f} ms over 512 blocks.""")

    with (OUTPUT / "precision.csv").open() as f:
        control = {int(r["tick_ns"]): r for r in csv.DictReader(f)
                   if r["mode"] == "eight" and r["map"] == "diverse"}
    clock = []
    for tick, label in ((10000, "10 µs"), (1000, "1 µs"), (1, "1 ns, used throughout the sweep")):
        row = control[tick]
        clock.append(table_row(label, row["samples"], f'{float(row["hard_p50_ms"]):.1f}'))

    template = (ROOT / "report.md.in").read_text()
    report = template.format(**sections, idle="\n".join(idle), analysis="\n\n".join(analysis),
                             sensitivity="\n".join(sensitivity), clock="\n".join(clock))
    (OUTPUT / "README.md").write_text(report)


if __name__=="__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("action",choices=("pack","report","checksums"))
    args=ap.parse_args()
    if args.action=="pack":
        pack()
    elif args.action=="checksums":
        checksums()
    else:
        render(summarize())
