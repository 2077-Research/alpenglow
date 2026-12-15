# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Archive the shared-uplink control, keeping its three modes and all raw observations."""
import sys
import zipfile
from itertools import product

from inputs import cache
from streaming import LONG, MAPS, MODES, OUTPUT, PAIRED, TICK, Trial
from stream_report import RAW, checksums, latencies, pack_trials, quantiles, rates, read_trial, write_csv

SITE = OUTPUT / "site-trials.zip"
PACES = (20., .5)


def cases(name, pace):
    return [Trial(name, pace, 25, seed, heights=LONG) for seed in PAIRED]


def report():
    rows = []
    with zipfile.ZipFile(RAW) as original, zipfile.ZipFile(SITE) as site:
        for name, pace in product(MAPS, PACES):
            inputs = cases(name, pace)
            independent = [read_trial(original, case) for case in inputs]
            capped = [read_trial(site, case) for case in inputs]
            for (before, _), (after, _) in zip(independent, capped, strict=True):
                assert before["stock"] == after["stock"]
            for label, trials in (("independent", independent), ("10 Gbit/s", capped)):
                for mode in MODES:
                    hard = [t for clients, _ in trials for t in latencies(clients[mode])[1]]
                    stats = rates([windows[mode] for _, windows in trials])
                    rows.append(dict(map=name, slot_ms=pace, site=label, mode=mode, samples=len(hard),
                                     production_s=stats["production_s"], min_backlog_delta=stats["min_backlog_delta"],
                                     max_backlog_delta=stats["max_backlog_delta"], hard_p50_ms=quantiles(hard, 4)[0],
                                     blocks_s=stats["blocks_s"]))
    write_csv("site.csv", rows)


if __name__ == "__main__":
    if sys.argv[1:] == ["pack"]:
        trials = ((case, TICK) for m, p in product(MAPS, PACES) for case in cases(m, p))
        pack_trials(SITE, cache().parent / "site-10000000000", trials)
    report()
    if sys.argv[1:] == ["pack"]:
        checksums()
