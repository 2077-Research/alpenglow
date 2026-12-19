# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""The published trials, shared by the runner and the archive writer."""
from itertools import product
from typing import NamedTuple

from inputs import MAPS, ROOT

PACES = (200, 100, 50, 20, 10, 1, 0.5, 0)
PAIRED = (307, 331, 359)
MS = 1000000
OUTPUT = ROOT / "results"
MODES = ("stock", "one", "eight")
TICK = 1
CONTROL_TICKS = (1000, 10000)
SITE_BPS = 10_000_000_000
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


def cases():
    for name, pace, seed in product(MAPS, PACES, PAIRED):
        for pct, load in product((0, 25, 50), ("idle", "stream")):
            yield Trial(name, float(pace), pct, seed, load)
        yield Trial(name, float(pace), 25, seed, heights=LONG)


def controls(ticks):
    for name, tick in product(MAPS, ticks):
        yield Trial(name, .5, 25, 307), tick


def workload_groups():
    for name, pace, sends, nominal in product(MAPS, (20., 1.), (248, 512, 960), (False, True)):
        yield [Trial(name, pace, 25, seed, heights=LONG, sends=sends, nominal=nominal)
               for seed in PAIRED]


def site_groups():
    for name, pace in product(MAPS, (20., .5)):
        yield [Trial(name, pace, 25, seed, heights=LONG) for seed in PAIRED]


def archives():
    main = [(case, TICK) for case in cases()]
    yield "trials.zip", 0, main + list(controls(CONTROL_TICKS))
    yield "workloads.zip", 0, [(case, TICK) for group in workload_groups() for case in group]
    yield "site-trials.zip", SITE_BPS, [(case, TICK) for group in site_groups() for case in group]
