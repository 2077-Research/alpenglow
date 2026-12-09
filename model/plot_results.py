# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Draw the README slot sweep and print its 20 ms table from the published summary."""
import csv

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from matplotlib.lines import Line2D
from matplotlib.ticker import NullLocator, StrMethodFormatter

from stream_report import LONG
from streaming import MODES, OUTPUT, PACES, ROOT

ROSTERS = {"diverse": "504 equal-stake validators", "solana": "638 Solana-weighted validators"}
# Background, foreground, neutral grays and cyan accents from https://2077.xyz/.
BACKGROUND = "#0a0a0a"
FOREGROUND = "#fafafa"

# The two checkpoint cadences share a single LAN soft receipt.
SERIES = {
    "stock": ("Stock Alpenglow", "#b4b4b4", "o", "-"),
    "soft": ("Collision, both cadences", "#0bc8d2", "s", "-"),
    "one": ("Collision, 1 block", FOREGROUND, "^", "--"),
    "eight": ("Collision, 8 blocks", "#0cdee9", "D", "-"),
}


def plot(rows):
    fig = Figure(figsize=(10, 7.8), facecolor=BACKGROUND)
    FigureCanvasAgg(fig)
    axes = fig.subplots(3, 2, sharex=True, sharey="row")
    fig.subplots_adjust(left=.11, right=.98, top=.82, bottom=.09, wspace=.12, hspace=.22)
    fig.suptitle("Finality and throughput across slot times", x=.105, y=.98,
                 ha="left", size=18, weight="bold", color=FOREGROUND)
    legend = [Line2D([], [], label=label, color=color, marker=marker, linestyle=style)
              for label, color, marker, style in SERIES.values()]
    fig.legend(handles=legend, ncol=4, frameon=False, fontsize=10, labelcolor=FOREGROUND, loc="upper left",
               bbox_to_anchor=(.098, .932), borderaxespad=0, columnspacing=1.5)
    metrics = [
        ("soft_p50_ms", "Soft finality\np50 (ms)", (5, 10, 30, 100, 300)),
        ("hard_p50_ms", "Hard finality\np50 (ms)", (100, 300, 1000, 3000, 10000)),
        ("blocks_s", "Hard-finalized\nblocks/s", (0, 40, 80, 120, 160)),
    ]
    for col, (roster, title) in enumerate(ROSTERS.items()):
        axes[0, col].set_title(title + " per tier", size=12, weight="semibold", pad=10, color=FOREGROUND)
        for i, (metric, label, ticks) in enumerate(metrics):
            ax = axes[i, col]
            ax.set_facecolor(BACKGROUND)
            for mode in (("stock", "soft") if metric == "soft_p50_ms" else MODES):
                key = "one" if mode == "soft" else mode
                points = [rows[roster, slot, key] for slot in PACES]
                values = [float(point[metric]) for point in points]
                _, color, marker, style = SERIES[mode]
                ax.plot(range(len(PACES)), values, color=color, marker=marker,
                        linestyle=style, linewidth=1.8, markersize=5, zorder=3)
                if metric != "soft_p50_ms":
                    growing = [x for x, point in enumerate(points) if int(point["growing_seeds"]) >= 2]
                    ax.scatter(growing, [values[x] for x in growing], marker=marker,
                               s=26, facecolors=BACKGROUND, edgecolors=color, zorder=4)
            if metric != "blocks_s":
                ax.set_yscale("log")
                ax.yaxis.set_minor_locator(NullLocator())
            else:
                ax.set_ylim(bottom=0)
            ax.set_yticks(ticks)
            ax.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
            ax.set_xticks(range(len(PACES)), [f"{slot:g}" for slot in PACES])
            ax.grid(axis="y", color="#333333", linewidth=.75)
            ax.spines[["top", "left", "right"]].set_visible(False)
            ax.spines["bottom"].set_color("#666666")
            ax.tick_params(length=0, pad=4, labelsize=10, colors="#e6e6e6")
            if col == 0:
                ax.set_ylabel(label, size=11, labelpad=8, color=FOREGROUND)
            if i == 2:
                ax.set_xlabel("Configured slot time (ms)", size=11, labelpad=7, color=FOREGROUND)
    fig.savefig(ROOT.parent / "slot-sweep.png", dpi=175)


def main():
    with (OUTPUT / "summary.csv").open() as f:
        rows = {(r["map"], float(r["slot_ms"]), r["mode"]): r for r in csv.DictReader(f)
                if r["load"] == "stream" and r["heights"] == str(LONG) and r["replay_pct"] == "25"}
    for roster in ROSTERS:
        for slot in PACES:
            assert rows[roster, slot, "one"]["soft_p50_ms"] == rows[roster, slot, "eight"]["soft_p50_ms"]
    plot(rows)
    print("| Validators per tier | System | Soft p50 (ms) | Hard p50 (ms) | Hard-finalized blocks/s |")
    print("|---|---|---:|---:|---:|")
    for roster, title in ROSTERS.items():
        for mode in MODES:
            row = rows[roster, 20, mode]
            print(f"| {title.removesuffix(' validators')} | {SERIES[mode][0]} | "
                  f"{float(row['soft_p50_ms']):,.1f} | {float(row['hard_p50_ms']):,.1f} | "
                  f"{float(row['blocks_s']):.1f} |")


if __name__ == "__main__":
    main()
