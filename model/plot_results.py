# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Draw the README slot sweep and print its tables from the published summary and raw events."""
import csv
import zipfile

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from matplotlib.lines import Line2D
from matplotlib.ticker import NullLocator, StrMethodFormatter

from stream_report import RAW, csv_rows
from streaming import LONG, MODES, MS, OUTPUT, PACES, PAIRED, ROOT, Trial

ROSTERS = {"diverse": "504 equal-stake validators", "solana": "638 Solana-weighted validators"}
# Background, foreground, neutral grays and cyan accents from https://2077.xyz/.
BACKGROUND = "#0a0a0a"
FOREGROUND = "#fafafa"

SERIES = {
    "stock": ("Alpenglow baseline", "#b4b4b4", "o", "-"),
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
    fig.legend(handles=legend, ncol=3, frameon=False, fontsize=10, labelcolor=FOREGROUND, loc="upper left",
               bbox_to_anchor=(.098, .932), borderaxespad=0, columnspacing=1.5)
    fig.text(.98, .910, "Soft receipts coincide for 1 and 8 blocks", ha="right", va="center",
             fontsize=9, color="#e6e6e6")
    metrics = [
        ("soft_p50_ms", "Soft finality\np50 (ms)", (5, 10, 30, 100, 300)),
        ("hard_p50_ms", "Hard finality\np50 (ms)", (100, 300, 1000, 3000, 10000)),
        ("blocks_s", "Hard-finalized\nblocks/s", (0, 50, 100, 150, 200)),
    ]
    for col, (roster, title) in enumerate(ROSTERS.items()):
        axes[0, col].set_title(title + " per tier", size=12, weight="semibold", pad=10, color=FOREGROUND)
        for i, (metric, label, ticks) in enumerate(metrics):
            ax = axes[i, col]
            ax.set_facecolor(BACKGROUND)
            soft = metric == "soft_p50_ms"
            # The identical soft receipts share coordinates. Draw the broad cyan diamonds
            # underneath the smaller dashed white triangles so both cadences stay visible.
            for mode in (("stock", "eight", "one") if soft else MODES):
                points = [rows[roster, slot, mode] for slot in PACES]
                values = [float(point[metric]) for point in points]
                _, color, marker, style = SERIES[mode]
                width, size = 1.8, 5
                if soft and mode == "eight":
                    width, size = 3.4, 9
                if soft and mode == "one":
                    width, size = 1.3, 4.5
                ax.plot(range(len(PACES)), values, color=color, marker=marker,
                        linestyle=style, linewidth=width, markersize=size, zorder=3)
                if not soft:
                    growing = [x for x, point in enumerate(points) if int(point["growing_seeds"]) >= 2]
                    ax.scatter(growing, [values[x] for x in growing], marker=marker,
                               s=26, facecolors=BACKGROUND, edgecolors=color, zorder=4)
            if metric != "blocks_s":
                ax.set_yscale("log")
                ax.yaxis.set_minor_locator(NullLocator())
            else:
                ax.set_ylim(bottom=-5)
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


def soft_overhead(archive, roster, slot):
    """Median time past the configured deadline across tagged sends, in milliseconds."""
    samples = []
    for seed in PAIRED:
        folder = Trial(roster, float(slot), 25, seed, heights=LONG).key
        opened = {r["height"] - 1: r["open_ns"]
                  for mode, r in csv_rows(archive, folder + "/blocks.csv.gz") if mode == "one"}
        for mode, r in csv_rows(archive, folder + "/clients.csv.gz"):
            if mode == "one":
                samples.append(r["soft_ns"] - opened[r["slot"]] - int(slot * MS))
    samples.sort()
    return samples[(len(samples) - 1) // 2] / MS


def print_soft_table(rows):
    print("| Slot (ms) | 504 · 1 block | 504 · 8 blocks | 504 overhead | "
          "638 · 1 block | 638 · 8 blocks | 638 overhead |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    with zipfile.ZipFile(RAW) as archive:
        for slot in PACES:
            cells = [f"{slot:g}"]
            for roster in ROSTERS:
                for mode in ("one", "eight"):
                    cells.append(f"{float(rows[roster, slot, mode]['soft_p50_ms']):.1f}")
                extra = soft_overhead(archive, roster, slot)
                percent = f"{100 * extra / slot:+,.1f}%" if slot else "n/a"
                cells.append(f"{extra:.2f} ms ({percent})")
            print("| " + " | ".join(cells) + " |")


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

    print()
    print_soft_table(rows)


if __name__ == "__main__":
    main()
