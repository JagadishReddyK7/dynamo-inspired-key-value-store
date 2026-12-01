"""Plots for the report, generated from the OpLog CSVs in results/.

Figures (each skipped if its input CSV is missing):
  1. latency p50/p99 per (R, W) - grouped bar chart     <- latency.csv
  2. stale-read % per (R, W), coloured by R + W > N      <- stale_reads*.csv
     (healthy, wider delay, and during a partition if those runs exist)
  3. availability (success rate) per (R, W), 0/1/2 down  <- availability.csv
  4. versions returned per read + lost updates under     <- concurrent_writes*.csv
     concurrent writes
  5. latency of successful ops with 0/1/2 replicas down  <- availability.csv
  6. availability on both sides of a 1|2 replica split   <- availability.csv

Usage:  python experiments/plot.py [--out results]
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from experiments.common import RESULTS, base_parser  # noqa: E402
from experiments.latency import summarise as latency_summary  # noqa: E402
from experiments.stale_reads import summary as stale_summary  # noqa: E402
from experiments.availability import summarise as availability_summary  # noqa: E402

N = 3
BLUE, ORANGE, GREEN, GREY = "#3b6fb6", "#e08a2c", "#4a9a5b", "#9a9a9a"


def _label(r, w) -> str:
    return f"R={r}\nW={w}"


def plot_latency(src: Path, dst: Path) -> None:
    t = latency_summary(src)
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    for ax, op in zip(axes, ("get", "put")):
        d = t[t["op"] == op].sort_values(["r", "w"])
        x = np.arange(len(d))
        ax.bar(x - 0.2, d["p50"], 0.4, label="p50", color=BLUE)
        ax.bar(x + 0.2, d["p99"], 0.4, label="p99", color=ORANGE)
        ax.set_xticks(x, [_label(r, w) for r, w in zip(d["r"], d["w"])])
        ax.set_title(f"{op.upper()} latency")
        ax.grid(axis="y", alpha=0.3)
    axes[0].set_ylabel("latency (ms)")
    axes[0].legend()
    fig.tight_layout()
    fig.savefig(dst, dpi=150)
    plt.close(fig)


def plot_stale(src: Path, dst: Path) -> None:
    """Pooled stale-read % per (R, W) with the std across trials as error bars.
    If results/stale_reads_wide.csv (wider delay) or stale_reads_partition.csv
    (one replica cut off) exist, they are drawn next to the default run.
    "n/a" marks a setting with no successful read (its quorum was unavailable)."""
    runs = [(src, "delay 5–50 ms", 1.0)]
    wide = src.with_name("stale_reads_wide.csv")
    if wide.exists():
        runs.append((wide, "delay 5–200 ms", 0.55))
    part = src.with_name("stale_reads_partition.csv")
    if part.exists():
        runs.append((part, "1 replica cut off", 0.3))
    fig, ax = plt.subplots(figsize=(8, 4.2))
    width = 0.8 / len(runs)
    for i, (path, label, alpha) in enumerate(runs):
        t = stale_summary(path)
        x = np.arange(len(t)) + (i - (len(runs) - 1) / 2) * width
        colours = [GREEN if s else ORANGE for s in t["strict_quorum"]]
        ax.bar(x, t["stale_pct"], width, yerr=t["std_pct"], capsize=3,
               color=colours, alpha=alpha, edgecolor="black", linewidth=0.4)
        for xi, v, strict, n in zip(x, t["stale_pct"], t["strict_quorum"],
                                    t["reads_checked"]):
            if n == 0:   # no successful read at all (quorum unavailable): not "0 % stale"
                ax.text(xi, 0.15, "n/a", ha="center", va="bottom", fontsize=6.5,
                        color=GREY, rotation=90)
                continue
            ax.text(xi, v, f"{v:.1f}", ha="center", va="bottom", fontsize=7)
            if v == 0:   # a zero-height bar is invisible: mark it in its colour
                ax.plot(xi, 0, marker="s", ms=5, color=GREEN if strict else ORANGE,
                        alpha=alpha, clip_on=False)
        if i == 0:
            ax.set_xticks(np.arange(len(t)), [_label(r, w) for r, w in zip(t["r"], t["w"])])
    handles = [plt.Rectangle((0, 0), 1, 1, color=GREEN),
               plt.Rectangle((0, 0), 1, 1, color=ORANGE)]
    labels = ["R + W > N", "R + W ≤ N"]
    if len(runs) > 1:
        handles += [plt.Rectangle((0, 0), 1, 1, color=GREY, alpha=a) for _, _, a in runs]
        labels += [lbl for _, lbl, _ in runs]
    ax.legend(handles, labels, fontsize=8)
    ax.set_ylabel("stale reads (%)  [error bar: std over trials]")
    ax.set_title("Stale-read frequency (N = 3)")
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(dst, dpi=150)
    plt.close(fig)


def plot_partition_latency(src: Path, dst: Path) -> None:
    """Median latency of SUCCESSFUL operations while 0/1/2 replicas are unreachable."""
    t = availability_summary(src)
    t = t[t["side"] == "majority"]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    for ax, op in zip(axes, ("get", "put")):
        d = t[t["op"] == op]
        settings = sorted({(r, w) for r, w in zip(d["r"], d["w"])})
        x = np.arange(len(settings))
        for i, (down, colour) in enumerate(zip((0, 1, 2), (GREEN, BLUE, ORANGE))):
            vals = []
            for r, w in settings:
                row = d[(d["down"] == down) & (d["r"] == r) & (d["w"] == w)]
                vals.append(row["ok_p50_ms"].iloc[0] if len(row) else np.nan)
            ax.bar(x + (i - 1) * 0.27, vals, 0.27, color=colour,
                   label=f"{down} replica(s) unreachable")
        ax.set_xticks(x, [_label(r, w) for r, w in settings])
        ax.set_title(f"{op.upper()} p50 latency of successful ops")
        ax.grid(axis="y", alpha=0.3)
    axes[0].set_ylabel("latency (ms)")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=3, fontsize=9, frameon=False)
    fig.text(0.99, 0.01, "missing bar = operation unavailable", ha="right", fontsize=7,
             color=GREY)
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.savefig(dst, dpi=150)
    plt.close(fig)


def plot_partition_sides(src: Path, dst: Path) -> None:
    """Both sides of the same 1|2 replica split: success rate on the side holding
    two replicas vs the side holding one replica."""
    t = availability_summary(src)
    t = t[t["down"] == 1]
    if "minority" not in set(t["side"]):
        print(f"skip {dst.name}: no minority-side run in {src.name}")
        return
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    sides = (("majority", "side with 2 replicas", BLUE), ("minority", "side with 1 replica", ORANGE))
    for ax, op in zip(axes, ("get", "put")):
        d = t[t["op"] == op]
        settings = sorted({(r, w) for r, w in zip(d["r"], d["w"])})
        x = np.arange(len(settings))
        for i, (side, label, colour) in enumerate(sides):
            rate = [d[(d["side"] == side) & (d["r"] == r) & (d["w"] == w)]["success_rate"]
                    .mean() * 100 for r, w in settings]
            xs = x + (i - 0.5) * 0.4
            ax.bar(xs, rate, 0.4, color=colour, label=label)
            for xi, v in zip(xs, rate):
                if v == 0:
                    ax.text(xi, 1, "0", ha="center", va="bottom", fontsize=7, color=colour,
                            fontweight="bold")
        ax.set_xticks(x, [_label(r, w) for r, w in settings])
        ax.set_title(f"{op.upper()} availability, both sides of a 1|2 replica partition")
        ax.grid(axis="y", alpha=0.3)
    axes[0].set_ylabel("success rate (%)")
    axes[0].set_ylim(0, 105)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=2, fontsize=9, frameon=False,
               bbox_to_anchor=(0.5, 0.04))
    fig.text(0.5, 0.005, "0 = operation unavailable (quorum cannot be met)", ha="center",
             fontsize=7, color=GREY)
    fig.tight_layout(rect=(0, 0.12, 1, 1))
    fig.savefig(dst, dpi=150)
    plt.close(fig)


def plot_availability(src: Path, dst: Path) -> None:
    t = availability_summary(src)
    t = t[t["side"] == "majority"]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    for ax, op in zip(axes, ("get", "put")):
        d = t[t["op"] == op]
        settings = sorted({(r, w) for r, w in zip(d["r"], d["w"])})
        x = np.arange(len(settings))
        for i, (down, colour) in enumerate(zip((0, 1, 2), (GREEN, BLUE, ORANGE))):
            rate = [d[(d["down"] == down) & (d["r"] == r) & (d["w"] == w)]["success_rate"]
                    .mean() * 100 for r, w in settings]
            xs = x + (i - 1) * 0.27
            ax.bar(xs, rate, 0.27, color=colour, label=f"{down} replica(s) unreachable")
            for xi, v in zip(xs, rate):
                if v == 0:   # unavailable: label it instead of leaving a gap
                    ax.text(xi, 1, "0", ha="center", va="bottom", fontsize=7, color=colour,
                            fontweight="bold")
        ax.set_xticks(x, [_label(r, w) for r, w in settings])
        ax.set_title(f"{op.upper()} availability")
        ax.grid(axis="y", alpha=0.3)
    axes[0].set_ylabel("success rate (%)")
    axes[0].set_ylim(0, 105)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=3, fontsize=9, frameon=False,
               bbox_to_anchor=(0.5, 0.04))
    fig.text(0.5, 0.005, "0 = operation unavailable (quorum cannot be met)", ha="center",
             fontsize=7, color=GREY)
    fig.tight_layout(rect=(0, 0.12, 1, 1))
    fig.savefig(dst, dpi=150)
    plt.close(fig)


def _lost_updates(src: Path) -> pd.DataFrame | None:
    """Lost-update % per (variant, R, W) from the concurrent_writes summaries.
    Variants: siblings, lww, and siblings without read-your-writes if that run exists."""
    frames = []
    for name, suffix in (("concurrent_writes_summary.csv", ""),
                         ("concurrent_writes_noryw_summary.csv", " (no RYW)")):
        path = src.with_name(name)
        if path.exists():
            d = pd.read_csv(path)
            d["variant"] = d["policy"] + suffix
            frames.append(d[["variant", "r", "w", "lost_pct"]])
    return pd.concat(frames, ignore_index=True) if frames else None


def plot_versions(src: Path, dst: Path) -> None:
    """Left: versions returned per read. Right (if the summaries exist): % of
    acknowledged updates lost, per policy and (R, W)."""
    df = pd.read_csv(src, keep_default_na=False)
    gets = df[(df["op"] == "get") & (df["ok"] == 1)].copy()
    gets["num_versions"] = gets["num_versions"].astype(int)
    gets["policy"] = gets["experiment"].str.extract(r"concurrent_(\w+?)_r")[0]
    gets = gets[gets["num_versions"] > 0]
    lost = _lost_updates(src)
    if lost is None:
        fig, ax = plt.subplots(figsize=(7, 4))
    else:
        fig, (ax, ax2) = plt.subplots(1, 2, figsize=(12, 4.2),
                                      gridspec_kw={"width_ratios": [1, 1.2]})
    top = max(1, int(gets["num_versions"].max())) if len(gets) else 1
    bins = np.arange(1, top + 2)
    for policy, colour in (("siblings", BLUE), ("lww", ORANGE)):
        sub = gets[gets["policy"] == policy]["num_versions"]
        if len(sub):
            counts = np.array([(sub == b).sum() for b in bins[:-1]]) / len(sub) * 100
            offset = -0.2 if policy == "siblings" else 0.2
            ax.bar(bins[:-1] + offset, counts, 0.4, color=colour, label=policy)
    ax.set_xticks(bins[:-1])
    ax.set_xlabel("versions returned by one read")
    ax.set_ylabel("share of reads (%)")
    ax.set_title("Versions returned under concurrent updates")
    ax.legend(title="policy")
    ax.grid(axis="y", alpha=0.3)
    if lost is not None:
        settings = sorted({(r, w) for r, w in zip(lost["r"], lost["w"])})
        variants = [v for v in ("siblings", "siblings (no RYW)", "lww")
                    if v in set(lost["variant"])]
        colours = {"siblings": BLUE, "siblings (no RYW)": GREY, "lww": ORANGE}
        width = 0.8 / len(variants)
        x = np.arange(len(settings))
        for i, variant in enumerate(variants):
            d = lost[lost["variant"] == variant].set_index(["r", "w"])["lost_pct"]
            vals = [d.get((r, w), np.nan) for r, w in settings]
            xs = x + (i - (len(variants) - 1) / 2) * width
            ax2.bar(xs, vals, width, color=colours[variant], label=variant)
            for xi, v in zip(xs, vals):
                if not np.isnan(v):
                    ax2.text(xi, v, f"{v:.1f}", ha="center", va="bottom", fontsize=7)
        ax2.set_xticks(x, [_label(r, w) for r, w in settings])
        ax2.set_ylabel("acknowledged updates lost (%)")
        ax2.set_title("Lost updates under concurrent writes")
        ax2.legend(fontsize=8)
        ax2.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(dst, dpi=150)
    plt.close(fig)


FIGURES = [
    ("latency.csv", "fig1_latency.png", plot_latency),
    ("stale_reads.csv", "fig2_stale_reads.png", plot_stale),
    ("availability.csv", "fig3_availability.png", plot_availability),
    ("concurrent_writes.csv", "fig4_versions.png", plot_versions),
    ("availability.csv", "fig5_latency_under_partition.png", plot_partition_latency),
    ("availability.csv", "fig6_partition_sides.png", plot_partition_sides),
]


def main() -> None:
    p = base_parser(__doc__.splitlines()[0])
    args = p.parse_args()
    out = Path(args.out or RESULTS)
    for src_name, dst_name, fn in FIGURES:
        src = out / src_name
        if not src.exists():
            print(f"skip {dst_name}: {src} not found")
            continue
        fn(src, out / dst_name)
        print(f"wrote {out / dst_name}")


if __name__ == "__main__":
    main()
