"""Compare a consumer that measures its lag in the background with one that asks the broker inline.

    python -m beautypipe.bench --scenarios pg-naive-1,pg-naive-1+inline-probe --rate 8000 --duration 30 \
        --out results-lag-probe --no-replay-check
    python -m beautypipe.probe_report --results results-lag-probe

The consumer reports its own throughput per window. When the inline probe blocks it, the blocked time falls
between two windows, so the self-reported rate stays high while the real rate (events per wall-clock second,
which is what an outside observer sees) drops.
"""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RUNS = [("pg-naive-1", "Lag probe in the background (default)", "#2a9d8f"), ("pg-naive-1+inline-probe", "Lag probe inline", "#d93f6b")]


def load(folder: Path) -> dict:
    summary = json.loads((folder / "summary.json").read_text())
    rows = [json.loads(line) for line in (folder / "consumer-0.jsonl").read_text().splitlines()]
    t0 = summary["produce_start"]
    reported, real = [], []
    for a, b in zip(rows, rows[1:]):
        reported.append((b["ts"] - t0, b["processed"] / b["dt"]))
        real.append((b["ts"] - t0, b["processed"] / (b["ts"] - a["ts"])))
    stall = [b["ts"] - a["ts"] - b["dt"] for a, b in zip(rows[1:], rows[2:])]  # the first window includes the group join
    drain = summary["drain_end"] - summary["produce_end"]
    return {
        "summary": summary, "rows": rows, "reported": reported, "real": real, "drain_s": drain,
        "peak_lag": max(r["lag"] for r in rows), "max_stall_s": max(stall), "stalled_windows": sum(1 for s in stall if s > 0.5),
        "t": [r["ts"] - t0 for r in rows], "lag": [r["lag"] for r in rows],
        "mean_real_busy": sum(r["processed"] for r in rows) / (rows[-1]["ts"] - rows[0]["ts"]),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", default="results-lag-probe")
    args = parser.parse_args()
    results = Path(args.results)

    runs = {name: load(results / name) for name, *_ in RUNS}
    fig, axes = plt.subplots(1, 3, figsize=(17, 4.8), constrained_layout=True)
    for name, label, color in RUNS:
        r = runs[name]
        axes[0].plot(r["t"], r["lag"], label=label, color=color, linewidth=2)
        axes[1].plot(*zip(*r["reported"]), label=f"{label}: what the consumer reports", color=color, linestyle="--", linewidth=1.5)
        axes[1].plot(*zip(*r["real"]), label=f"{label}: real, per wall-clock second", color=color, linewidth=2)
    produce_end = runs[RUNS[0][0]]["summary"]["produce_end"] - runs[RUNS[0][0]]["summary"]["produce_start"]
    axes[0].set_title("Backlog as the consumer reports it")
    axes[0].set_ylabel("events")
    axes[1].set_title("Throughput: self-reported (dashed) vs real (solid)")
    axes[1].set_ylabel("events per second")
    axes[2].bar([label for _, label, _ in RUNS], [runs[n]["drain_s"] for n, *_ in RUNS], color=[c for *_, c in RUNS])
    axes[2].set_title("Seconds to drain after the producer stopped")
    for ax in axes[:2]:
        ax.set_xlabel("seconds since producer start (dotted = producer stops)")
        ax.axvline(produce_end, color="black", linestyle=":", linewidth=1)
        ax.grid(alpha=0.25)
        ax.set_xlim(left=0)
        ax.legend(fontsize=8)
    fig.suptitle("Measuring lag inside the consumer slowed the consumer, and its own throughput numbers did not show it")
    fig.savefig(results / "lag-probe.png", dpi=130)
    plt.close(fig)

    lines = [
        "# Lag probe inside the consumer vs outside",
        "",
        f"Per-event Postgres sink, one consumer, {runs[RUNS[0][0]]['summary']['rate']} events/s for "
        f"{runs[RUNS[0][0]]['summary']['duration']:.0f} s, 4 partitions.",
        "",
        "| Lag probe | Peak backlog | Drain after producer stops | Windows where the consumer was blocked | Longest block | Real events/s while running |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for name, label, _ in RUNS:
        r = runs[name]
        lines.append(
            f"| {label} | {r['peak_lag']:,} | {r['drain_s']:.0f} s | {r['stalled_windows']} | {r['max_stall_s']:.1f} s | {r['mean_real_busy']:,.0f} |"
        )
    (results / "summary.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
