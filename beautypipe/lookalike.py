"""Three causes of lag that look the same on a lag graph, from the Kubernetes results.

    python -m beautypipe.lookalike --results results-k8s

Top row: the backlog each run built up, which is all a lag graph shows. Bottom row: the one signal, measured
outside the consumer, that tells the three apart. Also runs `beautypipe.watch.diagnose` on each run at a moment
when its backlog is large, to show that the diagnosis can be made from those outside signals.

The recorded samples have no per-partition offsets, so the stored-event count stands in for "committed offset"
of a single pseudo-partition. That is enough to see "nothing is being stored" but not which partition it is.
"""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from .k8s_report import _jsonl, load  # noqa: E402
from .watch import Thresholds, diagnose  # noqa: E402

CASES = [
    ("naive-fixed", "Slow sink", "Per-event writes, 1 pod, 3,000 events/s", "#d93f6b"),
    ("pgcpu-limited", "Starved database", "Batched writes, Postgres at 0.05 CPU, 4,000 events/s", "#e9a23b"),
    ("poison-fail", "Stuck partition", "Bad record, fail-fast consumer, 1,000 events/s", "#8d6bb8"),
]
CHECK_AT_S = 55  # seconds after the producer started; every run still has a large backlog, and the last 20 s are the look-back window


def pseudo_samples(results: Path, name: str, upto_s: float) -> list[dict]:
    """Rebuild watch-style samples from the recorded database and cgroup samples."""
    summary = json.loads((results / name / "summary.json").read_text())
    t0 = summary["t0"]
    rows = _jsonl(results / name / "samples.jsonl")
    cpu = [r for r in rows if r["kind"] == "k8s" and r.get("pg_throttled_usec") is not None]
    out = []
    for r in rows:
        if r["kind"] != "db" or not (t0 <= r["ts"] <= t0 + upto_s):
            continue
        latest_cpu = [c for c in cpu if c["ts"] <= r["ts"]]
        out.append(
            {
                "ts": r["ts"],
                "partitions": {"0": {"end": r["produced"], "committed": r["stored"]}},
                "produced": r["produced"],
                "stored": r["stored"],
                "dead_lettered": 0,
                "backlog": r["produced"] - r["stored"],
                "pg_throttled_usec": latest_cpu[-1]["pg_throttled_usec"] if latest_cpu else None,
            }
        )
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", default="results-k8s")
    args = parser.parse_args()
    results = Path(args.results)

    runs = {name: load(results / name) for name, *_ in CASES}
    fig, axes = plt.subplots(2, 3, figsize=(15, 7), constrained_layout=True)
    lines = ["| Run | Backlog at 55 s | Stored events/s | Postgres CPU throttled | Diagnosis from outside signals |", "|---|---:|---:|---:|---|"]
    for col, (name, title, subtitle, color) in enumerate(CASES):
        r = runs[name]
        top, bottom = axes[0][col], axes[1][col]
        top.plot(r["t"], r["backlog"], color=color, linewidth=2)
        top.set_title(f"{title}\n{subtitle}", fontsize=10)
        top.set_ylabel("backlog (events)")
        top.axvline(r["produce_s"], color="black", linestyle=":", linewidth=1)
        top.axvline(CHECK_AT_S, color="gray", linestyle="--", linewidth=1)

        stored_rate_t, stored_rate = [], []
        for (ta, sa), (tb, sb) in zip(zip(r["stored_t"], r["stored"]), zip(r["stored_t"][5:], r["stored"][5:])):
            stored_rate_t.append(tb)
            stored_rate.append((sb - sa) / (tb - ta))
        if name == "pgcpu-limited":
            bottom.plot(r["cpu_t"], r["cpu_throttled"], color=color, linewidth=2)
            bottom.set_ylabel("Postgres CPU throttled (s per s)")
        else:
            bottom.plot(stored_rate_t, stored_rate, color=color, linewidth=2)
            bottom.set_ylabel("events stored per second")
        bottom.axvline(r["produce_s"], color="black", linestyle=":", linewidth=1)
        bottom.axvline(CHECK_AT_S, color="gray", linestyle="--", linewidth=1)
        for ax in (top, bottom):
            ax.set_xlabel("seconds since producer start")
            ax.set_xlim(left=0)
            ax.set_ylim(bottom=0)
            ax.grid(alpha=0.25)

        samples = pseudo_samples(results, name, CHECK_AT_S)
        verdict = diagnose(samples, Thresholds(window_s=20, stuck_after_s=10))
        last = samples[-1]
        window = [s for s in samples if s["ts"] >= last["ts"] - 20]
        rate = (window[-1]["stored"] - window[0]["stored"]) / (window[-1]["ts"] - window[0]["ts"])
        thr = [s for s in window if s["pg_throttled_usec"] is not None]
        throttled = (thr[-1]["pg_throttled_usec"] - thr[0]["pg_throttled_usec"]) / 1e6 / (thr[-1]["ts"] - thr[0]["ts"]) if len(thr) > 1 else 0
        lines.append(
            f"| {title}: {subtitle} | {last['backlog']:,} | {rate:,.0f} | {throttled:.0%} | **{verdict.cause}** |"
        )

    fig.suptitle("Three different problems, one lag graph: only signals measured outside the consumer tell them apart\n(dotted = producer stops, dashed = moment of the diagnosis)")
    fig.savefig(results / "lookalike.png", dpi=130)
    plt.close(fig)
    (results / "lookalike.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
