"""Measure backlog and staleness from outside the consumer, and say which kind of lag you have.

    python -m beautypipe.watch --topic beauty.events --group beauty-consumers
    python -m beautypipe.watch --topic beauty.events --group beauty-consumers --k8s --duration 60 --out watch.jsonl

Everything here runs in its own process with its own connections. It never joins the consumer group, so it
cannot slow the consumers down and it does not trust what they report about themselves. Per sample:

- backlog per partition: log end offset minus the group's committed offset (read from the broker),
- oldest unprocessed age per partition: how old the first record the group has not committed yet is,
- stored events: from the database, the number of events that really arrived,
- dead-lettered events: the size of the dead-letter topic,
- newest stored age: how old the newest stored event is (needs a live producer to mean anything),
- Postgres CPU throttling (optional, Kubernetes only): from the cgroup of the database container.

`diagnose()` then asks the three questions of the checklist in the README:

1. Is every partition that has a backlog moving?  (If not: a stuck partition. More consumers cannot help.)
2. Is the thing behind the consumers saturated?  (If so: a starved database. More consumers only add load to it.)
3. When the backlog is 0, did everything arrive?  (If not: records were skipped. The lag graph is green and wrong.)

If the answers are "all moving", "not saturated" and "all arrived", but the backlog is still growing, the sink is
slow, and that is the case where more consumers help.
"""

import argparse
import json
import subprocess
import time
from dataclasses import dataclass, field

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka import KafkaException

from . import config, db

OFFSET_INVALID = -1001


@dataclass
class Thresholds:
    window_s: float = 20.0  # how far back the verdict looks
    stuck_after_s: float = 10.0  # a partition with backlog whose committed offset has not moved this long is stuck
    throttle_ratio: float = 0.2  # throttled CPU time per wall-clock second above which the database counts as starved
    min_backlog: int = 1  # backlog below this is treated as "no backlog"


@dataclass
class Finding:
    question: str
    answer: str
    ok: bool


@dataclass
class Verdict:
    cause: str  # one of: healthy, stuck-partition, starved-database, slow-sink, lost-events, unknown
    summary: str
    findings: list[Finding] = field(default_factory=list)


def _window(samples: list[dict], seconds: float) -> list[dict]:
    if not samples:
        return []
    end = samples[-1]["ts"]
    return [s for s in samples if s["ts"] >= end - seconds]


def stuck_partitions(samples: list[dict], th: Thresholds) -> list[str]:
    """Partitions that had a backlog for the whole look-back window and whose committed offset never moved."""
    window = _window(samples, th.window_s)
    if len(window) < 2 or window[-1]["ts"] - window[0]["ts"] < th.stuck_after_s:
        return []
    stuck = []
    for p, last in window[-1]["partitions"].items():
        history = [s["partitions"].get(p) for s in window]
        if any(h is None for h in history):
            continue
        has_backlog = all(h["end"] - h["committed"] >= th.min_backlog for h in history)
        moved = any(b["committed"] != a["committed"] for a, b in zip(history, history[1:]))
        if has_backlog and not moved:
            stuck.append(p)
    return sorted(stuck, key=int)


def throttle_ratio(samples: list[dict], th: Thresholds) -> float | None:
    """Seconds of CPU throttling per wall-clock second over the look-back window, or None if not measured."""
    window = [s for s in _window(samples, th.window_s) if s.get("pg_throttled_usec") is not None]
    if len(window) < 2 or window[-1]["ts"] <= window[0]["ts"]:
        return None
    return (window[-1]["pg_throttled_usec"] - window[0]["pg_throttled_usec"]) / 1e6 / (window[-1]["ts"] - window[0]["ts"])


def backlog_trend(samples: list[dict], th: Thresholds) -> float:
    """Change of the total backlog in events per second over the look-back window."""
    window = _window(samples, th.window_s)
    if len(window) < 2 or window[-1]["ts"] <= window[0]["ts"]:
        return 0.0
    return (window[-1]["backlog"] - window[0]["backlog"]) / (window[-1]["ts"] - window[0]["ts"])


def diagnose(samples: list[dict], th: Thresholds | None = None) -> Verdict:
    th = th or Thresholds()
    if not samples:
        return Verdict("unknown", "No samples.")
    last = samples[-1]
    if last["produced"] == 0:
        return Verdict("unknown", "Nothing has been produced to this topic yet, so there is nothing to diagnose.")
    findings: list[Finding] = []

    stuck = stuck_partitions(samples, th)
    backlog = last["backlog"]
    if stuck:
        offsets = ", ".join(f"partition {p} at offset {last['partitions'][p]['committed']}" for p in stuck)
        findings.append(Finding("1. Is every partition with a backlog moving?", f"No: stuck {offsets}.", False))
    else:
        findings.append(
            Finding("1. Is every partition with a backlog moving?", "Yes (or there is no backlog)." if backlog else "There is no backlog.", True)
        )

    ratio = throttle_ratio(samples, th)
    starved = ratio is not None and ratio > th.throttle_ratio
    if ratio is None:
        findings.append(Finding("2. Is the database saturated?", "Not measured (pass --k8s or --pg-cpu-stat-cmd).", True))
    elif starved:
        findings.append(Finding("2. Is the database saturated?", f"Yes: its CPU was throttled {ratio:.0%} of the time.", False))
    else:
        findings.append(Finding("2. Is the database saturated?", f"No: CPU throttled {ratio:.0%} of the time.", True))

    missing = last["produced"] - last["stored"] - last["dead_lettered"]
    if backlog < th.min_backlog:
        if missing > 0:
            findings.append(
                Finding("3. At zero backlog, did everything arrive?",
                        f"No: {missing} of {last['produced']} events are neither stored nor in the dead-letter topic.", False)
            )
        else:
            note = f" ({last['dead_lettered']} are in the dead-letter topic)" if last["dead_lettered"] else ""
            findings.append(Finding("3. At zero backlog, did everything arrive?", f"Yes: stored + dead-lettered = produced{note}.", True))
    else:
        findings.append(Finding("3. At zero backlog, did everything arrive?", "Not decidable yet: the backlog is not 0.", True))

    trend = backlog_trend(samples, th)
    if backlog < th.min_backlog and missing > 0:
        return Verdict("lost-events", "Lag says healthy, the database says events are missing: records were skipped.", findings)
    if stuck:
        return Verdict("stuck-partition", "A partition with a backlog is not moving. Adding consumers will not help: find the record it is stuck on and fix or dead-letter it (or check that a consumer is assigned to it at all).", findings)
    if backlog >= th.min_backlog and starved:
        return Verdict("starved-database", "Consumers are moving but the database is out of CPU. More consumers add load to the bottleneck.", findings)
    if backlog >= th.min_backlog and trend > 0:
        checked = "the database shows no sign of saturation" if ratio is not None else "database saturation was not measured"
        return Verdict(
            "slow-sink",
            f"Every partition moves, {checked}, and the backlog is growing: the consumers are the bottleneck "
            "(usually per-event writes). Batch the writes first; more consumers also help.",
            findings,
        )
    if backlog >= th.min_backlog:
        return Verdict("healthy", "There is a backlog but it is shrinking and every partition is moving.", findings)
    return Verdict("healthy", "No backlog, and everything produced is accounted for.", findings)


class Probe:
    """Reads the broker and the database without joining the consumer group."""

    def __init__(self, topic: str, group: str, dlq_topic: str | None, cpu_stat_cmd: str | None) -> None:
        self.topic = topic
        self.dlq_topic = dlq_topic or f"{topic}.dlq"
        self.cpu_stat_cmd = cpu_stat_cmd
        base = {"bootstrap.servers": config.bootstrap(), "enable.auto.commit": False}
        # Same group.id only to read the group's committed offsets; it never subscribes, so it never joins.
        self.committed_reader = Consumer({**base, "group.id": group})
        self.record_reader = Consumer(
            {**base, "group.id": f"{group}-watch-{int(time.time())}", "fetch.max.bytes": 1 << 20, "max.partition.fetch.bytes": 1 << 18}
        )
        self.partitions = sorted(self.committed_reader.list_topics(topic, timeout=10).topics[topic].partitions)
        self.conn = db.connect(autocommit=True)

    def close(self) -> None:
        self.committed_reader.close()
        self.record_reader.close()
        self.conn.close()

    def _watermarks(self, topic: str, partition: int) -> tuple[int, int]:
        return self.committed_reader.get_watermark_offsets(TopicPartition(topic, partition), timeout=5, cached=False)

    def _dead_lettered(self) -> int:
        try:
            parts = self.committed_reader.list_topics(self.dlq_topic, timeout=5).topics[self.dlq_topic].partitions
            return sum(max(0, h - l) for l, h in (self._watermarks(self.dlq_topic, p) for p in parts))
        except (KafkaException, KeyError):
            return 0

    def _oldest_unprocessed_ms(self, positions: dict[int, int], ends: dict[int, int]) -> dict[int, int | None]:
        """Timestamp of the first record each partition has not committed yet (None if there is none)."""
        wanted = {p: off for p, off in positions.items() if off < ends[p]}
        found: dict[int, int | None] = {p: None for p in positions}
        if not wanted:
            return found
        self.record_reader.assign([TopicPartition(self.topic, p, off) for p, off in wanted.items()])
        deadline = time.time() + 3
        while len(wanted) > sum(1 for p in wanted if found[p] is not None) and time.time() < deadline:
            for m in self.record_reader.consume(num_messages=len(wanted), timeout=0.5):
                if not m.error() and found[m.partition()] is None:
                    found[m.partition()] = m.timestamp()[1]
        self.record_reader.unassign()
        return found

    def _pg_cpu(self) -> dict:
        if not self.cpu_stat_cmd:
            return {}
        out = subprocess.run(self.cpu_stat_cmd, shell=True, capture_output=True, text=True, timeout=10).stdout
        stat = {k: int(v) for k, v in (line.split() for line in out.splitlines() if len(line.split()) == 2)}
        return {"pg_usage_usec": stat.get("usage_usec"), "pg_throttled_usec": stat.get("throttled_usec")}

    def sample(self) -> dict:
        now = time.time()
        ends, lows = {}, {}
        for p in self.partitions:
            lows[p], ends[p] = self._watermarks(self.topic, p)
        committed = self.committed_reader.committed([TopicPartition(self.topic, p) for p in self.partitions], timeout=10)
        position = {tp.partition: (lows[tp.partition] if tp.offset == OFFSET_INVALID or tp.offset < 0 else tp.offset) for tp in committed}
        oldest = self._oldest_unprocessed_ms(position, ends)
        stored = self.conn.execute(
            "SELECT coalesce(sum(review_count + search_count + view_count), 0)::bigint FROM product_stats"
        ).fetchone()[0]
        newest_stored_age = self.conn.execute("SELECT extract(epoch FROM now() - max(event_ts)) FROM events").fetchone()[0]
        partitions = {
            str(p): {
                "end": ends[p],
                "committed": position[p],
                "oldest_unprocessed_age_s": None if oldest[p] is None else max(0.0, now - oldest[p] / 1000),
            }
            for p in self.partitions
        }
        row = {
            "ts": now,
            "partitions": partitions,
            "produced": sum(ends[p] - lows[p] for p in self.partitions),
            "stored": int(stored),
            "dead_lettered": self._dead_lettered(),
            "backlog": sum(ends[p] - position[p] for p in self.partitions),
            "newest_stored_age_s": None if newest_stored_age is None else float(newest_stored_age),
        }
        row["staleness_s"] = max((v["oldest_unprocessed_age_s"] or 0.0) for v in partitions.values())
        row.update(self._pg_cpu())
        return row


def _line(s: dict, previous: dict | None) -> str:
    rate = ""
    if previous:
        dt = s["ts"] - previous["ts"]
        rate = f" arriving {(s['produced'] - previous['produced']) / dt:6.0f}/s  stored {(s['stored'] - previous['stored']) / dt:6.0f}/s"
    moved = ""
    if previous:
        moved = " moving=" + "".join(
            "+" if s["partitions"][p]["committed"] != previous["partitions"][p]["committed"]
            else ("." if s["partitions"][p]["end"] == s["partitions"][p]["committed"] else "!")
            for p in sorted(s["partitions"], key=int)
        )
    return (
        f"backlog {s['backlog']:>8}  staleness {s['staleness_s']:6.1f}s  stored {s['stored']:>8}  "
        f"dead-lettered {s['dead_lettered']:>5}{rate}{moved}"
    )


def print_verdict(verdict: Verdict) -> None:
    print(f"\nVerdict: {verdict.cause}. {verdict.summary}")
    for f in verdict.findings:
        print(f"  [{'ok' if f.ok else '!!'}] {f.question} {f.answer}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--group", required=True, help="the consumer group to measure")
    parser.add_argument("--dlq-topic", default=None, help="default: <topic>.dlq")
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--duration", type=float, default=0, help="stop after this many seconds (0: until Ctrl-C)")
    parser.add_argument("--out", default=None, help="also write every sample as one JSON line")
    parser.add_argument("--k8s", action="store_true", help="read Postgres CPU throttling from the postgres Deployment's cgroup")
    parser.add_argument("--pg-cpu-stat-cmd", default=None, help="command that prints the database container's cgroup cpu.stat")
    parser.add_argument("--window", type=float, default=Thresholds.window_s, help="seconds the verdict looks back")
    args = parser.parse_args()

    cmd = args.pg_cpu_stat_cmd or ("kubectl exec deploy/postgres -- cat /sys/fs/cgroup/cpu.stat" if args.k8s else None)
    probe = Probe(args.topic, args.group, args.dlq_topic, cmd)
    out = open(args.out, "w") if args.out else None
    samples: list[dict] = []
    started = time.time()
    try:
        while not args.duration or time.time() - started < args.duration:
            t = time.time()
            s = probe.sample()
            print(_line(s, samples[-1] if samples else None), flush=True)
            samples.append(s)
            if out:
                out.write(json.dumps(s) + "\n")
                out.flush()
            time.sleep(max(0.0, args.interval - (time.time() - t)))
    except KeyboardInterrupt:
        pass
    finally:
        probe.close()
        if out:
            out.close()
    print_verdict(diagnose(samples, Thresholds(window_s=args.window)))


if __name__ == "__main__":
    main()
