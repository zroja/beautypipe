"""Instrumented consumer. Writes one JSON line of metrics per second.

    python -m beautypipe.consumer --topic beauty.events --sink pg-batched --metrics out/c0.jsonl

Lag is computed as (high watermark - next offset to be consumed) per assigned partition.
By default the high watermarks come from a separate background consumer so that measuring lag
never blocks the consuming thread (a blocking lag query on the main consumer was found to stall
it for ~2 s per call while a backlog existed, which distorted the very thing being measured).

`--lag-probe inline` brings the slow behaviour back on purpose, by asking the consuming consumer for the
high watermarks once per metrics window. It exists only to reproduce and measure that effect
(see "A lag probe that slowed the consumer it measured" in the README). Do not use it for real work.
"""

import argparse
import json
import signal
import threading
import time
from array import array

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from . import config, kafkautil
from .schema import DECODERS, BadEvent
from .sinks import SINKS, make_sink


def percentile(sorted_values: list[float], q: float) -> float:
    if not sorted_values:
        return 0.0
    return sorted_values[min(len(sorted_values) - 1, int(q * len(sorted_values)))]


class Window:
    def __init__(self) -> None:
        self.started = time.time()
        self.processed = 0
        self.dlq = 0
        self.sink_calls_ms: list[float] = []
        self.e2e_ms: list[float] = []


class HighWatermarkSampler(threading.Thread):
    """Polls partition high watermarks on its own connection, never touching the main consumer."""

    def __init__(self, topic: str, interval: float = 0.25) -> None:
        super().__init__(daemon=True)
        self._topic = topic
        self._interval = interval
        self._stop_event = threading.Event()
        self.highs: dict[int, int] = {}

    def run(self) -> None:
        sampler = Consumer({"bootstrap.servers": config.bootstrap(), "group.id": f"lag-sampler-{id(self)}"})
        try:
            partitions = list(sampler.list_topics(self._topic, timeout=10).topics[self._topic].partitions)
            while not self._stop_event.is_set():
                for p in partitions:
                    _, high = sampler.get_watermark_offsets(TopicPartition(self._topic, p), timeout=5, cached=False)
                    self.highs[p] = high
                self._stop_event.wait(self._interval)
        finally:
            sampler.close()

    def stop(self) -> None:
        self._stop_event.set()


def run(args: argparse.Namespace) -> None:
    stop = False

    def handle_signal(signum, frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    sink = make_sink(args.sink)
    decode = DECODERS[args.decoder]
    dlq_topic = args.dlq_topic or f"{args.topic}.dlq"
    dlq_producer = None
    if args.on_bad_event == "dlq":
        kafkautil.ensure_topic(dlq_topic)
        dlq_producer = Producer({"bootstrap.servers": config.bootstrap(), "linger.ms": 5})
    consumer = Consumer(
        {
            "bootstrap.servers": config.bootstrap(),
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 10000,
        }
    )
    assigned: set[int] = set()
    next_offset: dict[int, int] = {}

    def on_assign(c, partitions):
        assigned.update(p.partition for p in partitions)
        print(f"READY partitions={sorted(assigned)}", flush=True)

    def on_revoke(c, partitions):
        for p in partitions:
            assigned.discard(p.partition)

    consumer.subscribe([args.topic], on_assign=on_assign, on_revoke=on_revoke)
    sampler = HighWatermarkSampler(args.topic)
    if args.lag_probe == "background":
        sampler.start()

    def lag() -> int:
        if args.lag_probe == "inline":
            total_lag = 0
            for tp in consumer.assignment():
                low, high = consumer.get_watermark_offsets(tp, timeout=5, cached=False)
                position = consumer.position([tp])[0].offset
                total_lag += high - (position if position >= 0 else low)
            return total_lag
        return sum(max(0, sampler.highs.get(p, 0) - next_offset.get(p, 0)) for p in list(assigned))

    window = Window()
    all_e2e = array("f")
    total = 0
    zero_lag_windows = 0
    started = time.time()
    metrics = None if args.metrics == "-" else open(args.metrics, "w")

    try:
        while not stop:
            messages = consumer.consume(num_messages=args.poll_size, timeout=0.2)
            events = []
            bad = 0
            for m in messages:
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        print(f"consumer error: {m.error()}", flush=True)
                    continue
                try:
                    events.append(decode(m.value()))
                except BadEvent as exc:
                    if args.on_bad_event == "fail":
                        print(
                            f"FATAL bad event {exc.reason} at {m.topic()}[{m.partition()}]@{m.offset()}",
                            flush=True,
                        )
                        raise SystemExit(1) from exc
                    bad += 1
                    if dlq_producer:
                        dlq_producer.produce(
                            dlq_topic,
                            key=m.key(),
                            value=m.value(),
                            headers=[
                                ("reason", exc.reason.encode()),
                                ("source_topic", m.topic().encode()),
                                ("source_partition", str(m.partition()).encode()),
                                ("source_offset", str(m.offset()).encode()),
                            ],
                        )
                next_offset[m.partition()] = m.offset() + 1
            if bad:
                window.dlq += bad
                if dlq_producer:
                    dlq_producer.flush(30)

            if events:
                t0 = time.perf_counter()
                sink.write(events)
                window.sink_calls_ms.append((time.perf_counter() - t0) * 1000)
                done_ms = time.time() * 1000
                for e in events:
                    latency = done_ms - e.produced_at_ms
                    window.e2e_ms.append(latency)
                    all_e2e.append(latency)
                window.processed += len(events)
                total += len(events)
            if events or bad:
                consumer.commit(asynchronous=True)

            now = time.time()
            if now - window.started >= 1.0:
                current_lag = lag()
                e2e = sorted(window.e2e_ms)
                calls = sorted(window.sink_calls_ms)
                line = (
                    json.dumps(
                        {
                            "ts": now,
                            "dt": now - window.started,
                            "processed": window.processed,
                            "dlq": window.dlq,
                            "lag": current_lag,
                            "e2e_p50_ms": percentile(e2e, 0.50),
                            "e2e_p99_ms": percentile(e2e, 0.99),
                            "sink_calls": len(calls),
                            "sink_ms_total": sum(calls),
                            "sink_call_p50_ms": percentile(calls, 0.50),
                            "sink_call_p99_ms": percentile(calls, 0.99),
                        }
                    )
                )
                if metrics:
                    metrics.write(line + "\n")
                    metrics.flush()
                else:
                    print(line, flush=True)
                window = Window()
                if args.until_drained:
                    zero_lag_windows = zero_lag_windows + 1 if (current_lag == 0 and total > 0) else 0
                    if zero_lag_windows >= 2 or now - started > args.timeout:
                        break
    finally:
        if metrics:
            metrics.close()
            with open(args.metrics.replace(".jsonl", ".latencies.f32"), "wb") as f:
                all_e2e.tofile(f)
        sampler.stop()
        sink.close()
        consumer.close()
        print(f"DONE total={total}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--group", default="beautypipe")
    parser.add_argument("--sink", choices=sorted(SINKS), default="pg-batched")
    parser.add_argument("--metrics", default="-", help="path of the .jsonl metrics file, or - for stdout")
    parser.add_argument("--decoder", choices=sorted(DECODERS), default="versioned",
                        help="strict-v1 only accepts schema v1 exactly; versioned understands v1 and v2")
    parser.add_argument("--on-bad-event", choices=["fail", "dlq", "skip"], default="dlq",
                        help="fail: exit (poison pill), dlq: publish to the dead-letter topic, skip: drop silently")
    parser.add_argument("--dlq-topic", default=None, help="default: <topic>.dlq")
    parser.add_argument("--lag-probe", choices=["background", "inline"], default="background",
                        help="background: high watermarks from a separate consumer (default). "
                             "inline: query them on the consuming consumer, which blocks it (demonstration only)")
    parser.add_argument("--poll-size", type=int, default=500, help="max messages per poll")
    parser.add_argument("--until-drained", action="store_true", help="exit once lag has been 0 for 2 seconds")
    parser.add_argument("--timeout", type=float, default=300)
    run(parser.parse_args())


if __name__ == "__main__":
    main()
