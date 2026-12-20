# beautypipe

The code and raw results behind the KubeCon talk **"Your Consumer Lag Number Is Lying to You"**.

A small, runnable pipeline for makeup / beauty product data, built to answer one question:
**when a Kafka consumer falls behind, is it the stream or the sink, and when does the lag number itself mislead you?**

Everything is Python (`confluent-kafka`, `psycopg`, `matplotlib`). There is no Java code to write or
read. The examples use open-source tools only: Apache Kafka (managed by the Strimzi operator on Kubernetes), KEDA,
Kubernetes and PostgreSQL. Redpanda, a Kafka-compatible broker that is source-available rather than open source, appears
only as an optional comparison ([section 6](#6-do-the-results-hold-on-another-broker-redpanda) and
`docker-compose.redpanda.yml`).

## The talk in four claims, and where each one is shown

1. **Lag can say "fine" while data is gone.** Skipping bad records brought lag to 0 while **237 events** were silently
   lost; a dead-letter topic lost none ([section 5](#5-what-happens-when-individual-events-are-malformed)).
2. **The probe can be the problem.** A lag probe that queried the broker through the consuming consumer blocked it. In the
   original single-machine test the same load drained in 66 s with the probe and 10 s without (about six times slower);
   re-running it on Apache Kafka 4.3.1 reproduced the stall, with a smaller factor, and showed that the consumer's own
   throughput numbers did not reveal it ([A lag probe that slowed the consumer it measured](#a-lag-probe-that-slowed-the-consumer-it-measured)).
3. **A slow sink, a starved database and a stuck partition look identical on a lag graph**, and need different fixes
   ([Three look-alike causes](#three-look-alike-causes-of-lag)). KEDA and "just add more pods" fix only the first, and
   only expensively ([When more pods help](#when-keda-and-more-pods-help-and-when-they-only-add-cost)).
4. **Measure backlog and staleness outside the consumer**, and answer three questions before you autoscale on any queue
   ([the checklist](#the-three-question-checklist) and [`beautypipe.watch`](#measuring-backlog-and-staleness-outside-the-consumer)).

The Kubernetes experiments ran on Kafka only. The checklist is written so that it carries over to other queues KEDA can
scale on (SQS, RabbitMQ, Pub/Sub and so on); that is reasoning, not something tested here.

Experiments, in the order they are described below:

1. **Single machine** ([Results](#results)): same consumer, different sinks. Is it the stream or the sink?
2. **Kubernetes** ([Kubernetes experiments](#kubernetes-experiments)): pod failures, KEDA autoscaling on Kafka lag,
   and a resource-limited Postgres pod.
3. **Schema changes and malformed records** ([section 4 and 5](#4-what-happens-when-the-producer-changes-the-schema)):
   a producer deploys a new schema version, and bad events arrive. Crash loop, silent loss, or dead-letter topic?
4. **The lag probe** ([below](#a-lag-probe-that-slowed-the-consumer-it-measured)): measuring lag inside the consumer
   versus outside it.
5. **Storage format** ([Postgres vs Parquet + DuckDB](#storage-format-postgres-vs-parquet--duckdb)): the same
   2 million events in a row store and in a columnar format, ingest cost, disk, and which queries each one wins.
6. **Real catalog data** ([Open Beauty Facts](#real-catalog-data-open-beauty-facts)): the product catalog can be
   real, not generated. The events are always synthetic.

## The three-question checklist

Ask these, in this order, before you add consumers to any queue-based system. Each one is answered from outside the
consumers (next section), and each maps to one of the three look-alike causes.

| # | Question | If the answer is bad | What it means for autoscaling |
|---|---|---|---|
| 1 | **Is every partition (or queue shard) that has a backlog moving?** Compare the committed position over a window. | One is frozen: **a stuck partition**. Something it cannot process is at the head of it. | More consumers cannot help: only one consumer reads a partition. Fix or dead-letter the record. |
| 2 | **Is whatever the consumers write to already at its limit?** CPU throttling, connection or IOPS limits on the database or API behind them. | It is saturated: **a starved database**. | More consumers add cost and load to the bottleneck, not throughput. |
| 3 | **When the backlog is 0, does what arrived equal what was sent?** Stored plus dead-lettered must equal produced. | It does not: **records were skipped**. | Nothing to scale. The lag graph is green and wrong. |

If every answer is fine and the backlog still grows, the consumers themselves are the bottleneck: **a slow sink**,
usually per-event commits. That is the one case where more pods help, and fixing the per-event work is usually cheaper
than adding pods.

### Three look-alike causes of lag

![look-alike lag](results-k8s/lookalike.png)

Top row: the backlog each run built up, which is what a lag graph shows. Bottom row: the signal, measured outside the
consumer, that separates them. Diagnosis made by [`beautypipe.watch.diagnose`](beautypipe/watch.py) 55 s into each run
(look-back window 20 s), from the recorded database and Postgres cgroup samples:

| Run | Backlog at 55 s | Stored events/s | Postgres CPU throttled | Diagnosis from outside signals |
|---|---:|---:|---:|---|
| Slow sink: per-event writes, 1 pod, 3,000 events/s | 125,204 | 652 | 0% | slow-sink |
| Starved database: batched writes, Postgres at 0.05 CPU, 4,000 events/s | 76,482 | 1,973 | 143% | starved-database |
| Stuck partition: bad record, fail-fast consumer, 1,000 events/s | 42,679 | 0 | 0% | stuck-partition |

Caveats: the three runs used different rates, so the backlog sizes differ; the point is that the backlog number alone
does not say which problem you have. The recorded Kubernetes samples have no per-partition offsets, so for this table the
stored-event count stands in for the committed offset of one pseudo-partition ("is anything being stored?"). The live tool
below reads real per-partition offsets. Regenerate with `python -m beautypipe.lookalike --results results-k8s`.

### When KEDA and "more pods" help, and when they only add cost

Numbers from the Kubernetes experiments below (Apache Kafka on Strimzi, KEDA scaling on consumer lag, 1 to 8 pods):

| Cause | Did autoscaling help? | Evidence | Section |
|---|---|---|---|
| Slow sink (per-event commits) | **Yes, and it is the expensive fix.** | Drain 180 s to 10 s, but 428 pod-seconds and 8 database connections, against 64 pod-seconds and 1 connection for one pod with a batched sink. | [2](#2-scale-out-the-consumers-or-fix-the-sink) |
| Starved database | **No.** | 6 pods (3.6x the pod-seconds), drain 52 s against 54 s, Postgres throttled almost twice as long. | [3](#3-what-if-the-database-is-the-constrained-resource) |
| Stuck partition (bad record, fail-fast) | **No.** | 8 pods requested, 24 restarts, 3,435 of 44,886 valid events stored against 2,316 without KEDA. | [5](#5-what-happens-when-individual-events-are-malformed) |
| Skipped records | **Nothing to scale.** | Lag 0, dashboard green, 237 events gone. A dead-letter topic kept all 237. | [5](#5-what-happens-when-individual-events-are-malformed) |

### Measuring backlog and staleness outside the consumer

[`beautypipe/watch.py`](beautypipe/watch.py) is a separate process with its own connections. It never joins the consumer
group (it only reads the group's committed offsets), so it cannot slow the consumers down, and it does not rely on
anything the consumers report about themselves. Per sample it records:

- **Backlog** per partition: log end offset minus the group's committed offset, from the broker.
- **Staleness**: the age of the oldest record the group has not committed yet (the real answer to "how old is my data"),
  per partition and as the worst partition.
- **Arrival**: events stored, from the database, and events produced, from the broker's end offsets.
- **Dead letters**: the size of the dead-letter topic, so that produced = stored + dead-lettered can be checked.
- **Database saturation** (optional): Postgres CPU throttling from its container cgroup (`--k8s`, or
  `--pg-cpu-stat-cmd` with any command that prints a cgroup `cpu.stat`).

Then it answers the three checklist questions and prints a verdict (`healthy`, `slow-sink`, `starved-database`,
`stuck-partition` or `lost-events`):

```bash
python -m beautypipe.watch --topic beauty.events --group beauty-consumers --duration 60 --out watch.jsonl
python -m beautypipe.watch --topic beauty.events --group beauty-consumers --k8s    # adds Postgres throttling in the kind cluster
```

```
backlog    24514  staleness   25.6s  stored      485  dead-lettered     0 arriving    436/s  stored      0/s moving=!!!!
...
Verdict: stuck-partition. A partition with a backlog is not moving. Adding consumers will not help: ...
  [!!] 1. Is every partition with a backlog moving? No: stuck partition 0 at offset 124, partition 1 at offset 118, ...
```

(`moving=` shows one character per partition: `+` committed offset moved, `.` caught up, `!` backlog but not moving.)

I ran it live on a local Apache Kafka 4.3.1 and Postgres 16 against four setups: a per-event sink fed 8,000 events/s,
about twice what it can write (verdict `slow-sink`), a fail-fast consumer meeting malformed records (`stuck-partition`, with the stuck offsets
of all four partitions), a consumer that skips bad records (`lost-events`: 79 of 14,996 events neither stored nor
dead-lettered, with the backlog at 0), and the same with a dead-letter topic (`healthy`, 79 dead-lettered). The
`starved-database` branch is covered by unit tests ([`tests/test_watch.py`](tests/test_watch.py)), by the recorded
Kubernetes samples above, and by a live run with a stand-in `--pg-cpu-stat-cmd`, not by a live starved Postgres.

Limits: the verdict is a heuristic over a look-back window (20 s by default). "Slow sink" is a diagnosis by elimination
(everything moves, the database is not saturated, the backlog grows), so confirm it by checking the sink's time per event
or by adding one consumer and seeing whether the drain rate rises. The stored count assumes the `events` table holds only
this topic's events, as in these experiments, and a redriven dead-letter topic is counted twice.

## What it does

```
producer ──► Kafka topic (4 partitions, keyed by product) ──► consumer(s) ──► Postgres
(paced events:                                                 (instrumented)    events + product_stats rollup
 view / search / review,                                                          ▲
 Zipf-skewed products)                          batch job (every 6 s) ────────────┘
                                                normalizes messy shade names, rewrites dimension tables
```

- **Events**: product views, searches and reviews with deterministic ids, so replays hit the same keys.
- **Messy catalog**: 5,000 products and 30,000 shades written the way retailers really write them
  (`Ruby Woo`, `RUBY-WOO 01`, `Rubý Woo #3`, `No. 12 Ruby Woo (Matte)`). The batch job collapses these into
  canonical keys (`beautypipe/normalize.py`).
- **Real catalog option**: `CATALOG=obf` swaps the generated catalog for 1,126 real makeup products from Open Beauty
  Facts, with their ingredient lists ([details and limits](#real-catalog-data-open-beauty-facts)). All results in the
  Results and Kubernetes sections below were measured with the default synthetic catalog.
- **Four sinks**, same consumer, same data:
  - `blackhole`: does nothing. The ceiling for Kafka plus Python deserialization alone.
  - `pg-naive`: one transaction per event (insert, bump rollup row, commit). How first versions are usually written.
  - `pg-batched`: one set-based statement and one commit per poll.
  - `parquet`: one Parquet file per poll, read with DuckDB ([trade-offs](#storage-format-postgres-vs-parquet--duckdb)).
- **Idempotent by design**: events are inserted with `ON CONFLICT DO NOTHING`, and the per-product rollup is only
  incremented for rows that were actually inserted. Redelivery and full replays cannot double count.
- **Instrumented consumer**: per-second lag, throughput, sink call latency and end-to-end latency.
- **Correctness checks**: after every run the rollup is compared with a recount of the raw events, and the
  batched scenarios replay the whole topic through a new consumer group to prove the database does not change.

## Results

Producer: 1,500 events/s for 30 s (about 45,000 events), 4 partitions, one Python consumer unless stated.
Everything ran on one 4 vCPU / 15 GB VM with Kafka, Postgres 16 (default settings, `fsync` on) and all
Python processes on the same machine. Raw per-second metrics are in [`results/`](results/).

![overview](results/overview.png)

| Scenario | Sustained throughput (events/s) | Peak lag | Drain time after producer stops | Sink ms/event | E2E p50 | E2E p99 | Rollup mismatches |
|---|---:|---:|---:|---:|---:|---:|---:|
| No-op sink (ceiling) | 1500 | 0 | 0 s | 0.000 | 0.11 s | 0.21 s | n/a |
| Postgres, per-event commit, 1 consumer | 1122 | 11,942 | 10 s | 0.882 | 5.90 s | 10.46 s | 0 |
| Postgres, per-event commit, 4 consumers | 1496 | 102 | 1 s | 0.953 | 0.27 s | 0.50 s | 0 |
| Postgres, batched upsert, 1 consumer | 1500 | 0 | 0 s | 0.028 | 0.12 s | 0.22 s | 0 |
| Per-event commit + batch refresh job | 1122 | 10,406 | 10 s | 0.874 | 5.83 s | 10.04 s | 0 |
| Batched upsert + batch refresh job | 1500 | 8 | 0 s | 0.029 | 0.12 s | 0.23 s | 0 |

Full table: [`results/summary.md`](results/summary.md). Replay check: re-consuming all ~45,000 events through a
new consumer group left the database identical (0 rollup mismatches).

Headroom test ([`results-high-rate/`](results-high-rate/summary.md)): at 8,000 events/s a single batched
consumer kept up with the no-op sink (peak lag 59 events, p99 end-to-end latency 0.10 s).

### What the numbers say

1. **Kafka was never the problem.** The no-op consumer handled 1,500 events/s with 0 lag and 0.21 s p99 latency,
   and kept up at 8,000 events/s as well. The broker and the Python consumer were not the limit.
2. **The sink was.** Per-event commits cost about 0.88 ms per event, so one consumer tops out near
   1,100 events/s. At 1,500 events/s lag grew to about 12,000 events and p99 end-to-end latency reached 10 s.
3. **Batching the same writes removed the problem.** Same database, same schema, same single consumer:
   0.028 ms per event (about 30x less), no lag, and headroom beyond 8,000 events/s.
4. **Adding consumers also worked here, but it is the expensive fix.** Four consumers with the naive sink kept
   up, but with 4x the database connections and a higher p99 (0.50 s vs 0.22 s). It is also the fix people reach
   for first, before looking at the sink.
5. **Correctness is a design property, not a speed trade-off.** Every scenario had 0 rollup mismatches, and a
   full replay is a no-op, which is what makes recovery and storage migrations safe.

### Honest limitations

- In the single-machine results, Postgres is on the same machine as the consumer, so there is no network round trip. Against a remote database
  every per-event commit gets slower, so the naive sink would look worse, not better.
- **The batch refresh job did not create a visible lag spike.** At 5,000 products it rewrites everything in about
  0.26 s, which is too small to contend with the stream. Raise `NUM_PRODUCTS` (and re-seed) to make it heavier. Do
  not claim batch interference from these results.
- One run per scenario, on a shared VM. Treat differences of a few percent as noise; the order-of-magnitude gaps
  are what matter. Re-run with `--duration` and `--rate` of your choice.
- Synthetic data. Shapes (skewed popularity, messy names) are realistic; absolute values are not.
- These numbers were measured on Apache Kafka 4.x in KRaft mode, started without Docker. `docker-compose.yml` runs the
  same Kafka release (`apache/kafka:4.3.1`) plus Postgres, but I have not run that compose file, so absolute numbers on
  your machine will differ.

### A lag probe that slowed the consumer it measured

The first benchmark run showed the per-event sink draining at roughly 220 events/s, far slower than its own
0.9 ms/event sink time implied. The cause was my instrumentation: querying high watermarks on the consuming
consumer blocked it for about 2 s per call whenever a backlog existed. Moving the watermark queries to a separate
background consumer (see the docstring in `beautypipe/consumer.py`) fixed it, and the drain time dropped from
66 s to 10 s (about six times). **Check that your metrics are not part of your latency.**

That fix is the default, and the old behaviour is kept behind a flag so the effect can be measured again:
`python -m beautypipe.consumer --lag-probe inline` asks the consuming consumer for the watermarks once per second. I
re-ran it on a different machine and a newer broker (4 vCPU VM, Apache Kafka 4.3.1, Postgres 16 on the same VM), with the
per-event sink at 8,000 events/s for 30 s so that a large backlog builds. Raw data and chart:
[`results-lag-probe/`](results-lag-probe/summary.md).

![lag probe](results-lag-probe/lag-probe.png)

| Lag probe | Peak backlog | Drain after producer stops | Windows where the consumer was blocked | Longest block | Real events/s while running |
|---|---:|---:|---:|---:|---:|
| In the background (default) | 123,256 | 29 s | 0 | 0.0 s | 3,812 |
| Inline, on the consuming consumer | 121,525 | 74 s | 23 | 2.0 s | 2,238 |

- **The stall reproduced**: each probe call blocked the consumer for about 2 s, and the drain took 2.6x as long. That is
  less than the original six. I did not establish why; this machine's Postgres is faster (0.23 ms per event here against
  0.88 ms), and the stall only started about 9 s after the producer stopped, so it hit 23 of 59 one-second windows. Do not
  read 2.6x or 6x as a general constant: it depends on how long the probe blocks and for how much of the run.
- **The consumer's own numbers hid it.** In the blocked windows it kept reporting about 4,100 events/s while the real rate,
  per wall-clock second, was about 1,400 events/s, because the blocked time falls between its windows. Only an outside
  observer (events stored per second, or the lag as seen by [`beautypipe.watch`](beautypipe/watch.py)) shows the stall.
- I did not investigate why the stall begins when it does, so I make no claim about the mechanism inside librdkafka or the
  broker. One run per variant.

## Kubernetes experiments

The same consumer runs as a Deployment on a kind cluster, with Apache Kafka (deployed by the
[Strimzi](https://strimzi.io) operator) and Postgres as pods, the catalog seed as a Kubernetes Job (and a suspended
refresh CronJob), and [KEDA](https://keda.sh) scaling consumers on Kafka lag. Strimzi, KEDA and Kubernetes are CNCF
projects. The producer and all measurements run outside the consumers: the backlog is `events produced - events stored`
(read from the database), data staleness is the age of the newest stored event, and Postgres CPU use and throttling
come from its container cgroup. Raw samples are in [`results-k8s/`](results-k8s/) and the full tables in
[`results-k8s/summary.md`](results-k8s/summary.md).

All numbers in sections 1 to 5 are from Apache Kafka 4.3.1 (KRaft, one node) under Strimzi 1.2.0. I ran the same
experiments on Redpanda too; they are compared in [section 6](#6-do-the-results-hold-on-another-broker-redpanda).

### 1. What happens when a consumer pod dies?

Batched sink, 2,000 events/s, the consumer pod is killed at t=15 s.

![pod failure](results-k8s/pod-failure.png)

| Failure | Peak backlog | Max data staleness | Back to normal after | Events sent / stored | Rollup mismatches |
|---|---:|---:|---:|---:|---:|
| Graceful deletion (deploy, node drain) | 6,845 | 2.9 s | 5 s | 89,990 / 89,990 | 0 |
| Hard crash (SIGKILL of the container) | 19,978 | 10.0 s | 11 s | 89,995 / 89,995 | 0 |

- No events were lost or double counted in either case. Redelivered events are absorbed by the idempotent sink.
- A crash is far more expensive than a graceful stop: the consumer never leaves the group, so Kafka waits for
  `session.timeout.ms` (10 s here) before reassigning partitions. The recovery time matches that setting.
  Static group membership or a shorter session timeout trade this off differently.

### 2. Scale out the consumers, or fix the sink?

3,000 events/s for 60 s, 8 partitions. KEDA scales the Deployment from 1 to 8 pods when lag exceeds 2,000 per pod.

![scaling](results-k8s/scaling-vs-sink.png)

| Scenario | Peak backlog | Drain after producer stops | Max pods | Pod-seconds | Peak Postgres connections |
|---|---:|---:|---:|---:|---:|
| Per-event sink, 1 pod | 138,840 | 180 s | 1 | 242 | 1 |
| Per-event sink, KEDA autoscaling | 42,261 | 10 s | 8 | 428 | 8 |
| Batched sink, 1 pod | 556 | 2 s | 1 | 64 | 1 |

- Autoscaling on lag **works**. It fixed the symptom (drain from 180 s to 10 s), but the backlog still peaked at about
  42,000 events while the new pods started.
- Fixing the sink is far cheaper: the batched single pod used about 6.7x fewer pod-seconds and 8x fewer database
  connections than the autoscaled per-event consumers, and never built a backlog.

### 3. What if the database is the constrained resource?

4,000 events/s for 45 s, batched sink. Postgres runs as a pod with a CPU limit.

![postgres limits](results-k8s/postgres-limits.png)

| Scenario | Peak backlog | Drain after producer stops | Max pods | Pod-seconds | Postgres CPU-throttled |
|---|---:|---:|---:|---:|---:|
| Postgres 2 CPU, 1 pod | 573 | 2 s | 1 | 48 | 0 s |
| Postgres 0.05 CPU, 1 pod | 93,982 | 54 s | 1 | 100 | 65 s |
| Postgres 0.05 CPU, KEDA autoscaling | 91,998 | 52 s | 6 | 364 | 119 s |

- With a starved database the lag is real, but it is not a Kafka or consumer problem. KEDA saw the lag and scaled to
  6 pods (3.6x the pod-seconds) with **no meaningful improvement** (52 s vs 54 s drain), and Postgres was throttled for
  almost twice as long. Scaling the consumers only moved more load onto the bottleneck.
- **A Kubernetes side effect I did not expect:** at 0.05 CPU Postgres fails its readiness probe, its Service then has no
  endpoints, and consumers started during that window crash with "connection refused" because they do not retry the
  initial connection. The autoscaled run had 15 consumer restarts, and re-running that experiment reproduced it (16
  restarts, 54 s drain). A production consumer should retry its first connection.
- The batched sink is very cheap for Postgres: at 2 CPUs it used roughly 0.1 cores or less for 4,000 events/s.

### 4. What happens when the producer changes the schema?

1,000 events/s for 45 s. At t=15 s the producer starts publishing **schema v2**, which renames two fields
(`user_id` to `customer_id`, `produced_at_ms` to `occurred_at_ms`) and adds one (`channel`). Two thirds of the events
are v2. Three consumers: one that only knows v1 and treats anything else as fatal, one that only knows v1 but
sends what it cannot parse to a dead-letter topic (DLQ), and one that understands both versions.

![schema change](results-k8s/schema-change.png)

| Scenario | Sent | Stored | In the DLQ | Missing | Consumer restarts |
|---|---:|---:|---:|---:|---:|
| v1-only consumer, fail on a bad event | 44,999 | 14,799 | 0 | 30,200 stuck in Kafka | 3 |
| v1-only consumer, dead-letter topic, then fix and redrive | 44,997 | 44,997 | 29,999 (all redriven) | 0 | 0 |
| Consumer understands v1 and v2 | 44,999 | 44,999 | 0 | 0 | 0 |

- **Fail-fast stalls the whole pipeline**, including the v1 events that were fine. The consumer sits in a crash loop
  (Kubernetes restarts it with growing back-off) and the offset never moves past the first unreadable event. Nothing is
  lost, because Kafka still has it, but nothing is stored either, and the lag grows until someone intervenes.
- **A dead-letter topic turns an outage into a backlog.** The v1 events kept flowing; the 29,999 v2 events were parked
  with headers saying why (`reason=schema_mismatch`, plus source topic, partition and offset). After rolling out a
  consumer that understands v2, `python -m beautypipe.dlq redrive` republished them and all 44,997 events were stored
  within 17 s (including the consumer rollout), with 0 rollup mismatches. Redriving is safe because the sink is
  idempotent on `event_id`.
- Understanding both versions (`beautypipe/schema.py`) is the real fix, and it needs no DLQ at all. This repo does not
  use a schema registry; a registry with compatibility rules would stop an incompatible v2 before it is published,
  which is the better first line of defense. This experiment shows what happens when that line fails.

### 5. What happens when individual events are malformed?

Same setup, no schema change. 0.2% to 0.5% of the events are damaged in one of six ways (truncated JSON, missing field,
wrong type, rating out of range, unknown event type, unsupported schema version).

![malformed events](results-k8s/malformed-events.png)

| Scenario | Sent | Valid | Stored | In the DLQ | Missing | Consumer restarts |
|---|---:|---:|---:|---:|---:|---:|
| 0.2% bad, fail on a bad event | 44,995 | 44,883 | 2,316 | 0 | 42,679 stuck in Kafka | 4 |
| 0.2% bad, fail on a bad event, KEDA autoscaling | 44,998 | 44,886 | 3,435 | 0 | 41,563 stuck in Kafka | 24 |
| 0.5% bad, log and skip | 44,997 | 44,760 | 44,760 | 0 | 237 silently dropped | 0 |
| 0.5% bad, dead-letter topic | 44,998 | 44,761 | 44,761 | 237 | 0 | 0 |

- **A single poison pill stops a partition for good**: with fail-fast the consumer stored only 2,316 of 44,883 valid
  events before the first bad one blocked it, and was still crash-looping when the run ended.
- **Autoscaling does not unblock a stuck partition.** The same fail-fast consumer with KEDA scaling on lag requested 8
  pods and restarted 24 times, and stored 3,435 of 44,886 valid events (8%) against 2,316 without it. Kafka lets only one
  consumer read a partition, and every partition contained a bad event, so more pods had nothing to take over.
- **Skipping looks healthy and loses data.** Lag was 0, the dashboard was green, and 237 events were gone. The only
  way to notice is to reconcile what was sent against what was stored, which is how this repo checks every run.
- **The DLQ kept everything**: stored + dead-lettered equals sent, and the headers say why each one was rejected
  (`invalid_json` 44, `unknown_event_type` 44, `out_of_range:rating` 41, `unsupported_version` 39,
  `missing_field:product_id` 38, `wrong_type:product_id` 31). Malformed events are not redriven: they stay in the DLQ with
  their reason for a person to inspect. Only the schema-change events (section 4) could be stored after a fix.

Limits of these two experiments: one consumer pod, one run each, a fail-fast consumer that restarts from its last
commit (so it also re-reads the good events of the batch that contained the bad one), and a DLQ that is a single-partition
topic with no retention policy or alerting. A production DLQ needs an alert on its size and an owner who reads it.
The DLQ publish is flushed before offsets are committed, so a crash in between can produce duplicate dead letters;
`beautypipe.dlq` deduplicates them by source partition and offset.

### 6. Do the results hold on another broker (Redpanda)?

To check that nothing above depends on the broker, I repeated every experiment on **Redpanda v25.2.3**, a Kafka-compatible
broker (source-available, not Apache-licensed), with the same consumer code, producer and harness; only the bootstrap
address differs. Results are in [`results-k8s-redpanda/`](results-k8s-redpanda/summary.md), side by side in
[`comparison.md`](results-k8s/comparison.md). Switch brokers with `BROKER=redpanda scripts/k8s-up.sh`, then
`python -m beautypipe.k8s_bench --broker redpanda`.

| Experiment | Apache Kafka on Strimzi | Redpanda |
|---|---|---|
| Per-event sink, 1 pod, 3,000/s: peak backlog, drain | 138,840, 180 s | 134,322, 164 s |
| Per-event sink, KEDA: peak backlog, drain, pods, pod-seconds | 42,261, 10 s, 8, 428 | 33,813, 7 s, 8, 398 |
| Batched sink, 1 pod: peak backlog, pod-seconds | 556, 64 | 548, 62 |
| Postgres 0.05 CPU, 1 pod: drain | 54 s | 56 s |
| Postgres 0.05 CPU, KEDA: drain, pods, pod-seconds | 52 s, 6, 364 | 55 s, 5, 370 |
| Hard crash: peak backlog, back under 1,000 after | 19,978, 11 s | 20,083, 11 s |
| Graceful pod deletion: peak backlog, back under 1,000 after | 6,845, 5 s | 541, 2 s |
| Schema v2, v1-only consumer, fail-fast: stored | 14,799 of 44,999 | 14,930 of 44,995 |
| Schema v2, v1-only consumer, DLQ then redrive: stored | 44,997 of 44,997 | 44,998 of 44,998 |
| 0.2% malformed, fail-fast: stored (valid events about 44,883) | 2,316 | 1,800 |
| 0.2% malformed, fail-fast + KEDA: stored | 3,435 | 2,330 |
| 0.5% malformed: skip loses / DLQ loses | 237 / 0 | 237 / 0 |

- **Every conclusion held on both brokers**, and rollup mismatches were 0 in every run on both.
- **One difference I did not expect and did not investigate**: graceful pod deletion produced a peak backlog of 6,845
  events on Kafka against 541 on Redpanda (5 s to recover against 2 s). It is one run on each, and the cause could be
  the group coordinator, the broker, or run-to-run noise; I would not claim it is a property of either broker.
- Small differences (for example KEDA's peak backlog of 42,261 against 33,813) are within what I would expect from one run
  on a shared VM.
- The Redpanda runs of the starved-Postgres experiment did not record consumer restarts, so I cannot say whether the
  readiness-probe crash described in section 3 also happened there.
- Limits: a single Kafka node (no replication, ephemeral storage, 768 MB heap) against a single Redpanda node, so this
  compares behaviour of the pipeline, not the brokers' performance or Strimzi's high-availability features. Only one
  broker ran in the cluster at a time (both use host port 31092 and the VM is small).

### Honest limitations and things that went wrong

- Everything runs on one 4 vCPU VM in a single-node kind cluster with a single Kafka broker, so the producer, broker,
  Postgres and consumers share CPU. One run per scenario. The order-of-magnitude differences matter; small ones are noise.
- "Constrained storage" here means a **CPU limit on the Postgres pod**. The data directory is an `emptyDir`, so disk IOPS
  are not limited. The 0.05 CPU limit is deliberately extreme. A first attempt with 0.25 CPU did not bind at all
  (the batched sink only needs about 0.1 cores at this rate), so I lowered it.
- Pod-seconds are estimated from 2-second samples of ready pods.
- Sections 1 to 5 were measured on Apache Kafka under Strimzi. Section 6 repeats them on Redpanda; the consumer code
  did not change between brokers.
- Pitfalls hit while building this, which are good talk material:
  - `kubectl delete pod --force` still sends SIGTERM, and a consumer that handles it leaves the group cleanly, so the
    first "crash" test showed no failure at all. A real crash needed SIGKILL via the container runtime.
  - KEDA runs in its own namespace. In my first Redpanda setup the broker advertised the short name `redpanda`, so KEDA
    could not reach it, **never scaled, and silently looked like "autoscaling does not help"**. The broker must advertise
    a name that resolves from every namespace (`redpanda.default.svc.cluster.local`), and KEDA needs the fully qualified
    bootstrap address. Both setups now use fully qualified names, and KEDA scaled in every run that enabled it.
  - Some minimal kernels lack the netfilter `statistic` module that kube-proxy needs for Services with more than one
    backend, which breaks every Service. `scripts/k8s-up.sh` runs CoreDNS with one replica to avoid it.

### Run the Kubernetes experiments

Requirements: Docker, [kind](https://kind.sigs.k8s.io), kubectl, helm.

```bash
scripts/k8s-up.sh                          # kind cluster, Apache Kafka on Strimzi, Postgres, KEDA, catalog seed Job
python -m beautypipe.k8s_bench --list      # the experiments
python -m beautypipe.k8s_bench             # all of them, about 40 minutes -> results-k8s/
python -m beautypipe.k8s_report            # charts + results-k8s/summary.md

BROKER=redpanda scripts/k8s-up.sh          # optional: swap in Redpanda for the comparison
python -m beautypipe.k8s_bench --broker redpanda   # -> results-k8s-redpanda/
python -m beautypipe.k8s_report --results results-k8s-redpanda
python -m beautypipe.compare_brokers       # side-by-side table -> results-k8s/comparison.md

kind delete cluster --name beautypipe      # tear down
```

The hard-crash experiment kills the container with `docker exec <kind node> crictl stop`, so the user running the
benchmark needs Docker access (the harness calls `sudo -n docker`).

## Storage format: Postgres vs Parquet + DuckDB

The same 2,000,000 events (spread over 7 days, 5,000 products) written to both stores in consumer-sized batches
of 500, then queried. Full tables and raw numbers: [`results-storage/`](results-storage/summary.md). Reproduce with
`pip install -e ".[columnar]"` and `python -m beautypipe.storage_bench` (about 4 minutes, needs the Postgres from
`docker compose` or the kind cluster).

| | Postgres (batched, idempotent) | Parquet (one file per batch) |
|---|---:|---:|
| Mean ingest per 500-event batch | 17.3 ms | 2.1 ms |
| p99 ingest per batch | 58.8 ms | 3.2 ms |
| Rows after 40 batches were delivered twice | 2,000,000 | 2,040,000 raw, 2,000,000 after dedupe on read |
| Disk | 485 MB (186 table + 299 indexes) | 78 MB as 4,087 small files, 55 MB compacted into 8 |

Queries, median of 5 warm runs in milliseconds (all engines returned the same answers):

| Query | Postgres | DuckDB, 4,087 small files | DuckDB, small files + dedupe | DuckDB, compacted |
|---|---:|---:|---:|---:|
| Top 20 products by review count and rating (scan + group by) | 90 | 285 | 613 | 11 |
| Events per hour and type over 7 days | 964 | 465 | 798 | 234 |
| Top 20 shades by distinct users | 2,132 | 364 | n/a | 88 |
| Last 20 events of one product | 0.3 | 352 | 635 | 14 |
| Review count and rating of one product | 0.1 | 198 | 620 | 2.9 |

What this shows, and what it does not:

- **Columnar wins scans, row store wins lookups.** Compacted Parquet answered the three analytical queries 4x to 24x
  faster than Postgres, while a Postgres index (or the maintained `product_stats` rollup row) answers point questions in a
  fraction of a millisecond, about 30x to 50x faster than DuckDB's best case here. Neither is "better"; they serve different
  questions, which is the argument for writing the stream to both.
- **Small files are the price of cheap ingest.** The Parquet sink is about 8x cheaper per batch because it
  maintains no indexes and no rollup, but the files it leaves behind are slow to read: reading 4,087 files was 2x to 68x
  slower than reading the same data compacted into 8 sorted files (26x for the top-products scan), and dedupe-on-read
  added another 1.7x to 3x. Compaction (1.8 s here)
  fixes it, and sorting by product made the point lookups possible at all.
- **Delivery semantics differ.** The Postgres sink is exactly-once in effect (idempotent insert). The Parquet sink is
  at-least-once: a redelivered batch becomes a second file, so readers must deduplicate on `event_id` or wait for
  compaction. Neither sink is "wrong"; know which one you are running.
- **The comparison is not apples to apples**: Postgres paid for two secondary indexes and the rollup update on every
  batch and fsyncs on commit; the Parquet sink does a rename but no fsync, so its ingest number is optimistic about
  durability on power loss. Postgres was reached over a Kubernetes NodePort (adds a round trip to every query),
  limited to 2 CPUs with default settings (128 MB `shared_buffers`, no tuning); DuckDB ran in-process with 2 threads.
  Compaction is a separate step that must be scheduled, and it does not delete the small files here.
- Single machine, warm caches, one dataset size. Absolute numbers will differ on object storage, where small files
  hurt even more. Use the ratios as an illustration of the trade-off, not as a benchmark of either product.

## Real catalog data: Open Beauty Facts

`CATALOG=obf python -m beautypipe.batchjob seed` loads a real catalog instead of the generated one:
1,126 makeup products (lipsticks, foundations, mascaras, nail polish and so on) extracted from
[Open Beauty Facts](https://world.openbeautyfacts.org), stored in the repo as `beautypipe/data/obf-makeup.jsonl.gz`
(100 KB). Rebuild it from the current export with `python -m beautypipe.obf build`.

The batch refresh normalizes it the way a real pipeline has to:

- **Products**: brand names and product names are collapsed into a canonical key, so the same product entered with
  different spelling or casing becomes one (1,126 records became 1,073 distinct products).
- **Ingredients**: 575 products have an ingredient list. Splitting and normalizing it (`aqua`, `eau` and `water` become
  `water`, `parfum` becomes `fragrance`, duplicates removed) gives 14,590 ingredient rows and 2,519 distinct
  ingredients, stored in `product_ingredients` for ingredient-level questions.
- **Shades**: only 99 of the 1,126 products (about 9%) have a shade that can be extracted from the name with a
  heuristic (`Rouge Pur 03 Rose`), the rest get one `unspecified` shade. Treat shade results on this catalog as a demo
  of the technique, not as clean data.

Limits: the **events are still synthetic** (generated over this catalog), so this makes the catalog realistic, not the
traffic. The Open Beauty Facts data is user-contributed and incomplete. All throughput and Kubernetes results in this
README were measured with the synthetic 5,000-product catalog and were not re-run on this one.

**Licence and attribution**: the extract is licensed under the Open Database License (ODbL) v1.0 and its contents under the
Database Contents License; see [`beautypipe/data/ATTRIBUTION.md`](beautypipe/data/ATTRIBUTION.md). Keep the attribution
if you redistribute it.

## Run it yourself

Requirements: Python 3.10+, and a Kafka-compatible broker and Postgres. With Docker:

```bash
docker compose up -d                       # Apache Kafka on :9092, Postgres on :5432 (Redpanda: docker compose -f docker-compose.redpanda.yml up -d)
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"                  # ".[report]" if you only need the charts, ".[columnar]" for Parquet/DuckDB

pytest                                     # unit + idempotency tests (needs Postgres)

python -m beautypipe.bench                 # all scenarios, about 10 minutes -> results/
python -m beautypipe.report                # results/overview.png + results/summary.md
python -m beautypipe.storage_bench         # Postgres vs Parquet + DuckDB -> results-storage/

# lag probe inside vs outside the consumer -> results-lag-probe/
python -m beautypipe.bench --scenarios pg-naive-1,pg-naive-1+inline-probe --rate 8000 --duration 30 --out results-lag-probe --no-replay-check
python -m beautypipe.probe_report --results results-lag-probe

# measure a running consumer group from outside, and get a verdict
python -m beautypipe.watch --topic beauty.events --group beauty-consumers --duration 60
```

Useful variations:

```bash
# pick scenarios and load
python -m beautypipe.bench --scenarios blackhole-1,pg-naive-1,pg-batched-1 --rate 3000 --duration 20

# run the pieces by hand
python -m beautypipe.batchjob seed
python -m beautypipe.producer --topic beauty.events --rate 1000 --duration 60
python -m beautypipe.consumer --topic beauty.events --sink pg-batched --metrics /tmp/c0.jsonl
python -m beautypipe.batchjob loop --every 6
```

Settings (environment variables): `KAFKA_BOOTSTRAP` (default `localhost:9092`), `DATABASE_URL` (default
`postgresql://beauty:beauty@localhost:5432/beauty`), `NUM_PRODUCTS`, `SHADES_PER_PRODUCT`, `PARTITIONS`, `CATALOG` (`synthetic` or `obf`), `PARQUET_DIR`.

By hand, the new pieces look like this:

```bash
python -m beautypipe.producer --topic beauty.events --rate 1000 --duration 45 --v2-after 15 --bad-rate 0.005
python -m beautypipe.consumer --topic beauty.events --decoder strict-v1 --on-bad-event dlq   # or fail / skip
python -m beautypipe.dlq inspect --topic beauty.events.dlq
python -m beautypipe.dlq redrive --topic beauty.events.dlq --target beauty.events
python -m beautypipe.consumer --topic beauty.events --sink parquet                              # needs .[columnar]
```

## Layout

| Path | Purpose |
|---|---|
| `beautypipe/events.py` | Event model and deterministic, skewed event generator |
| `beautypipe/catalog.py`, `normalize.py` | Messy catalog generator (or Open Beauty Facts), shade, brand and ingredient normalization |
| `beautypipe/obf.py`, `beautypipe/data/` | Builds and stores the Open Beauty Facts makeup extract, with attribution |
| `beautypipe/schema.py` | Event decoders: strict v1, and versioned (v1 + v2) with validation |
| `beautypipe/dlq.py` | Inspect and redrive the dead-letter topic |
| `beautypipe/producer.py` | Paced Kafka producer |
| `beautypipe/sinks.py` | `blackhole`, `pg-naive`, `pg-batched` sinks |
| `beautypipe/parquet_sink.py`, `storage_bench.py` | Parquet sink, compaction, Postgres vs DuckDB benchmark |
| `beautypipe/consumer.py` | Instrumented consumer (lag, throughput, latency, decoder and bad-event policy, `--lag-probe`) |
| `beautypipe/batchjob.py` | Catalog seeding and the periodic batch refresh |
| `beautypipe/bench.py` | Runs scenarios, validates, runs the replay check |
| `beautypipe/report.py` | Charts and markdown summary |
| `beautypipe/watch.py` | Measures backlog, staleness, stored and dead-lettered events from outside the consumer group and gives a verdict (the checklist, in code) |
| `beautypipe/lookalike.py` | Chart and table: three causes of lag that look alike, from the Kubernetes results |
| `beautypipe/probe_report.py` | Chart and table: lag probe inside vs outside the consumer |
| `beautypipe/k8s_bench.py`, `k8s_report.py` | Kubernetes experiments and their charts |
| `k8s/` | Manifests: Strimzi Kafka, Redpanda, Postgres, consumer Deployment, batch Job/CronJob, KEDA ScaledObject, kind config |
| `scripts/k8s-up.sh` | Builds and loads images, creates the cluster, installs KEDA and the broker (Strimzi Kafka by default, `BROKER=redpanda` for Redpanda) |
| `beautypipe/compare_brokers.py` | Side-by-side table of the two brokers' results |
| `Dockerfile` | Image used by the consumer, producer and batch pods |
| `tests/` | Normalization, schema decoding, event determinism, sink idempotency, Parquet sink and `watch` verdict tests |

## Mapping to the talk outline

| Talk section | Where to look |
|---|---|
| The hook: lag is zero, 237 events are gone | [section 5](#5-what-happens-when-individual-events-are-malformed) (skip loses 237, DLQ loses 0) |
| The probe that blocked the consumer it measured | [A lag probe that slowed the consumer it measured](#a-lag-probe-that-slowed-the-consumer-it-measured), `consumer.py --lag-probe`, `results-lag-probe/` |
| The setup: messy beauty data, the event stream | `catalog.py`, `normalize.py`, `tests/test_normalize.py`, diagram below |
| Three causes that look identical on a graph | [Three look-alike causes](#three-look-alike-causes-of-lag), `lookalike.py` |
| Cause 1, slow sink | `sinks.py` naive vs batched, [section 2](#2-scale-out-the-consumers-or-fix-the-sink) |
| Cause 2, starved database | [section 3](#3-what-if-the-database-is-the-constrained-resource) |
| Cause 3, stuck on a bad record | `schema.py`, `dlq.py`, [sections 4 and 5](#4-what-happens-when-the-producer-changes-the-schema) |
| When KEDA and more pods help, and when they only add cost | [When KEDA and "more pods" help](#when-keda-and-more-pods-help-and-when-they-only-add-cost), sections 2, 3 and 5 |
| How a dead-letter topic keeps what skipping loses | `dlq.py`, [section 5](#5-what-happens-when-individual-events-are-malformed), [section 4](#4-what-happens-when-the-producer-changes-the-schema) (redrive) |
| The three-question checklist | [The three-question checklist](#the-three-question-checklist), `watch.py`, `tests/test_watch.py` |
| Measuring backlog and staleness outside the consumer | [Measuring backlog and staleness outside the consumer](#measuring-backlog-and-staleness-outside-the-consumer), `watch.py`, `k8s_bench.py` sampler |
| Idempotency as the safety net | `sinks.py`, `bench.py` replay check, `tests/test_events_and_sinks.py`, [section 1](#1-what-happens-when-a-consumer-pod-dies) |
| Extras not in the talk | [Storage formats](#storage-format-postgres-vs-parquet--duckdb), [Open Beauty Facts](#real-catalog-data-open-beauty-facts), [second broker](#6-do-the-results-hold-on-another-broker-redpanda) |

## License

MIT
