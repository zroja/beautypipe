# Appendix: extras that are not part of the talk

The talk is about open-source Apache Kafka on Strimzi, KEDA and Postgres, and when the lag number misleads you. These three
pieces of work were done along the way and are kept here, outside the main README, because they are not needed to follow
the talk:

- [A. Do the results hold on another broker (Redpanda)?](#a-do-the-results-hold-on-another-broker-redpanda)
- [B. Storage format: Postgres vs Parquet + DuckDB](#b-storage-format-postgres-vs-parquet--duckdb)
- [C. Real catalog data: Open Beauty Facts](#c-real-catalog-data-open-beauty-facts)

Redpanda is Kafka-compatible but source-available, not open source. Everything in the main README was measured on Apache
Kafka.

## A. Do the results hold on another broker (Redpanda)?

To check that nothing above depends on the broker, I repeated every experiment on **Redpanda v25.2.3**, a Kafka-compatible
broker (source-available, not Apache-licensed), with the same consumer code, producer and harness; only the bootstrap
address differs. Results are in [`results-k8s-redpanda/`](../results-k8s-redpanda/summary.md), side by side in
[`comparison.md`](../results-k8s/comparison.md). Switch brokers with `BROKER=redpanda scripts/k8s-up.sh`, then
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
  readiness-probe crash described in [README section 3](../README.md#3-what-if-the-database-is-the-constrained-resource) also happened there.
- Limits: a single Kafka node (no replication, ephemeral storage, 768 MB heap) against a single Redpanda node, so this
  compares behaviour of the pipeline, not the brokers' performance or Strimzi's high-availability features. Only one
  broker ran in the cluster at a time (both use host port 31092 and the VM is small).

Commands (after the setup in the main README's "Run the Kubernetes experiments"):

```bash
BROKER=redpanda scripts/k8s-up.sh                  # swap in Redpanda for the comparison
python -m beautypipe.k8s_bench --broker redpanda   # -> results-k8s-redpanda/
python -m beautypipe.k8s_report --results results-k8s-redpanda
python -m beautypipe.compare_brokers               # side-by-side table -> results-k8s/comparison.md
```

For the single-machine runs, `docker compose -f docker-compose.redpanda.yml up -d` starts Redpanda instead of Apache Kafka.

## B. Storage format: Postgres vs Parquet + DuckDB

The same 2,000,000 events (spread over 7 days, 5,000 products) written to both stores in consumer-sized batches
of 500, then queried. Full tables and raw numbers: [`results-storage/`](../results-storage/summary.md). Reproduce with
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

## C. Real catalog data: Open Beauty Facts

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
Database Contents License; see [`beautypipe/data/ATTRIBUTION.md`](../beautypipe/data/ATTRIBUTION.md). Keep the attribution
if you redistribute it.
