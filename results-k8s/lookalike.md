| Run | Backlog at 55 s | Stored events/s | Postgres CPU throttled | Diagnosis from outside signals |
|---|---:|---:|---:|---|
| Slow sink: Per-event writes, 1 pod, 3,000 events/s | 125,204 | 652 | 0% | **slow-sink** |
| Starved database: Batched writes, Postgres at 0.05 CPU, 4,000 events/s | 76,482 | 1,973 | 143% | **starved-database** |
| Stuck partition: Bad record, fail-fast consumer, 1,000 events/s | 42,679 | 0 | 0% | **stuck-partition** |
