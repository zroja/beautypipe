# Lag probe inside the consumer vs outside

Per-event Postgres sink, one consumer, 8000 events/s for 30 s, 4 partitions.

| Lag probe | Peak backlog | Drain after producer stops | Windows where the consumer was blocked | Longest block | Real events/s while running |
|---|---:|---:|---:|---:|---:|
| Lag probe in the background (default) | 123,256 | 29 s | 0 | 0.0 s | 3,812 |
| Lag probe inline | 121,525 | 74 s | 23 | 2.0 s | 2,238 |
