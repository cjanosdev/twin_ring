# Cassandra capacity measurement — 2026-09-14

This measurement uses the constrained baseline compose configuration: Cassandra
4.1, one CPU, one GiB container memory, 256 MiB heap, two concurrent reads, and
Cassandra's 100 ms read timeout. The calibration client made direct CQL reads
with no cache, a 120 ms driver deadline, 15 seconds of settling at every rate,
and 30 seconds of measured fixed-arrival traffic.

The recorded healthy criteria are: no load-generator shedding, at most 1%
database errors, and p99 at or below 100 ms.

| Offered direct reads/s | Successful reads/s | Error rate | p99 | Result |
| ---: | ---: | ---: | ---: | --- |
| 5,000 | 4,996 | 0.08% | 83 ms | healthy |
| 6,000 | 5,974 | 0.44% | 94 ms | healthy |
| 7,000 | 6,975 | 0.36% | 93 ms | healthy |
| 8,000 | 7,706 | 3.67% | 122 ms | unhealthy |
| 10,000 | 8,921 | 10.79% | 122 ms | unhealthy |

The sustainable measured capacity is **7,000 direct reads/s**. The first
unhealthy tested rate is **8,000 direct reads/s**. The initial boundary sweep is in
[cassandra_capacity_2026-09-14.json](cassandra_capacity_2026-09-14.json); the
7,000/s refinement is in [cassandra_capacity_2026-09-14_7000.json](cassandra_capacity_2026-09-14_7000.json).

This is a measurement of this exact Docker and host configuration. Recalibrate
if the Cassandra compose resources, heap, read timeout, concurrency settings,
or host changes.
