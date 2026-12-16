# twin_ring

A research project for studying **metastable failures** in distributed caching systems.

Metastable failure: a system enters a degraded state (high latency, low cache hit rate) and
**cannot self-recover** even after the original fault is resolved. The feedback loop:

```
cold cache → every request hits Cassandra → Cassandra saturates
           → cache fills too slowly to keep up with TTL expiry
           → cache stays cold → repeat
```

The project compares five cache strategies to see which of them break this loop.

---

## Architecture

```
Experiment runner / client (cargo run --bin exp)
    │  1. GET /get/{key} on the key's L1 node        ──hit──▶ done
    │  2. miss → read Cassandra itself (120ms timeout) → POST /fill/{key} to L1
    │  3. L1 unreachable → GET /backup/{key} (dual-ring, combined) → else Cassandra, not cached
    ▼
cache_node_1 :8001  (metrics :9001) ─┐
cache_node_2 :8002  (metrics :9002) ─┤  in-memory cache only; never reads Cassandra
cache_node_3 :8003  (metrics :9003) ─┘

Cassandra :9042      read by the client only (look-aside)
control :9000        (POST /kill/{id}, POST /start/{id}, GET /cassandra-mem)
```

**Look-aside caching.** The cache nodes never talk to the database. On a miss
the client reads Cassandra and writes the value back to the key's L1 node. When
the L1 node is unreachable, dual-ring and combined ask the key's backup node,
which serves a replica only if it holds one; otherwise the client reads
Cassandra and the value is not cached anywhere. Other strategies go straight to
Cassandra in that case.

| Crate | Role |
|---|---|
| `twin_ring_core` | Cache backends (`CacheBackend` trait + 5 strategies), key placement, output paths |
| `twin_ring_node` | Cache node HTTP server (Actix-web, cache only); Docker control API |
| `twin_ring_exp` | The experiment (`exp`), Cassandra calibration (`baseline_no_cache`), data `preload` |

Each node serves `/stats` on its own single-worker metrics port so polling keeps working when
the request-serving listener is saturated. `/stats` drains its counters: only the experiment
runner should poll it.

---

## Cache strategies

| Strategy | `CACHE_STRATEGY` | What it studies |
|---|---|---|
| LRU (control) | `lru` | Baseline metastable behavior: fixed TTL, LRU eviction |
| Dual-ring | `dual-ring` | Each node copies its hottest 5% of keys (`--hot-fraction`) to each key's backup node, which keeps them on disk (`--hot-store-dir`) and promotes one into RAM when asked. The client reads the backup only when the primary is unreachable |
| TTL-tiered | `ttl-tiered` | One LRU store. 0–1 hits: TTL; 2–7 hits: 2×TTL; 8+ hits: 4×TTL, all measured from the original fill |
| Leased | `leased` | Per-key fill lease: only the client holding the lease reads Cassandra and refills the cache; other clients missing the same key wait briefly and re-check the cache |
| Combined | `combined` | All three together: per-key fill leases, T/2T/4T TTL promotion, and hot-key replication to the backup node |

The strategy is chosen in two places that must agree: `CACHE_STRATEGY` on the nodes selects the
cache, and `--strategy` on the runner labels the output. The runner checks `GET /strategy` on
every node before measuring and aborts on a mismatch.

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- [Rust toolchain](https://rustup.rs/)
- Node.js ≥ 18 (chart tool and dashboard)

---

## Setup

**First time, or after wiping data** (creates the schema and preloads 100k keys):

```bash
docker compose -f docker/docker-compose-init.yml up --build
# Wait for the preload service to exit successfully, then:
docker compose -f docker/docker-compose-init.yml down
docker compose -f docker/docker-compose-baseline.yml up --build -d
```

The init stack gives Cassandra a larger profile (4 CPUs, 4 GB, 2 GB heap) for a fast preload.
On a smaller Docker allocation, lower it:

```bash
INIT_CASSANDRA_CPUS=2 INIT_CASSANDRA_MEMORY_LIMIT=2g INIT_CASSANDRA_HEAP_SIZE=1G \
PRELOAD_CONCURRENCY=128 docker compose -f docker/docker-compose-init.yml up --build
```

**Later runs** reuse the volume:

```bash
docker compose -f docker/docker-compose-baseline.yml up -d
```

Check the cluster:

```bash
curl http://localhost:8001            # → "TwinRing node alive!"
curl http://localhost:8001/strategy
curl http://localhost:8001/get/key42
```

---

## Running experiments

Each run uses one strategy and one scenario:

1. **Warmup**: offered rate ramps from 1,000 to the regular rate (default 7,000 req/s).
2. **Regular work**: holds the regular rate. Its tail is the baseline, which must reach a 90% hit rate.
3. **Disruption**: one of the scenarios below.
4. **Observe**: regular load again. Recovery means three consecutive windows where every node
   is back within the baseline's throughput, latency and error bounds.

| Scenario | Disruption |
|---|---|
| `overload` (default) | Raise the offered rate (default 20,000 req/s) |
| `node-outage` | Raise the rate, stop one cache node, restart it after `TR_OUTAGE_SECS` |
| `cache-flush` | Clear every node's cache (`POST /flush`), then raise the rate |

**All strategies, or a subset** (restarts the nodes with the right `CACHE_STRATEGY` and generates charts):

```bash
./run_experiments.sh
TR_SCENARIO=cache-flush ./run_experiments.sh lru dual-ring
```

**Where the client runs.** `run_experiments.sh` runs the experiment client as the `runner`
container on the Docker network, next to the nodes (`TR_RUNNER=docker`, the default). Running
it on the Mac pushed every request through Docker Desktop's port forwarding, which stalled
under load. Charts are drawn on the host afterwards. `RUNNER_CPUS` (default 4) caps the runner.
On a laptop the local cache timeout is 50 ms, because Docker Desktop's VM occasionally freezes
for tens of milliseconds; the 10 ms program default is meant for dedicated machines.

**One strategy by hand.** Both sides must be set:

```bash
CACHE_STRATEGY=dual-ring docker compose -f docker/docker-compose-baseline.yml \
  up -d cache_node_1 cache_node_2 cache_node_3
cargo run -p twin_ring_exp --bin exp --release -- --strategy dual-ring --scenario overload
```

**Repeated trials:** `scripts/run_cache_flush_replicates.sh` runs conclusive cache-flush trials
for each strategy. Its logs go to `experiment_results/batches/`.

### Settings

All settings are optional `TR_*` environment variables. The main ones:

| Variable | Default | Meaning |
|---|---|---|
| `TR_SCENARIO` | `overload` | `overload`, `node-outage`, `cache-flush` |
| `TR_REGULAR_RPS` / `TR_OVERLOAD_RPS` | 7000 / 20000 | Offered request rates |
| `TR_WARMUP_SECS` / `TR_REGULAR_WORK_SECS` / `TR_OBSERVE_SECS` | 90 / 90 / 180 | Phase lengths |
| `TR_BASELINE_WINDOW_SECS` | 60 | Tail of regular work used as the baseline |
| `TR_KEY_SPACE` | 100000 | Distinct keys (must match the preload) |
| `TR_ZIPF_EXPONENT` | 1.40 | Key skew for warmup, regular work and observe |
| `TR_FAULT_ZIPF_EXPONENT` | = `TR_ZIPF_EXPONENT` | Key skew during the fault; near 0 is almost uniform |
| `TR_FAULT_KEY_OFFSET` | 0 | Shift the hot keys during the fault |
| `TR_KEY_DISTRIBUTION` | `cohort-zipf` | Or `scrambled-zipf`: a mixture of hashed Zipf components |
| `TR_SCRAMBLED_ZIPF_COMPONENTS` | 10 | Number of components for `scrambled-zipf` |
| `TR_OUTAGE_NODE` / `TR_OUTAGE_SECS` | 1 / 60 | Node-outage target and duration |
| `TR_OUTAGE_PRIMARY_FRACTION` | 1.0 | Share of outage traffic aimed at the stopped node's keys |
| `TR_MAX_IN_FLIGHT` | 12000 | Requests above this are recorded as shed |
| `TR_CASSANDRA_ENDPOINT` | `127.0.0.1:9042` | Cassandra the client reads on a miss |
| `TR_DB_TIMEOUT_MS` / `TR_DB_SESSIONS` | 120 / 3 | Client database deadline and connections |
| `TR_LEASE_WAIT_MS` | 10 | Pause before re-checking a key another client is filling |
| `TR_CACHE_TIMEOUT_MS` | 10 (50 via `run_experiments.sh`) | Deadline for every request to a cache node |
| `TR_CACHE_TIMEOUT_AS_MISS` | true | Fail open: a cache timeout counts as a miss and the client reads Cassandra |
| `TR_RUNNER` | `docker` | `run_experiments.sh`: run the client in a container (`docker`) or on this machine (`host`) |

The full list, with validation, is in `crates/twin_ring_exp/src/experiment/settings.rs`.

### Outputs

Each run writes to `experiment_results/runs/<date>/` (not committed):

```
<strategy>_<scenario>_<time>.csv                 per-node, per-window metrics
<strategy>_<scenario>_<time>_summary.json        settings, baseline, recovery outcome
<strategy>_<scenario>_<time>_measurements.jsonl  every measurement round, flushed as it arrives
```

Read the summary sidecar for the outcome rather than recomputing it from the CSV.

---

## Charts

```bash
cd charts && npm install   # once; needs Cairo: brew install cairo pango pkg-config

node charts/chart.mjs --csv experiment_results/runs/<date>/<run>.csv
# Compare strategies (same scenario only):
node charts/chart.mjs --csv <lru>.csv --csv <dual-ring>.csv --out <dir>
```

Produces `throughput`, `client_load`, `client_latency`, `cache_latency`, `db_latency`,
`hit_rate`, `db_errors`, `db_load` (database reads split into "after a cache miss" and
"during failover"), `metrics_staleness` and `recovery_bar` (goodput relative to baseline
over the observe phase) as PNGs.

Database metrics are measured by the client. In the per-node CSV, a node's `db_*` columns
are the client's database reads for keys whose L1 primary is that node; the database charts
use the client's totals instead, which also cover a stopped node's keys.

---

## Cassandra calibration

Measure the constrained Cassandra directly, without caches, before choosing new rates:

```bash
cargo run -p twin_ring_exp --bin baseline_no_cache --release
```

Rerun it after changing Cassandra CPU, memory, heap, timeout or concurrency.

---

## Dashboard

```bash
bash dashboard/run.sh   # → http://localhost:5173
```

Live charts, a run launcher and a past-runs browser. It tails the run's CSV and never polls `/stats`.

---

## Tests

```bash
cargo test --workspace
cargo test -p twin_ring_core cache_lru   # one strategy's in-memory tests
```

---

## Infrastructure defaults (`docker/docker-compose-baseline.yml`)

| Setting | Value |
|---|---|
| Cache TTL / max entries per node | 10s / 25,000 |
| Cache node limits | 1 CPU, `CACHE_NODE_MEMORY_LIMIT` (512m) |
| Client → Cassandra driver timeout | 120ms |
| Cassandra | 1 CPU, 1 GB, 256M heap, `concurrent_reads=2`, `read_request_timeout=100ms` |

Cassandra limits can be overridden with `CASSANDRA_CPUS`, `CASSANDRA_MEMORY_LIMIT`,
`CASSANDRA_CONCURRENT_READS`, `CASSANDRA_READ_TIMEOUT_MS` and `CASSANDRA_NATIVE_TRANSPORT_THREADS`.

---

## Common issues

- **Cassandra is slow to start**: allow 60–90s; dependent services wait for its health check.
- **Start fresh**: `docker compose -f docker/docker-compose-baseline.yml down -v`, then repeat Setup.
- **Port in use**: `lsof -i :8001`.
