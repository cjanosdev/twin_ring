//! Per-node CSV measurements and complete cluster polling rounds.
//! Client success means a completed HTTP 200 read; node counters supply database
//! diagnostics. Rates use measured elapsed time, not a nominal sleep duration.

use crate::experiment::topology::CONTROL_API;
use crate::experiment::workload::{ClientSample, WorkloadStats};
use anyhow::Result;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, watch};
use tokio::time::sleep;

// ============================================================
// NodeStatsResponse — mirrors the JSON from GET /stats on a node
// ============================================================

/// Deserializes the JSON body returned by `GET /stats` on a cache node.
///
/// Rust concept: #[derive(Deserialize)]
///   This attribute tells the compiler to automatically generate code
///   that can parse JSON (or other formats) into this struct.
///   The field names must match the JSON keys exactly.
#[derive(Debug, Deserialize, Clone)]
pub struct NodeStatsResponse {
    pub hits: u64,
    pub l1_hits: u64,
    pub l2_hits: u64,
    pub misses: u64,
    pub backup_misses: u64,
    pub backup_db_calls: u64,
    pub db_hits: u64,
    pub db_not_found: u64,
    /// Spikes when Cassandra is overloaded — the primary metastable signal
    pub db_errors: u64,
    /// Values actually installed in the cache after a successful DB read.
    pub cache_fills: u64,
    pub cache_p50_us: u64,
    pub cache_p99_us: u64,
    pub db_p50_us: u64,
    pub db_p99_us: u64,
    /// Omitted from benchmark `/stats` responses so metrics polling never
    /// blocks on a cache-wide size scan.
    #[serde(default)]
    pub live_entries: Option<u64>,
}

// ============================================================
// NodeWindow — one polling window's worth of computed metrics
// ============================================================

/// All metrics for a single time window on a single node.
/// Kept as per-node rows in the CSV; recovery evaluates complete polling rounds.
#[derive(Debug, Clone, Serialize)]
pub struct NodeWindow {
    /// Unix timestamp in milliseconds when this window was recorded
    pub timestamp_ms: u128,
    /// The experiment phase at the time of this poll ("warmup", "inject", etc.)
    pub phase: String,
    /// Which node these metrics came from (e.g. "http://localhost:8001")
    pub node: String,

    // ---- Raw counts for this window ----
    pub hits: u64,
    /// Normal main-cache hits, including non-dual-ring strategies.
    pub l1_hits: u64,
    /// Replicas served through a dual-ring `/backup` request.
    pub l2_hits: u64,
    pub misses: u64,
    pub backup_misses: u64,
    pub backup_db_calls: u64,
    pub db_hits: u64,
    pub db_not_found: u64,
    pub db_errors: u64,
    /// Successful cache installations. Compare this with DB successes to see
    /// whether a cold cache is refilling or remaining starved after a fault.
    pub cache_fills: u64,

    // ---- Derived rates ----
    /// hits / (hits + misses) — rises during warmup, drops when cache goes cold
    pub hit_rate: f64,
    /// Total GET requests per second in this window
    pub throughput_rps: f64,
    /// Cassandra calls per second — spikes when cache is cold
    pub db_call_rate: f64,
    /// Cache entries installed per second after DB reads.
    pub cache_fill_rate: f64,
    /// Fraction of successful DB value reads that produced a cache fill.
    pub fill_success_rate: Option<f64>,

    // ---- Latency percentiles (from the node) ----
    pub cache_p50_us: u64,
    /// p99 of full request latency. For hits: sub-ms. For misses: includes DB time.
    pub cache_p99_us: u64,
    pub db_p50_us: u64,
    /// p99 of Cassandra call latency. Spikes under metastable failure.
    pub db_p99_us: u64,
    /// Number of non-expired entries currently in the cache.
    /// Cache-size sampling is intentionally absent from benchmark windows.
    pub live_entries: Option<u64>,
}

impl NodeWindow {
    /// Build a NodeWindow from a raw /stats response plus context.
    pub fn from_response(
        resp: NodeStatsResponse,
        node: String,
        phase: String,
        window_secs: f64,
    ) -> Self {
        let total = resp.hits + resp.misses;
        let db_total = resp.db_hits + resp.db_not_found + resp.db_errors;

        NodeWindow {
            timestamp_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
            phase,
            node,
            hits: resp.hits,
            l1_hits: resp.l1_hits,
            l2_hits: resp.l2_hits,
            misses: resp.misses,
            backup_misses: resp.backup_misses,
            backup_db_calls: resp.backup_db_calls,
            db_hits: resp.db_hits,
            db_not_found: resp.db_not_found,
            db_errors: resp.db_errors,
            cache_fills: resp.cache_fills,
            hit_rate: if total == 0 {
                0.0
            } else {
                resp.hits as f64 / total as f64
            },
            throughput_rps: total as f64 / window_secs,
            db_call_rate: db_total as f64 / window_secs,
            cache_fill_rate: resp.cache_fills as f64 / window_secs,
            fill_success_rate: (resp.db_hits > 0)
                .then(|| resp.cache_fills as f64 / resp.db_hits as f64),
            cache_p50_us: resp.cache_p50_us,
            cache_p99_us: resp.cache_p99_us,
            db_p50_us: resp.db_p50_us,
            db_p99_us: resp.db_p99_us,
            live_entries: resp.live_entries,
        }
    }
}

// ============================================================
// MetricsWriter — writes NodeWindows to a CSV file
// ============================================================

/// Opens a CSV file and writes one row per NodeWindow.
/// Create it once at the start of your experiment, call write() for each window.
pub struct MetricsWriter {
    writer: csv::Writer<File>,
}

impl MetricsWriter {
    /// Create (or overwrite) the CSV file at `path` and write the header row.
    pub fn new(path: &Path) -> Result<Self> {
        let mut writer = csv::Writer::from_path(path)?;
        writer.write_record([
            "timestamp_ms",
            "phase",
            "node",
            "hits",
            "l1_hits",
            "l2_hits",
            "misses",
            "backup_misses",
            "backup_db_calls",
            "db_hits",
            "db_not_found",
            "db_errors",
            "cache_fills",
            "hit_rate",
            "throughput_rps",
            "db_call_rate",
            "cache_fill_rate",
            "fill_success_rate",
            "cache_p50_us",
            "cache_p99_us",
            "db_p50_us",
            "db_p99_us",
            "live_entries",
        ])?;
        writer.flush()?;
        Ok(MetricsWriter { writer })
    }

    /// Append one row for the given window. Flushes to disk immediately
    /// so data is not lost if the experiment crashes.
    pub fn write(&mut self, w: &NodeWindow) -> Result<()> {
        self.writer.write_record(&[
            w.timestamp_ms.to_string(),
            w.phase.clone(),
            w.node.clone(),
            w.hits.to_string(),
            w.l1_hits.to_string(),
            w.l2_hits.to_string(),
            w.misses.to_string(),
            w.backup_misses.to_string(),
            w.backup_db_calls.to_string(),
            w.db_hits.to_string(),
            w.db_not_found.to_string(),
            w.db_errors.to_string(),
            w.cache_fills.to_string(),
            format!("{:.4}", w.hit_rate),
            format!("{:.1}", w.throughput_rps),
            format!("{:.1}", w.db_call_rate),
            format!("{:.1}", w.cache_fill_rate),
            w.fill_success_rate
                .map_or_else(String::new, |rate| format!("{rate:.4}")),
            w.cache_p50_us.to_string(),
            w.cache_p99_us.to_string(),
            w.db_p50_us.to_string(),
            w.db_p99_us.to_string(),
            w.live_entries
                .map_or_else(String::new, |count| count.to_string()),
        ])?;
        self.writer.flush()?;
        Ok(())
    }
}

/// One polling round, with actual elapsed time and all client outcomes.
/// Missing node telemetry and windows spanning phases remain explicit.
#[derive(Debug, Clone, Serialize)]
pub struct MeasurementRound {
    pub sequence: u64,
    pub started_ms: u128,
    pub timestamp_ms: u128,
    pub duration_secs: f64,
    pub phase: String,
    pub nodes: Vec<NodeWindow>,
    pub client: ClientSample,
    pub missing_nodes: Vec<String>,
    /// Results of separate liveness and metrics probes for every node. These
    /// distinguish a blocked `/stats` handler from a node whose HTTP service is
    /// unreachable in the same window.
    pub probes: Vec<NodeProbe>,
    pub cassandra_pressure: Option<CassandraPressure>,
    pub unaligned_nodes: Vec<String>,
    pub aligned: bool,
    pub phase_consistent: bool,
}

/// Outcome of one endpoint probe. `elapsed_us` is useful for distinguishing a
/// quick connection refusal from a request that consumed the complete timeout.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProbeOutcome {
    Ok,
    Timeout,
    Connection,
    HttpStatus,
    Decode,
    Other,
}

impl ProbeOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Timeout => "timeout",
            Self::Connection => "connection",
            Self::HttpStatus => "http_status",
            Self::Decode => "decode",
            Self::Other => "other",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct EndpointProbe {
    pub outcome: ProbeOutcome,
    pub status_code: Option<u16>,
    pub elapsed_us: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeProbe {
    pub node: String,
    pub liveness: EndpointProbe,
    pub stats: EndpointProbe,
}

/// Container-level Cassandra pressure sampled with each experiment window.
/// Missing Docker metrics stay explicit without invalidating the independently
/// measured client and node outcomes.
#[derive(Debug, Clone, Serialize)]
pub struct CassandraPressure {
    pub memory_pct: f64,
    pub cpu_pct: Option<f64>,
    pub used_bytes: u64,
    pub limit_bytes: u64,
}

impl MeasurementRound {
    /// A polling interval can be wholly in observation while a slow read from
    /// overload is still running or completes inside it.
    pub fn within_one_phase(&self) -> bool {
        self.phase_consistent
            && self.client.prior_phase_in_flight == 0
            && self.client.prior_phase_finished == 0
    }

    pub fn complete(&self, expected: usize) -> bool {
        self.missing_nodes.is_empty()
            && self.nodes.len() == expected
            && self.client.by_primary.len() == expected
    }
}

pub struct StatsPoller {
    nodes: Vec<String>,
    interval_secs: u64,
    client: Client,
    workload: Arc<WorkloadStats>,
}

impl StatsPoller {
    pub fn new(
        nodes: Vec<String>,
        interval_secs: u64,
        workload: Arc<WorkloadStats>,
    ) -> Result<Self> {
        Ok(Self {
            nodes,
            interval_secs,
            workload,
            client: Client::builder()
                .timeout(Duration::from_secs(interval_secs.clamp(1, 2)))
                .build()?,
        })
    }

    /// Poll the nodes concurrently. A failed request produces an incomplete
    /// round rather than disappearing. The next round is also unaligned because
    /// it may contain counters accumulated across the failed drain.
    pub async fn run(self, phase_rx: watch::Receiver<String>, tx: mpsc::Sender<MeasurementRound>) {
        let interval = Duration::from_secs(self.interval_secs);
        let mut last = tokio::time::Instant::now();
        let mut last_ms = unix_ms();
        let mut previously_missing = self.nodes.clone();
        let mut previous_phase = None;
        let mut sequence = 0;
        loop {
            sleep(interval).await;
            let phase = phase_rx.borrow().clone();
            let http = &self.client;
            let (responses, cassandra_pressure) = tokio::join!(
                futures::future::join_all(self.nodes.iter().map(|node| async move {
                    tokio::join!(stats_probe(http, node), liveness_probe(http, node))
                })),
                cassandra_pressure_probe(http),
            );
            let now = tokio::time::Instant::now();
            let timestamp_ms = unix_ms();
            let duration_secs = now.duration_since(last).as_secs_f64();
            let client = self.workload.snapshot_and_reset();
            let mut nodes = Vec::new();
            let mut missing_nodes = Vec::new();
            let mut probes = Vec::new();
            for (node, ((stats_probe, stats), liveness)) in self.nodes.iter().zip(responses) {
                probes.push(NodeProbe {
                    node: node.clone(),
                    liveness,
                    stats: stats_probe.clone(),
                });
                match stats {
                    Some(stats) => nodes.push(NodeWindow::from_response(
                        stats,
                        node.clone(),
                        phase.clone(),
                        duration_secs,
                    )),
                    None => missing_nodes.push(node.clone()),
                }
            }
            sequence += 1;
            let unaligned_nodes: Vec<_> = self
                .nodes
                .iter()
                .filter(|node| previously_missing.contains(node) || missing_nodes.contains(node))
                .cloned()
                .collect();
            let phase_consistent =
                previous_phase.as_ref() == Some(&phase) && *phase_rx.borrow() == phase;
            let round = MeasurementRound {
                sequence,
                started_ms: last_ms,
                timestamp_ms,
                duration_secs,
                phase: phase.clone(),
                nodes,
                client,
                missing_nodes,
                probes,
                cassandra_pressure,
                aligned: unaligned_nodes.is_empty(),
                unaligned_nodes,
                phase_consistent,
            };
            previously_missing = round.missing_nodes.clone();
            previous_phase = Some(phase);
            last = now;
            last_ms = timestamp_ms;
            if tx.send(round).await.is_err() {
                return;
            }
        }
    }
}

async fn stats_probe(client: &Client, node: &str) -> (EndpointProbe, Option<NodeStatsResponse>) {
    let started = Instant::now();
    match client.get(format!("{node}/stats")).send().await {
        Ok(response) if !response.status().is_success() => (
            probe(
                ProbeOutcome::HttpStatus,
                Some(response.status().as_u16()),
                started,
            ),
            None,
        ),
        Ok(response) => {
            let status_code = Some(response.status().as_u16());
            match response.json::<NodeStatsResponse>().await {
                Ok(stats) => (probe(ProbeOutcome::Ok, status_code, started), Some(stats)),
                Err(_) => (probe(ProbeOutcome::Decode, status_code, started), None),
            }
        }
        Err(error) => (
            probe(
                classify_error(&error),
                error.status().map(|s| s.as_u16()),
                started,
            ),
            None,
        ),
    }
}

#[derive(Deserialize)]
struct CassandraPressureResponse {
    mem_pct: f64,
    cpu_pct: Option<f64>,
    used_bytes: u64,
    limit_bytes: u64,
}

async fn cassandra_pressure_probe(client: &Client) -> Option<CassandraPressure> {
    let response = client
        .get(format!("{CONTROL_API}/cassandra-metrics"))
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?;
    let metrics: CassandraPressureResponse = response.json().await.ok()?;
    Some(CassandraPressure {
        memory_pct: metrics.mem_pct,
        cpu_pct: metrics.cpu_pct,
        used_bytes: metrics.used_bytes,
        limit_bytes: metrics.limit_bytes,
    })
}

async fn liveness_probe(client: &Client, node: &str) -> EndpointProbe {
    let started = Instant::now();
    match client.get(format!("{node}/")).send().await {
        Ok(response) if !response.status().is_success() => probe(
            ProbeOutcome::HttpStatus,
            Some(response.status().as_u16()),
            started,
        ),
        Ok(response) => {
            let status_code = Some(response.status().as_u16());
            match response.bytes().await {
                Ok(_) => probe(ProbeOutcome::Ok, status_code, started),
                Err(error) => probe(
                    classify_error(&error),
                    status_code.or(error.status().map(|s| s.as_u16())),
                    started,
                ),
            }
        }
        Err(error) => probe(
            classify_error(&error),
            error.status().map(|s| s.as_u16()),
            started,
        ),
    }
}

fn classify_error(error: &reqwest::Error) -> ProbeOutcome {
    if error.is_timeout() {
        ProbeOutcome::Timeout
    } else if error.is_connect() {
        ProbeOutcome::Connection
    } else {
        ProbeOutcome::Other
    }
}

fn probe(outcome: ProbeOutcome, status_code: Option<u16>, started: Instant) -> EndpointProbe {
    EndpointProbe {
        outcome,
        status_code,
        elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
    }
}

fn unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_live_entries_stays_missing_in_a_window() {
        let response = NodeStatsResponse {
            hits: 10,
            l1_hits: 10,
            l2_hits: 0,
            misses: 2,
            backup_misses: 0,
            backup_db_calls: 0,
            db_hits: 2,
            db_not_found: 0,
            db_errors: 0,
            cache_fills: 2,
            cache_p50_us: 10,
            cache_p99_us: 20,
            db_p50_us: 30,
            db_p99_us: 40,
            live_entries: None,
        };

        let window = NodeWindow::from_response(response, "node".into(), "regular_work".into(), 5.0);

        assert_eq!(window.live_entries, None);
        assert_eq!(window.cache_fill_rate, 0.4);
        assert_eq!(window.fill_success_rate, Some(1.0));
    }

    #[test]
    fn probe_outcomes_have_stable_console_names() {
        assert_eq!(ProbeOutcome::Timeout.as_str(), "timeout");
        assert_eq!(ProbeOutcome::Connection.as_str(), "connection");
    }
}
