//! Per-node CSV measurements and complete cluster polling rounds.
//! Client success means the client obtained the value. Cache nodes supply cache
//! counters; the client supplies database counters, because under look-aside
//! only the client reads the database. Rates use measured elapsed time.

use crate::experiment::topology::CONTROL_API;
use crate::experiment::workload::{ClientSample, DbQuery, RequestWindow, WorkloadStats};
use anyhow::Result;
use reqwest::Client;
use scylla::prepared_statement::PreparedStatement;
use scylla::{Session, SessionBuilder};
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
///
/// Cache nodes never read the database (look-aside), so these are cache
/// counters only. Database metrics come from the client.
#[derive(Debug, Deserialize, Clone)]
pub struct NodeStatsResponse {
    pub hits: u64,
    pub l1_hits: u64,
    pub l2_hits: u64,
    pub misses: u64,
    pub backup_misses: u64,
    #[serde(default)]
    pub lease_held: u64,
    /// Values installed by the client's `/fill` after its database read.
    pub cache_fills: u64,
    #[serde(default)]
    pub fills_rejected: u64,
    #[serde(default)]
    pub active_requests: u64,
    #[serde(default)]
    pub oldest_request_age_us: Option<u64>,
    pub cache_p50_us: u64,
    pub cache_p99_us: u64,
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
///
/// Cache fields come from the node. Database fields (`db_*`, `backup_db_calls`,
/// `fill_success_rate`) come from the client and cover the database reads it
/// made for keys whose L1 primary is this node.
#[derive(Debug, Clone, Serialize)]
pub struct NodeWindow {
    /// Unix timestamp in milliseconds when this window was recorded
    pub timestamp_ms: u128,
    /// The experiment phase at the time of this poll ("warmup", "inject", etc.)
    pub phase: String,
    /// Which node these metrics came from (e.g. "http://localhost:8001")
    pub node: String,

    // ---- Raw counts for this window (from the node) ----
    pub hits: u64,
    /// Normal main-cache hits, including non-dual-ring strategies.
    pub l1_hits: u64,
    /// Replicas served through a dual-ring `/backup` request.
    pub l2_hits: u64,
    pub misses: u64,
    pub backup_misses: u64,
    /// Leased/combined lookups told to wait for another client's fill.
    pub lease_held: u64,
    /// Values installed in this node's cache after a client database read.
    pub cache_fills: u64,
    /// Fills refused because the client's lease had expired or been replaced.
    pub fills_rejected: u64,
    pub active_requests: u64,
    pub oldest_request_age_us: Option<u64>,

    // ---- Client database reads for this node's keys ----
    /// Database reads made while this node was unreachable (not cached).
    pub backup_db_calls: u64,
    pub db_hits: u64,
    pub db_not_found: u64,
    pub db_errors: u64,

    // ---- Derived rates ----
    /// hits / (hits + misses + backup misses). Lease waits are excluded:
    /// a waiting client re-checks rather than causing another database read.
    pub hit_rate: f64,
    /// Cache lookups this node handled per second, including lease waits.
    pub throughput_rps: f64,
    /// Client database reads per second for this node's keys.
    pub db_call_rate: f64,
    /// Cache entries installed per second after client database reads.
    pub cache_fill_rate: f64,
    /// Fraction of the client's write-backs that the node installed.
    pub fill_success_rate: Option<f64>,

    // ---- Latency percentiles ----
    /// Node handler latency (cache work only; the node never waits on the database).
    pub cache_p50_us: u64,
    pub cache_p99_us: u64,
    /// Client database read latency for this node's keys. Zero when none ran.
    pub db_p50_us: u64,
    pub db_p99_us: u64,
    /// Number of non-expired entries currently in the cache.
    /// Cache-size sampling is intentionally absent from benchmark windows.
    pub live_entries: Option<u64>,
}

impl NodeWindow {
    /// Build a NodeWindow from a node's `/stats` response and the client's
    /// counters for the keys whose L1 primary is that node.
    pub fn from_response(
        resp: NodeStatsResponse,
        client: &RequestWindow,
        node: String,
        phase: String,
        window_secs: f64,
    ) -> Self {
        let lookups = resp.hits + resp.misses + resp.backup_misses;
        let fill_attempts = client.fills_installed + client.fills_rejected + client.fills_failed;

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
            lease_held: resp.lease_held,
            cache_fills: resp.cache_fills,
            fills_rejected: resp.fills_rejected,
            active_requests: resp.active_requests,
            oldest_request_age_us: resp.oldest_request_age_us,
            backup_db_calls: client.db_after_failover,
            db_hits: client.db_hits,
            db_not_found: client.db_not_found,
            db_errors: client.db_errors,
            hit_rate: if lookups == 0 {
                0.0
            } else {
                resp.hits as f64 / lookups as f64
            },
            throughput_rps: (lookups + resp.lease_held) as f64 / window_secs,
            db_call_rate: client.db_calls() as f64 / window_secs,
            cache_fill_rate: resp.cache_fills as f64 / window_secs,
            fill_success_rate: (fill_attempts > 0)
                .then(|| client.fills_installed as f64 / fill_attempts as f64),
            cache_p50_us: resp.cache_p50_us,
            cache_p99_us: resp.cache_p99_us,
            db_p50_us: client.db_p50_us.unwrap_or(0),
            db_p99_us: client.db_p99_us.unwrap_or(0),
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
            "lease_held",
            "backup_db_calls",
            "db_hits",
            "db_not_found",
            "db_errors",
            "cache_fills",
            "fills_rejected",
            "active_requests",
            "oldest_request_age_us",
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
            w.lease_held.to_string(),
            w.backup_db_calls.to_string(),
            w.db_hits.to_string(),
            w.db_not_found.to_string(),
            w.db_errors.to_string(),
            w.cache_fills.to_string(),
            w.fills_rejected.to_string(),
            w.active_requests.to_string(),
            w.oldest_request_age_us
                .map_or_else(String::new, |v| v.to_string()),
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
    /// One direct, low-rate CQL read from the runner; independent of caches.
    pub cassandra_sentinel: CassandraSentinelProbe,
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

/// Direct Cassandra responsiveness sampled once per polling round. This is
/// diagnostic telemetry only; it does not contribute to cache recovery rules.
#[derive(Debug, Clone, Serialize)]
pub struct CassandraSentinelProbe {
    pub available: bool,
    pub success: bool,
    pub elapsed_us: Option<u64>,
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
    metrics_nodes: Vec<String>,
    interval_secs: u64,
    client: Client,
    workload: Arc<WorkloadStats>,
    cassandra_endpoint: String,
    /// The sentinel probe runs the client's own database read.
    db_query: DbQuery,
}

impl StatsPoller {
    pub fn new(
        nodes: Vec<String>,
        metrics_nodes: Vec<String>,
        interval_secs: u64,
        workload: Arc<WorkloadStats>,
        cassandra_endpoint: String,
        db_query: DbQuery,
    ) -> Result<Self> {
        anyhow::ensure!(
            nodes.len() == metrics_nodes.len(),
            "node and metrics topology lengths differ"
        );
        Ok(Self {
            nodes,
            metrics_nodes,
            interval_secs,
            workload,
            cassandra_endpoint,
            db_query,
            client: Client::builder()
                .timeout(Duration::from_secs(
                    interval_secs.saturating_sub(1).clamp(2, 4),
                ))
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
        // This connection bypasses cache nodes. One read per polling interval
        // is negligible load and measures Cassandra even during node collapse.
        // Prepared once, like the client's reads, so the probe takes the same path.
        let sentinel_session = match SessionBuilder::new()
            .known_node(&self.cassandra_endpoint)
            .build()
            .await
        {
            Ok(session) => match session.prepare(self.db_query.cql()).await {
                Ok(select) => Some((session, select)),
                Err(_) => None,
            },
            Err(_) => None,
        };
        loop {
            sleep(interval).await;
            let phase = phase_rx.borrow().clone();
            let http = &self.client;
            let (responses, cassandra_pressure, cassandra_sentinel) = tokio::join!(
                futures::future::join_all(self.nodes.iter().zip(self.metrics_nodes.iter()).map(
                    |(node, metrics_node)| async move {
                        tokio::join!(stats_probe(http, metrics_node), liveness_probe(http, node))
                    }
                )),
                cassandra_pressure_probe(http),
                cassandra_sentinel_probe(sentinel_session.as_ref(), self.db_query),
            );
            let now = tokio::time::Instant::now();
            let timestamp_ms = unix_ms();
            let duration_secs = now.duration_since(last).as_secs_f64();
            let client = self.workload.snapshot_and_reset();
            let mut nodes = Vec::new();
            let mut missing_nodes = Vec::new();
            let mut probes = Vec::new();
            for (index, (node, ((stats_probe, stats), liveness))) in
                self.nodes.iter().zip(responses).enumerate()
            {
                probes.push(NodeProbe {
                    node: node.clone(),
                    liveness,
                    stats: stats_probe.clone(),
                });
                match stats {
                    Some(stats) => nodes.push(NodeWindow::from_response(
                        stats,
                        &client.by_primary[index],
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
                cassandra_sentinel,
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

async fn cassandra_sentinel_probe(
    session: Option<&(Session, PreparedStatement)>,
    query: DbQuery,
) -> CassandraSentinelProbe {
    let Some((session, select)) = session else {
        return CassandraSentinelProbe {
            available: false,
            success: false,
            elapsed_us: None,
        };
    };
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_millis(120),
        session.execute(select, ("key0", query.limit())),
    )
    .await;
    CassandraSentinelProbe {
        available: true,
        success: matches!(result, Ok(Ok(_))),
        elapsed_us: Some(started.elapsed().as_micros().try_into().unwrap_or(u64::MAX)),
    }
}

async fn cassandra_pressure_probe(client: &Client) -> Option<CassandraPressure> {
    let response = client
        .get(format!("{}/cassandra-metrics", *CONTROL_API))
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

    fn node_response() -> NodeStatsResponse {
        NodeStatsResponse {
            hits: 10,
            l1_hits: 10,
            l2_hits: 0,
            misses: 2,
            backup_misses: 0,
            lease_held: 3,
            cache_fills: 2,
            fills_rejected: 0,
            active_requests: 0,
            oldest_request_age_us: None,
            cache_p50_us: 10,
            cache_p99_us: 20,
            live_entries: None,
        }
    }

    #[test]
    fn missing_live_entries_stays_missing_in_a_window() {
        let client = RequestWindow {
            db_hits: 2,
            fills_installed: 2,
            ..Default::default()
        };
        let window = NodeWindow::from_response(
            node_response(),
            &client,
            "node".into(),
            "regular_work".into(),
            5.0,
        );

        assert_eq!(window.live_entries, None);
        assert_eq!(window.cache_fill_rate, 0.4);
        assert_eq!(window.fill_success_rate, Some(1.0));
    }

    #[test]
    fn database_columns_come_from_the_client_reads_for_that_node() {
        // The node reports cache work only. The client reports the database
        // reads it made for keys whose L1 primary is this node.
        let client = RequestWindow {
            db_after_l1_miss: 7,
            db_after_failover: 3,
            db_hits: 8,
            db_not_found: 0,
            db_errors: 2,
            db_p50_us: Some(900),
            db_p99_us: Some(40_000),
            fills_installed: 6,
            fills_rejected: 1,
            ..Default::default()
        };
        let window = NodeWindow::from_response(
            node_response(),
            &client,
            "node".into(),
            "overload".into(),
            5.0,
        );

        assert_eq!(
            (window.db_hits, window.db_not_found, window.db_errors),
            (8, 0, 2)
        );
        assert_eq!(window.db_call_rate, 2.0); // 10 reads in 5 s
        assert_eq!(window.backup_db_calls, 3);
        assert_eq!((window.db_p50_us, window.db_p99_us), (900, 40_000));
        assert_eq!(window.fill_success_rate, Some(6.0 / 7.0));
        // Hit rate covers real lookups only: 10 hits of 12. The 3 lease waits
        // are re-checks, not misses, but they are handled requests.
        assert!((window.hit_rate - 10.0 / 12.0).abs() < 1e-12);
        assert_eq!(window.throughput_rps, 3.0); // (12 + 3) / 5 s
    }

    #[test]
    fn a_window_without_database_reads_reports_zero_latency_not_a_guess() {
        let window = NodeWindow::from_response(
            node_response(),
            &RequestWindow::default(),
            "node".into(),
            "regular_work".into(),
            5.0,
        );
        assert_eq!(window.db_call_rate, 0.0);
        assert_eq!((window.db_p50_us, window.db_p99_us), (0, 0));
        assert_eq!(window.fill_success_rate, None);
    }

    #[test]
    fn probe_outcomes_have_stable_console_names() {
        assert_eq!(ProbeOutcome::Timeout.as_str(), "timeout");
        assert_eq!(ProbeOutcome::Connection.as_str(), "connection");
    }
}
