//! Fixed-arrival-rate Cassandra capacity calibration with no cache in front.
//!
//! Run this against the constrained, preloaded baseline compose stack before
//! selecting cache-experiment load levels.

use anyhow::{Result, ensure};
use clap::Parser;
use hdrhistogram::Histogram;
use scylla::execution_profile::ExecutionProfile;
use scylla::prepared_statement::PreparedStatement;
use scylla::{Session, SessionBuilder};
use twin_ring_exp::experiment::workload::DbQuery;
use serde::Serialize;
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};
use twin_ring_core::experiment_path::results_path;

const TICK: Duration = Duration::from_millis(1);

#[derive(Debug, Parser)]
#[command(about = "Measure Cassandra capacity with fixed offered read rates and no cache")]
struct Args {
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "500,1000,1500,2000,2500,3000,4000"
    )]
    rates: Vec<usize>,
    #[arg(long, default_value_t = 15)]
    warmup_secs: u64,
    #[arg(long, default_value_t = 30)]
    measure_secs: u64,
    /// Match the cache-node Cassandra driver deadline by default.
    #[arg(long, default_value_t = 120)]
    request_timeout_ms: u64,
    /// Independent Cassandra driver sessions. Match the three cache nodes so
    /// capacity calibration has the same client-session topology as a run.
    #[arg(long, default_value_t = 3)]
    sessions: usize,
    #[arg(long, default_value_t = 100)]
    max_p99_ms: u64,
    #[arg(long, default_value_t = 0.01)]
    max_error_rate: f64,
    #[arg(long, default_value_t = 12_000)]
    max_in_flight: usize,
    #[arg(long, default_value_t = 100_000)]
    key_space: u32,
    /// Rows per read, as TR_DB_ROWS_PER_READ in experiments: 0 reads the
    /// single-row kvstore.kv; N reads N rows of the key's kvstore.kv_rows.
    #[arg(long, default_value_t = 0)]
    rows_per_read: u32,
}

struct StepStats {
    offered: AtomicU64,
    admitted: AtomicU64,
    shed: AtomicU64,
    successful: AtomicU64,
    errors: AtomicU64,
    latencies_us: Mutex<Histogram<u64>>,
}

impl StepStats {
    fn new() -> Self {
        Self {
            offered: AtomicU64::new(0),
            admitted: AtomicU64::new(0),
            shed: AtomicU64::new(0),
            successful: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            latencies_us: Mutex::new(Histogram::new(3).expect("valid histogram")),
        }
    }

    fn record(&self, latency: Duration, success: bool) {
        if success {
            self.successful.fetch_add(1, Ordering::Relaxed);
        } else {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
        self.latencies_us
            .lock()
            .unwrap()
            .record(
                u64::try_from(latency.as_micros())
                    .unwrap_or(u64::MAX)
                    .max(1),
            )
            .expect("positive latency");
    }

    fn snapshot(&self, offered_rps: usize, duration: Duration) -> StepResult {
        let offered = self.offered.load(Ordering::Relaxed);
        let admitted = self.admitted.load(Ordering::Relaxed);
        let shed = self.shed.load(Ordering::Relaxed);
        let successful = self.successful.load(Ordering::Relaxed);
        let errors = self.errors.load(Ordering::Relaxed);
        let histogram = self.latencies_us.lock().unwrap();
        StepResult {
            offered_rps,
            duration_secs: duration.as_secs_f64(),
            offered,
            admitted,
            shed,
            successful,
            errors,
            successful_rps: successful as f64 / duration.as_secs_f64(),
            error_rate: (admitted > 0).then(|| errors as f64 / admitted as f64),
            shed_rate: (offered > 0).then(|| shed as f64 / offered as f64),
            p50_us: (!histogram.is_empty()).then(|| histogram.value_at_quantile(0.50)),
            p99_us: (!histogram.is_empty()).then(|| histogram.value_at_quantile(0.99)),
            healthy: false,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
struct StepResult {
    offered_rps: usize,
    duration_secs: f64,
    offered: u64,
    admitted: u64,
    shed: u64,
    successful: u64,
    errors: u64,
    successful_rps: f64,
    error_rate: Option<f64>,
    shed_rate: Option<f64>,
    p50_us: Option<u64>,
    p99_us: Option<u64>,
    healthy: bool,
}

#[derive(Debug, Serialize)]
struct Report {
    protocol: &'static str,
    cassandra_endpoint: String,
    key_space: u32,
    rows_per_read: u32,
    driver_timeout_ms: u64,
    sessions: usize,
    max_p99_ms: u64,
    max_error_rate: f64,
    max_in_flight: usize,
    warmup_secs: u64,
    measure_secs: u64,
    steps: Vec<StepResult>,
    sustainable_capacity_rps: Option<usize>,
    first_unhealthy_rate_rps: Option<usize>,
}

#[derive(Default)]
struct ArrivalPacer {
    fractional: f64,
}

impl ArrivalPacer {
    fn arrivals(&mut self, rate: usize, elapsed: Duration) -> usize {
        let due = self.fractional + rate as f64 * elapsed.as_secs_f64();
        let count = due.floor().min(usize::MAX as f64) as usize;
        self.fractional = due - count as f64;
        count
    }
}

async fn run_rate(
    sessions: Vec<Arc<(Session, PreparedStatement)>>,
    limit: i32,
    rate: usize,
    duration: Duration,
    max_in_flight: usize,
    key_space: u32,
) -> StepResult {
    let stats = Arc::new(StepStats::new());
    let permits = Arc::new(Semaphore::new(max_in_flight));
    let mut reads = JoinSet::new();
    let started = Instant::now();
    let deadline = started + duration;
    let mut last_tick = started;
    let mut key_index = 0u32;
    let mut pacer = ArrivalPacer::default();
    let mut tick = tokio::time::interval(TICK);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

    while Instant::now() < deadline {
        tick.tick().await;
        let now = Instant::now();
        let elapsed = now
            .saturating_duration_since(last_tick)
            .min(Duration::from_secs(1));
        last_tick = now;
        for _ in 0..pacer.arrivals(rate, elapsed) {
            stats.offered.fetch_add(1, Ordering::Relaxed);
            let Ok(permit) = permits.clone().try_acquire_owned() else {
                stats.shed.fetch_add(1, Ordering::Relaxed);
                continue;
            };
            stats.admitted.fetch_add(1, Ordering::Relaxed);
            let key = format!("key{key_index}");
            key_index = (key_index + 1) % key_space;
            let session = Arc::clone(&sessions[key_index as usize % sessions.len()]);
            let stats = stats.clone();
            reads.spawn(async move {
                let began = Instant::now();
                let (session, select) = &*session;
                let success = session.execute(select, (key, limit)).await.is_ok();
                stats.record(began.elapsed(), success);
                drop(permit);
            });
        }
        while reads.try_join_next().is_some() {}
    }
    while reads.join_next().await.is_some() {}
    stats.snapshot(rate, duration)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(
        !args.rates.is_empty(),
        "at least one --rates value is required"
    );
    ensure!(
        args.rates.iter().all(|rate| *rate > 0),
        "rates must be positive"
    );
    ensure!(
        args.warmup_secs > 0 && args.measure_secs > 0,
        "durations must be positive"
    );
    ensure!(
        args.key_space > 0 && args.max_in_flight > 0 && args.sessions > 0,
        "key space, in-flight limit, and sessions must be positive"
    );
    ensure!(
        args.max_error_rate.is_finite() && (0.0..=1.0).contains(&args.max_error_rate),
        "max error rate must be a fraction"
    );

    let host = env::var("CASSANDRA_HOST").unwrap_or_else(|_| "localhost".into());
    let port = env::var("CASSANDRA_PORT").unwrap_or_else(|_| "9042".into());
    let endpoint = format!("{host}:{port}");
    let profile = ExecutionProfile::builder()
        .request_timeout(Some(Duration::from_millis(args.request_timeout_ms)))
        .build();
    println!("Connecting directly to Cassandra at {endpoint}…");
    let query = DbQuery {
        rows_per_read: args.rows_per_read,
    };
    println!("Each read: {} (LIMIT {})", query.cql(), query.limit());
    let mut sessions = Vec::with_capacity(args.sessions);
    for _ in 0..args.sessions {
        let session = SessionBuilder::new()
            .known_node(&endpoint)
            .default_execution_profile_handle(profile.clone().into_handle())
            .build()
            .await?;
        // Prepared once per session, the same read path as the experiment client.
        let select = session.prepare(query.cql()).await?;
        sessions.push(Arc::new((session, select)));
    }

    let csv_path = results_path("cassandra_capacity")?;
    let summary_path = csv_path.with_file_name(format!(
        "{}_summary.json",
        csv_path.file_stem().unwrap().to_string_lossy()
    ));
    let mut csv = csv::Writer::from_path(&csv_path)?;
    csv.write_record([
        "offered_rps",
        "duration_secs",
        "offered",
        "admitted",
        "shed",
        "successful",
        "errors",
        "successful_rps",
        "error_rate",
        "shed_rate",
        "p50_us",
        "p99_us",
        "healthy",
    ])?;
    println!("Capacity samples → {}", csv_path.display());

    let mut steps = Vec::new();
    for &rate in &args.rates {
        println!("\n{rate}/s: settling for {}s…", args.warmup_secs);
        run_rate(
            sessions.clone(),
            query.limit(),
            rate,
            Duration::from_secs(args.warmup_secs),
            args.max_in_flight,
            args.key_space,
        )
        .await;
        println!("{rate}/s: measuring for {}s…", args.measure_secs);
        let mut step = run_rate(
            sessions.clone(),
            query.limit(),
            rate,
            Duration::from_secs(args.measure_secs),
            args.max_in_flight,
            args.key_space,
        )
        .await;
        step.healthy = step.error_rate.is_some_and(|v| v <= args.max_error_rate)
            && step.shed_rate.is_some_and(|v| v <= args.max_error_rate)
            && step.p99_us.is_some_and(|p99| p99 <= args.max_p99_ms * 1000);
        println!(
            "  success={:.0}/s errors={:.2}% p99={}µs => {}",
            step.successful_rps,
            step.error_rate.unwrap_or(1.0) * 100.0,
            step.p99_us
                .map_or_else(|| "unobserved".into(), |v| format!("{v}")),
            if step.healthy { "healthy" } else { "unhealthy" },
        );
        csv.serialize(&step)?;
        csv.flush()?;
        steps.push(step);
    }

    let sustainable_capacity_rps = steps
        .iter()
        .filter(|step| step.healthy)
        .map(|step| step.offered_rps)
        .max();
    let first_unhealthy_rate_rps = steps
        .iter()
        .find(|step| !step.healthy)
        .map(|step| step.offered_rps);
    let report = Report {
        protocol: "fixed_arrival_rate_no_cache_v1",
        cassandra_endpoint: endpoint,
        key_space: args.key_space,
        rows_per_read: args.rows_per_read,
        driver_timeout_ms: args.request_timeout_ms,
        sessions: args.sessions,
        max_p99_ms: args.max_p99_ms,
        max_error_rate: args.max_error_rate,
        max_in_flight: args.max_in_flight,
        warmup_secs: args.warmup_secs,
        measure_secs: args.measure_secs,
        steps,
        sustainable_capacity_rps,
        first_unhealthy_rate_rps,
    };
    std::fs::write(&summary_path, serde_json::to_string_pretty(&report)?)?;
    println!("Capacity summary → {}", summary_path.display());
    match (
        report.sustainable_capacity_rps,
        report.first_unhealthy_rate_rps,
    ) {
        (Some(healthy), Some(unhealthy)) => {
            println!("Measured capacity: {healthy}/s healthy; first unhealthy rate: {unhealthy}/s.")
        }
        (Some(healthy), None) => println!(
            "Measured capacity is at least {healthy}/s; extend --rates to find the boundary."
        ),
        _ => println!(
            "No tested rate met the configured health criteria; inspect the CSV before cache experiments."
        ),
    }
    Ok(())
}
