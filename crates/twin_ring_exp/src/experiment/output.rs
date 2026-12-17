//! Run reports and charts. The sidecar stores measurements and assessments so
//! charts can display the same recovery decisions without reimplementing them.
use super::cluster::CacheFlushNode;
use super::outage::OutageEvents;
use super::recovery::{RecoveryTracker, RunOutcome};
use super::scenario::Scenario;
use super::settings::ExperimentSettings;
use super::workload::RunnerLagLimits;
use crate::measurements::MeasurementRound;
use std::collections::BTreeMap;
use std::time::Duration;
use anyhow::Result;
use serde_json::json;
use std::io::{BufWriter, Write};
use std::path::Path;

pub fn print_window(w: &MeasurementRound) {
    let goodput = w.client.total.successful as f64 / w.duration_secs;
    let offered = w.client.total.offered as f64 / w.duration_secs;
    let admitted = w.client.total.admitted as f64 / w.duration_secs;
    // Database reads are the client's (look-aside), counted across every
    // partition, including the keys of a node that is currently stopped.
    let client = &w.client.total;
    let db_reads_per_sec = client.db_calls() as f64 / w.duration_secs;
    let db_after_miss_per_sec = client.db_after_l1_miss as f64 / w.duration_secs;
    let db_after_failover_per_sec = client.db_after_failover as f64 / w.duration_secs;
    let fills_per_sec: f64 =
        w.nodes.iter().map(|node| node.cache_fills).sum::<u64>() as f64 / w.duration_secs;
    let active_requests: u64 = w.nodes.iter().map(|node| node.active_requests).sum();
    let active_db_calls = w.client.active_db_calls;
    let oldest_request = w
        .nodes
        .iter()
        .filter_map(|node| node.oldest_request_age_us)
        .max()
        .map_or_else(|| "unobserved".into(), |v| format!("{v}µs"));
    let oldest_db_call = w
        .client
        .oldest_db_call_age_us
        .map_or_else(|| "unobserved".into(), |v| format!("{v}µs"));
    let sentinel = w.cassandra_sentinel.elapsed_us.map_or_else(
        || "unavailable".into(),
        |v| {
            format!(
                "{}:{}µs",
                if w.cassandra_sentinel.success {
                    "ok"
                } else {
                    "error"
                },
                v
            )
        },
    );
    let cassandra_pressure = w.cassandra_pressure.as_ref().map_or_else(
        || " cassandra_pressure=unavailable".to_string(),
        |pressure| {
            let cpu = pressure
                .cpu_pct
                .map_or_else(|| "unobserved".into(), |value| format!("{value:.0}%"));
            format!(
                " cassandra_mem={:.0}% cassandra_cpu={cpu}",
                pressure.memory_pct
            )
        },
    );
    let success_latency = w
        .client
        .total
        .success_latency_p95_us
        .map_or_else(|| "unobserved".into(), |v| format!("{v}µs"));
    let completed_latency = w
        .client
        .total
        .completed_latency_p95_us
        .map_or_else(|| "unobserved".into(), |v| format!("{v}µs"));
    let probe_detail = (!w.missing_nodes.is_empty()).then(|| {
        w.probes
            .iter()
            .filter(|probe| probe.stats.outcome != crate::measurements::ProbeOutcome::Ok)
            .map(|probe| {
                format!(
                    "{}:stats_{};live_{}",
                    probe.node,
                    probe.stats.outcome.as_str(),
                    probe.liveness.outcome.as_str()
                )
            })
            .collect::<Vec<_>>()
            .join(",")
    });
    let runner = &w.client.runner;
    let runner_lag = runner
        .start_delay_p99_us
        .map_or_else(|| "unobserved".into(), |v| format!("{v}µs"));
    let runner_rss = runner
        .rss_bytes
        .map_or_else(|| "unobserved".into(), |v| format!("{}MB", v / (1024 * 1024)));
    println!(
        "  [{}] offered_rps={offered:.0} admitted_rps={admitted:.0} successful_rps={goodput:.0} client_success_p95={success_latency} runner_lag_p99={runner_lag} runner_rss={runner_rss} client_completed_p95={completed_latency} db_reads_rps={db_reads_per_sec:.0} (after_miss={db_after_miss_per_sec:.0} failover={db_after_failover_per_sec:.0}) db_errors={} db_busy={} db_outstanding={} backup_hits={} lease_waits={} cache_timeouts={} cache_fills_rps={fills_per_sec:.0} active_cache={active_requests} oldest_cache={oldest_request} active_db={active_db_calls} oldest_db={oldest_db_call} request_errors={} shed={} in_flight={} missing_nodes={} cassandra_sentinel={}{}{}",
        w.phase,
        client.db_errors,
        runner.db_busy,
        runner.db_outstanding_max,
        client.backup_hits,
        client.lease_waits,
        client.cache_timeouts,
        client.failed(),
        w.client.total.shed,
        w.client.in_flight,
        w.missing_nodes.len(),
        sentinel,
        probe_detail.map_or_else(String::new, |detail| format!(" probes={detail}")),
        cassandra_pressure,
    );
    if runner.limited {
        println!(
            "  ⚠ RUNNER FELL BEHIND in this window (start delay p99={runner_lag}, worst tick {}µs late): the load generator, not the system, may have shaped it",
            runner.tick_late_max_us
        );
    }
}

/// Did the load generator keep up? Every window after warmup must be free of
/// runner lag for the run to count as valid; nothing is corrected afterwards.
pub(super) fn runner_health(
    settings: &ExperimentSettings,
    measurements: &[MeasurementRound],
) -> serde_json::Value {
    let limits =
        RunnerLagLimits::for_cache_timeout(Duration::from_millis(settings.cache_timeout_ms));
    let mut limited_by_phase: BTreeMap<&str, usize> = BTreeMap::new();
    for round in measurements.iter().filter(|round| round.client.runner.limited) {
        *limited_by_phase.entry(round.phase.as_str()).or_default() += 1;
    }
    let limited_after_warmup: usize = limited_by_phase
        .iter()
        .filter(|(phase, _)| **phase != "warmup")
        .map(|(_, count)| count)
        .sum();
    let runners = || measurements.iter().map(|round| &round.client.runner);
    json!({
        "check": "runner_lag_v1",
        "limits": limits,
        "valid": limited_after_warmup == 0,
        "limited_windows_after_warmup": limited_after_warmup,
        "limited_windows_by_phase": limited_by_phase,
        "worst_start_delay_p99_us": runners().filter_map(|r| r.start_delay_p99_us).max(),
        "worst_tick_late_us": runners().map(|r| r.tick_late_max_us).max(),
        "max_rss_bytes": runners().filter_map(|r| r.rss_bytes).max(),
        "max_unjoined_tasks": runners().map(|r| r.unjoined_tasks).max(),
        "db_client_timeouts": runners().map(|r| r.db_client_timeouts).sum::<u64>(),
        "db_busy": runners().map(|r| r.db_busy).sum::<u64>(),
        "max_db_outstanding": runners().map(|r| r.db_outstanding_max).max(),
    })
}

pub struct Summary<'a> {
    pub strategy: &'a str,
    pub tracker: &'a RecoveryTracker,
    pub settings: &'a ExperimentSettings,
    pub recovery_started_ms: u128,
    pub regular_load_restored_ms: Option<u128>,
    pub outage_events: &'a OutageEvents,
    pub cache_flush_ms: Option<u128>,
    pub cache_flush_nodes: Option<&'a [CacheFlushNode]>,
    pub outcome: RunOutcome,
    pub measurements: &'a [MeasurementRound],
}

pub fn write_summary(path: &Path, s: &Summary<'_>) -> Result<()> {
    let summary = summary_value(s);
    std::fs::write(path, serde_json::to_string_pretty(&summary)?)?;
    Ok(())
}

pub(super) fn summary_value(s: &Summary<'_>) -> serde_json::Value {
    let mut summary = json!({
        "protocol": s.settings.scenario.protocol(),
        "scenario": s.settings.scenario,
        "recovery_evaluation": "sustained_cluster_v6",
        "workload_model": "fixed_arrival_rate_v1",
        "cache_access": "look_aside_v1",
        "key_distribution": s.settings.key_distribution,
        "scrambled_zipf_components": s.settings.scrambled_zipf_components,
        "baseline_validation": "complete_fixed_rate_regular_work_and_basic_service_health_v2",
        "recovery_threshold_reference": "observed_regular_work_bounds_v1",
        "run_status": "completed",
        "settings": s.settings,
        "client_fallback_policy": "l1_connection_error_then_l2_backup_then_database_v2",
        "cache_timeout_policy": if s.settings.cache_timeout_as_miss { "timeout_is_miss_v1" } else { "timeout_is_failure_v1" },
        "node_failure_injected": s.outage_events.stop_acknowledged_ms.is_some(),
        "outage_node": (s.settings.scenario == Scenario::NodeOutage).then_some(s.settings.outage_node),
        "outage_secs": (s.settings.scenario == Scenario::NodeOutage).then_some(s.settings.outage_secs),
        "outage_events": s.outage_events,
        "cache_flush": null,
        "routing_membership_changed": false,
        "strategy": s.strategy,
        "outcome": s.outcome,
        "outcome_description": s.tracker.outcome_description(s.outcome),
        "baseline_usable_for_verdict": true,
        "recovery_criteria": s.tracker.criteria,
        "baseline": s.tracker.baseline,
        "baseline_successful_rps": s.tracker.baseline.successful_rps,
        "baseline_client_p95_us": s.tracker.baseline.client_p95_us,
        "baseline_hit_rate": s.tracker.baseline.hit_rate,
        "recovery_started_ms": s.recovery_started_ms,
        "recovery_reference": if s.settings.scenario == Scenario::NodeOutage { "restart_acknowledged" } else { "regular_load_restored" },
        "regular_load_restored_ms": s.regular_load_restored_ms,
        "regular_rps": s.settings.regular_rps,
        "overload_rps": s.settings.overload_rps,
        "warmup_secs": s.settings.warmup_secs,
        "regular_work_secs": s.settings.regular_work_secs,
        "overload_secs": s.settings.overload_secs,
        "observe_secs": s.settings.observe_secs,
        "poll_interval_secs": s.settings.poll_interval_secs,
        "baseline_window_secs": s.settings.baseline_window_secs,
        "request_timeout_ms": s.settings.request_timeout_ms,
        "time_to_recovery_secs": s.tracker.time_to_recovery_secs(),
        "first_recovered_ms": s.tracker.first_recovered_ms,
        "first_degraded_ms": s.tracker.first_degraded_ms,
        "relapse_times_ms": s.tracker.relapse_times_ms,
        "assessments": s.tracker.assessments,
        "runner_health": runner_health(s.settings, s.measurements),
        "measurements": s.measurements,
    });
    if let Some(requested_ms) = s.cache_flush_ms {
        summary["cache_flush"] = json!({
            "requested_ms": requested_ms,
            "nodes": s.cache_flush_nodes.unwrap_or_default(),
        });
    }
    summary
}

/// Flush every complete round so errors or cancellation cannot discard the
/// client counters and latency measurements that the node-only CSV omits.
pub struct MeasurementJournal(BufWriter<std::fs::File>);

impl MeasurementJournal {
    pub fn new(path: &Path, strategy: &str, settings: &ExperimentSettings) -> Result<Self> {
        let mut log = Self(BufWriter::new(std::fs::File::create(path)?));
        log.append(&json!({
            "type": "run", "strategy": strategy, "settings": settings,
            "recovery_evaluation": "sustained_cluster_v6",
            "workload_model": "fixed_arrival_rate_v1",
            "cache_access": "look_aside_v1",
            "key_distribution": settings.key_distribution,
            "scrambled_zipf_components": settings.scrambled_zipf_components,
        }))?;
        Ok(log)
    }

    fn append(&mut self, value: &impl serde::Serialize) -> Result<()> {
        serde_json::to_writer(&mut self.0, value)?;
        self.0.write_all(b"\n")?;
        self.0.flush()?;
        Ok(())
    }

    pub fn write(&mut self, round: &MeasurementRound) -> Result<()> {
        self.append(&json!({ "type": "measurement", "measurement": round }))
    }
}

pub fn write_failed_summary(
    path: &Path,
    strategy: &str,
    settings: &ExperimentSettings,
    outage_events: &OutageEvents,
    measurements: &[MeasurementRound],
    error: &anyhow::Error,
) -> Result<()> {
    let summary = json!({
        "protocol": settings.scenario.protocol(),
        "scenario": settings.scenario,
        "strategy": strategy,
        "recovery_evaluation": "sustained_cluster_v6",
        "workload_model": "fixed_arrival_rate_v1",
        "cache_access": "look_aside_v1",
        "key_distribution": settings.key_distribution,
        "scrambled_zipf_components": settings.scrambled_zipf_components,
        "run_status": "aborted",
        "outcome": "inconclusive",
        "outcome_description": format!("Experiment aborted: {error:#}"),
        "error": format!("{error:#}"),
        "settings": settings,
        "recovery_criteria": settings.recovery,
        "outage_events": outage_events,
        "time_to_recovery_secs": null,
        "runner_health": runner_health(settings, measurements),
        "measurements": measurements,
    });
    std::fs::write(path, serde_json::to_string_pretty(&summary)?)?;
    Ok(())
}

/// Shell out to `charts/chart.mjs` to render this run's CSV. Best-effort:
/// a missing node install or chart tool is reported but does not fail the run.
pub fn generate_charts(strategy: &str, csv_path: &Path) {
    let charts_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent()) // workspace root
        .expect("workspace root")
        .join("charts");

    if !charts_dir.join("chart.mjs").exists() {
        println!("  ℹ charts/chart.mjs not found — skipping chart generation");
        return;
    }

    println!("\n📈 [{strategy}] Generating charts...");
    match std::process::Command::new("node")
        .arg(charts_dir.join("chart.mjs"))
        .arg("--csv")
        .arg(csv_path)
        .status()
    {
        Ok(s) if s.success() => {}
        Ok(s) => println!("  ⚠ chart tool exited with status {s}"),
        Err(e) => println!("  ⚠ could not run chart tool (is node installed?): {e}"),
    }
}
