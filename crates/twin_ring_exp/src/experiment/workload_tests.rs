use super::*;

#[test]
fn fault_key_offset_moves_each_generated_key_within_the_key_space() {
    let mut regular = KeyGenerator::with_fault_exponent(100_000, 1.2, 1.2);
    let mut fault = KeyGenerator::with_fault_exponent(100_000, 1.2, 1.2);
    let regular_key = regular.next(0, false);
    let fault_key = fault.next(50_000, true);

    let regular_id = regular_key
        .trim_start_matches("key")
        .parse::<u32>()
        .unwrap();
    let fault_id = fault_key.trim_start_matches("key").parse::<u32>().unwrap();
    assert_eq!(fault_id, (regular_id + 50_000) % 100_000);
}

#[test]
fn fault_distribution_can_be_broader_than_regular_distribution() {
    let mut regular = KeyGenerator::with_fault_exponent(100_000, 1.40, 0.01);
    let mut fault = KeyGenerator::with_fault_exponent(100_000, 1.40, 0.01);
    let regular_keys = (0..5_000)
        .map(|_| regular.next(0, false))
        .collect::<std::collections::BTreeSet<_>>();
    let fault_keys = (0..5_000)
        .map(|_| fault.next(0, true))
        .collect::<std::collections::BTreeSet<_>>();
    assert!(
        fault_keys.len() > regular_keys.len() * 3,
        "fault={} regular={}",
        fault_keys.len(),
        regular_keys.len()
    );
}

#[test]
fn ycsb_fnvhash64_matches_known_rank_scrambles() {
    for (value, expected) in [
        (0, 6_284_781_860_667_377_211),
        (1, 8_517_097_267_634_966_620),
        (2, 1_820_151_046_732_198_393),
        (42, 55_488_592_825_689_361),
        (10_000_000_000, 1_201_321_332_300_452_516),
    ] {
        assert_eq!(ycsb_fnvhash64(value), expected);
    }
}

#[test]
fn scrambled_zipf_mixture_is_reproducible_and_stays_in_the_key_space() {
    let mut first =
        KeyGenerator::with_distribution(100_000, 1.40, 0.01, KeyDistribution::ScrambledZipf, 10);
    let mut second =
        KeyGenerator::with_distribution(100_000, 1.40, 0.01, KeyDistribution::ScrambledZipf, 10);

    for _ in 0..10_000 {
        let first_key = first.next(50_000, true);
        let second_key = second.next(50_000, true);
        assert_eq!(first_key, second_key);
        let id = first_key.trim_start_matches("key").parse::<u32>().unwrap();
        assert!(id < 100_000);
    }
}

#[test]
fn scrambled_components_split_the_hottest_rank_across_multiple_keys() {
    let keys = (0..10)
        .map(|component| scramble_rank(0, scramble_component_salt(component), 100_000))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(keys.len(), 10);
}

#[test]
fn default_scrambled_component_heads_span_all_primary_owners() {
    let ring = DualRing::new(vec![0, 1, 2]).unwrap();
    let mut per_primary = [0usize; 3];
    for component in 0..10 {
        let key = format!(
            "key{}",
            scramble_rank(0, scramble_component_salt(component), 100_000)
        );
        per_primary[ring.placement_for(&key).primary] += 1;
    }
    assert!(
        per_primary.iter().all(|count| *count > 0),
        "default component-head ownership: {per_primary:?}"
    );
}

#[test]
fn fast_http_errors_do_not_inflate_successful_throughput_or_lower_success_latency() {
    let stats = WorkloadStats::new(3);
    for _ in 0..100 {
        stats.record(0, RequestOutcome::HttpError, Duration::from_micros(1));
    }
    stats.record(0, RequestOutcome::Success, Duration::from_millis(20));
    stats.record(
        1,
        RequestOutcome::TransportError,
        Duration::from_millis(500),
    );
    let sample = stats.snapshot_and_reset();
    assert_eq!(sample.total.successful, 1);
    assert_eq!(sample.total.http_errors, 100);
    assert_eq!(sample.total.transport_errors, 1);
    assert!(sample.total.success_latency_p95_us.unwrap() >= 20_000);
    assert!(sample.total.completed_latency_p95_us.unwrap() < 2_000);
    assert!(sample.total.error_rate().unwrap() > 0.99);
    assert_eq!(sample.by_primary[2].success_latency_p95_us, None);
}

#[test]
fn failed_reads_are_visible_in_completed_latency() {
    let stats = WorkloadStats::new(1);
    stats.record(0, RequestOutcome::Success, Duration::from_millis(1));
    for _ in 0..20 {
        stats.record(
            0,
            RequestOutcome::TransportError,
            Duration::from_millis(500),
        );
    }
    let sample = stats.snapshot_and_reset();
    assert!(sample.total.success_latency_p95_us.unwrap() < 2_000);
    assert!(sample.total.completed_latency_p95_us.unwrap() >= 499_000);
}

#[test]
fn snapshots_reset_window_counters_but_preserve_the_warmup_success_check() {
    let stats = WorkloadStats::new(3);
    stats.record(0, RequestOutcome::Success, Duration::from_millis(1));
    assert_eq!(stats.snapshot_and_reset().total.successful, 1);
    let empty = stats.snapshot_and_reset();
    assert_eq!(empty.total.completed(), 0);
    assert_eq!(empty.total.error_rate(), None);
    assert_eq!(empty.total.success_latency_p95_us, None);
    assert_eq!(empty.total.completed_latency_p95_us, None);
    assert!(stats.any_success());
}

#[test]
fn an_error_only_warmup_is_not_successful() {
    let stats = WorkloadStats::new(3);
    stats.record(0, RequestOutcome::HttpError, Duration::from_millis(1));
    assert!(!stats.any_success());
    assert_eq!(stats.failed(), 1);
}

#[test]
fn a_slow_overload_read_marks_every_window_until_it_finishes() {
    let stats = WorkloadStats::new(3);
    stats.begin_phase(); // overload
    let slow = stats.begin_read(0);
    stats.begin_phase(); // observation
    for _ in 0..3 {
        let regular = stats.begin_read(1);
        regular.finish(RequestOutcome::Success, Duration::from_millis(2));
        let window = stats.snapshot_and_reset();
        assert_eq!(window.total.successful, 1);
        assert_eq!(window.prior_phase_in_flight, 1);
        assert_eq!(window.prior_phase_finished, 0);
    }
    slow.finish(RequestOutcome::Success, Duration::from_secs(20));
    let completion_window = stats.snapshot_and_reset();
    assert_eq!(completion_window.total.successful, 1);
    assert_eq!(completion_window.prior_phase_in_flight, 0);
    assert_eq!(completion_window.prior_phase_finished, 1);
    let clean_window = stats.snapshot_and_reset();
    assert_eq!(clean_window.prior_phase_in_flight, 0);
    assert_eq!(clean_window.prior_phase_finished, 0);
}

#[test]
fn unfinished_reads_in_the_current_phase_do_not_block_recovery() {
    let stats = WorkloadStats::new(3);
    stats.begin_phase();
    let read = stats.begin_read(0);
    let window = stats.snapshot_and_reset();
    assert_eq!(window.prior_phase_in_flight, 0);
    assert_eq!(window.prior_phase_finished, 0);
    drop(read);
    assert!(stats.phase.lock().unwrap().in_flight.is_empty());
}

#[test]
fn cancellation_retires_old_reads_without_creating_a_success() {
    let stats = WorkloadStats::new(3);
    let read = stats.begin_read(0);
    stats.begin_phase();
    stats.begin_phase(); // a request can outlive more than one phase
    drop(read);
    let window = stats.snapshot_and_reset();
    assert_eq!(window.total.completed(), 0);
    assert_eq!(window.prior_phase_in_flight, 0);
    assert_eq!(window.prior_phase_finished, 1);
    assert_eq!(stats.snapshot_and_reset().prior_phase_finished, 0);
}

// ── Look-aside read flow ──────────────────────────────────────────────────────
//
// A scripted fake stands in for the cache nodes and Cassandra, so each test
// can check which steps ran and what was recorded, without a network.

struct FakePath {
    l1: Mutex<std::collections::VecDeque<Result<L1Reply, RequestFailure>>>,
    backup: Result<BackupReply, RequestFailure>,
    db: DbRead,
    /// False: the database read is reported as never sent (busy).
    db_sent: bool,
    calls: Mutex<Vec<String>>,
}

impl FakePath {
    fn new(l1: Vec<Result<L1Reply, RequestFailure>>) -> Self {
        Self {
            l1: Mutex::new(l1.into()),
            backup: Ok(BackupReply::Miss),
            db: DbRead::Found("value".into()),
            db_sent: true,
            calls: Mutex::new(Vec::new()),
        }
    }

    fn with_backup(mut self, backup: Result<BackupReply, RequestFailure>) -> Self {
        self.backup = backup;
        self
    }

    fn with_db(mut self, db: DbRead) -> Self {
        self.db = db;
        self
    }

    fn with_unsent_db(mut self) -> Self {
        self.db = DbRead::Error;
        self.db_sent = false;
        self
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn call(&self, name: impl Into<String>) {
        self.calls.lock().unwrap().push(name.into());
    }
}

impl ReadPath for FakePath {
    async fn get_l1(&self) -> Result<L1Reply, RequestFailure> {
        self.call("l1");
        self.l1
            .lock()
            .unwrap()
            .pop_front()
            .expect("the test scripted every L1 reply")
    }

    async fn get_backup(&self) -> Result<BackupReply, RequestFailure> {
        self.call("backup");
        self.backup
    }

    async fn read_db(&self) -> (DbRead, Option<Duration>) {
        self.call("db");
        (self.db.clone(), self.db_sent.then(|| Duration::from_millis(3)))
    }

    async fn fill(&self, value: String, token: Option<u64>) -> FillResult {
        self.call(format!("fill:{value}:{token:?}"));
        FillResult::Installed
    }

    async fn abandon(&self, token: u64) {
        self.call(format!("abandon:{token}"));
    }
}

const WAIT: Duration = Duration::from_millis(10);

fn far_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_secs(5)
}

fn policy(has_backup: bool) -> ReadPolicy {
    ReadPolicy {
        has_backup,
        uses_leases: false,
        cache_timeout_as_miss: false,
        lease_wait: WAIT,
    }
}

async fn read(path: &FakePath, has_backup: bool) -> ReadReport {
    look_aside_read(path, policy(has_backup), far_deadline()).await
}

#[tokio::test]
async fn an_l1_hit_needs_no_database_read() {
    let path = FakePath::new(vec![Ok(L1Reply::Hit)]);
    let report = read(&path, true).await;

    assert_eq!(report.outcome, RequestOutcome::Success);
    assert!(report.l1_hit);
    assert_eq!(report.db, None);
    assert_eq!(path.calls(), ["l1"]);
}

#[tokio::test]
async fn an_l1_miss_reads_the_database_then_writes_the_value_back_to_l1() {
    let path = FakePath::new(vec![Ok(L1Reply::Miss(None))]);
    let report = read(&path, true).await;

    assert_eq!(report.outcome, RequestOutcome::Success);
    assert_eq!(path.calls(), ["l1", "db"]);
    let db = report.db.unwrap();
    assert_eq!((db.reason, db.found), (DbReason::L1Miss, Some(true)));
    // The write-back is handed to the caller, so read latency excludes it.
    assert_eq!(report.pending_fill, Some(("value".into(), None)));
}

#[tokio::test]
async fn the_lease_holder_writes_back_with_its_token() {
    let path = FakePath::new(vec![Ok(L1Reply::Miss(Some(7)))]);
    let report = read(&path, false).await;

    assert_eq!(report.pending_fill, Some(("value".into(), Some(7))));
}

#[tokio::test(start_paused = true)]
async fn a_waiting_client_rechecks_the_cache_instead_of_reading_the_database() {
    let path = FakePath::new(vec![
        Ok(L1Reply::LeaseHeld),
        Ok(L1Reply::LeaseHeld),
        Ok(L1Reply::Hit),
    ]);
    let started = tokio::time::Instant::now();
    let report = read(&path, false).await;

    assert_eq!(report.outcome, RequestOutcome::Success);
    assert_eq!(report.lease_waits, 2);
    assert_eq!(report.db, None);
    assert_eq!(path.calls(), ["l1", "l1", "l1"]);
    assert_eq!(started.elapsed(), 2 * WAIT);
}

#[tokio::test(start_paused = true)]
async fn waiting_on_a_lease_gives_up_at_the_deadline_without_reading_the_database() {
    let path = FakePath::new(vec![Ok(L1Reply::LeaseHeld); 10]);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(25);
    let report = look_aside_read(&path, policy(false), deadline).await;

    assert_eq!(report.outcome, RequestOutcome::LeaseWaitTimeout);
    assert_eq!(report.lease_waits, 2);
    assert_eq!(report.db, None);
    assert!(!path.calls().contains(&"db".to_string()));
}

#[tokio::test]
async fn a_failed_database_read_releases_the_lease_and_caches_nothing() {
    let path = FakePath::new(vec![Ok(L1Reply::Miss(Some(4)))]).with_db(DbRead::Error);
    let report = read(&path, false).await;

    assert_eq!(report.outcome, RequestOutcome::DatabaseError);
    assert_eq!(report.db.unwrap().found, None);
    assert_eq!(report.pending_fill, None);
    assert_eq!(path.calls(), ["l1", "db", "abandon:4"]);
}

#[tokio::test]
async fn a_key_missing_from_the_database_is_a_failed_read() {
    let path = FakePath::new(vec![Ok(L1Reply::Miss(None))]).with_db(DbRead::NotFound);
    let report = read(&path, false).await;

    assert_eq!(report.outcome, RequestOutcome::NotFound);
    assert_eq!(report.db.unwrap().found, Some(false));
    assert_eq!(report.pending_fill, None);
}

#[tokio::test]
async fn an_unreachable_l1_is_served_by_the_backup_replica() {
    let path =
        FakePath::new(vec![Err(RequestFailure::Connection)]).with_backup(Ok(BackupReply::Hit));
    let report = read(&path, true).await;

    assert_eq!(report.outcome, RequestOutcome::Success);
    assert_eq!(report.backup, Some(true));
    assert_eq!(report.db, None);
    assert_eq!(path.calls(), ["l1", "backup"]);
}

#[tokio::test]
async fn a_backup_miss_reads_the_database_and_caches_the_value_nowhere() {
    let path = FakePath::new(vec![Err(RequestFailure::Connection)]);
    let report = read(&path, true).await;

    assert_eq!(report.outcome, RequestOutcome::Success);
    assert_eq!(report.backup, Some(false));
    assert_eq!(report.db.unwrap().reason, DbReason::Failover);
    assert_eq!(report.pending_fill, None);
    assert_eq!(path.calls(), ["l1", "backup", "db"]);
}

#[tokio::test]
async fn an_unreachable_backup_still_reaches_the_database() {
    let path = FakePath::new(vec![Err(RequestFailure::Connection)])
        .with_backup(Err(RequestFailure::Connection));
    let report = read(&path, true).await;

    assert_eq!(report.outcome, RequestOutcome::Success);
    assert_eq!(report.backup, Some(false));
    assert_eq!(path.calls(), ["l1", "backup", "db"]);
}

#[tokio::test]
async fn strategies_without_replicas_go_straight_to_the_database() {
    let path = FakePath::new(vec![Err(RequestFailure::Connection)]);
    let report = read(&path, false).await;

    assert_eq!(report.backup, None);
    assert_eq!(report.db.unwrap().reason, DbReason::Failover);
    assert_eq!(report.pending_fill, None);
    assert_eq!(path.calls(), ["l1", "db"]);
}

#[tokio::test]
async fn fail_open_treats_a_cache_timeout_as_a_miss_and_writes_back() {
    let path = FakePath::new(vec![Err(RequestFailure::Timeout)]);
    let open = ReadPolicy {
        cache_timeout_as_miss: true,
        ..policy(true)
    };
    let report = look_aside_read(&path, open, far_deadline()).await;

    assert_eq!(report.outcome, RequestOutcome::Success);
    assert!(report.cache_timeout);
    assert_eq!(report.db.unwrap().reason, DbReason::L1Miss);
    // The struggling node still receives the write-back: the extra cache
    // work a cold cache causes.
    assert_eq!(report.pending_fill, Some(("value".into(), None)));
    // A timeout is not an outage: the backup is not asked.
    assert_eq!(path.calls(), ["l1", "db"]);
}

#[tokio::test]
async fn fail_open_with_leases_reads_the_database_but_never_fills_without_a_lease() {
    let path = FakePath::new(vec![Err(RequestFailure::Timeout)]);
    let open = ReadPolicy {
        cache_timeout_as_miss: true,
        uses_leases: true,
        ..policy(false)
    };
    let report = look_aside_read(&path, open, far_deadline()).await;

    assert_eq!(report.outcome, RequestOutcome::Success);
    assert!(report.cache_timeout);
    assert_eq!(report.pending_fill, None);
    assert_eq!(path.calls(), ["l1", "db"]);
}

#[tokio::test]
async fn fail_open_treats_a_timed_out_backup_as_a_backup_miss() {
    let path = FakePath::new(vec![Err(RequestFailure::Connection)])
        .with_backup(Err(RequestFailure::Timeout));
    let open = ReadPolicy {
        cache_timeout_as_miss: true,
        ..policy(true)
    };
    let report = look_aside_read(&path, open, far_deadline()).await;

    assert_eq!(report.outcome, RequestOutcome::Success);
    assert!(report.cache_timeout);
    assert_eq!(report.backup, Some(false));
    assert_eq!(report.db.unwrap().reason, DbReason::Failover);
    assert_eq!(report.pending_fill, None);
}

#[tokio::test]
async fn an_l1_timeout_or_bad_status_never_fails_over() {
    for (reply, outcome) in [
        (Err(RequestFailure::Timeout), RequestOutcome::TransportError),
        (Err(RequestFailure::Other), RequestOutcome::TransportError),
        (Ok(L1Reply::Status(503)), RequestOutcome::HttpError),
    ] {
        let path = FakePath::new(vec![reply]).with_backup(Ok(BackupReply::Hit));
        let report = read(&path, true).await;
        assert_eq!(report.outcome, outcome);
        assert_eq!(path.calls(), ["l1"]);
    }
}

// ── What each read records ───────────────────────────────────────────────────

#[tokio::test]
async fn every_path_is_recorded_once_under_the_keys_primary() {
    let stats = WorkloadStats::new(3);
    let scripts = [
        FakePath::new(vec![Ok(L1Reply::Hit)]),
        FakePath::new(vec![Ok(L1Reply::Miss(None))]),
        FakePath::new(vec![Err(RequestFailure::Connection)]).with_backup(Ok(BackupReply::Hit)),
        FakePath::new(vec![Err(RequestFailure::Connection)]),
        FakePath::new(vec![Ok(L1Reply::Miss(None))]).with_db(DbRead::Error),
    ];
    for path in &scripts {
        let mut report = read(path, true).await;
        let pending = report.pending_fill.take();
        stats.record_report(1, &report, Duration::from_millis(5));
        if pending.is_some() {
            stats.record_fill(1, FillResult::Installed);
        }
    }
    let sample = stats.snapshot_and_reset();
    let node = &sample.by_primary[1];

    assert_eq!(node.completed(), 5);
    assert_eq!((node.successful, node.failed()), (4, 1));
    assert_eq!(node.db_failed_reads, 1);
    assert_eq!(
        (node.l1_hits, node.backup_hits, node.backup_misses),
        (1, 1, 1)
    );
    // Three database reads: two after an L1 miss, one during failover.
    assert_eq!((node.db_after_l1_miss, node.db_after_failover), (2, 1));
    assert_eq!((node.db_hits, node.db_errors, node.db_calls()), (2, 1, 3));
    assert!(node.db_p99_us.unwrap() >= 3_000);
    // Only the successful L1-miss read writes back; failover reads never do.
    assert_eq!(node.fills_installed, 1);
    assert_eq!(node.cache_timeouts, 0);
    // Nothing leaks into the other partitions, and totals add up.
    assert_eq!(sample.by_primary[0].completed(), 0);
    assert_eq!(sample.total.db_calls(), 3);
    assert_eq!(sample.total.failed(), 1);
}

#[tokio::test]
async fn running_database_reads_are_visible_until_they_finish() {
    let stats = WorkloadStats::new(1);
    let guard = stats.begin_db_call();
    let sample = stats.snapshot_and_reset();
    assert_eq!(sample.active_db_calls, 1);
    assert!(sample.oldest_db_call_age_us.is_some());

    drop(guard);
    let sample = stats.snapshot_and_reset();
    assert_eq!(sample.active_db_calls, 0);
    assert_eq!(sample.oldest_db_call_age_us, None);
}

#[test]
fn wall_clock_pacing_preserves_the_requested_rate() {
    let mut pacer = ArrivalPacer::default();
    let arrivals: usize = (0..1000)
        .map(|_| pacer.arrivals(9_500, Duration::from_millis(1)))
        .sum();
    assert_eq!(arrivals, 9_500);
}

#[test]
fn a_rate_change_does_not_carry_fractional_credit_into_the_next_phase() {
    let mut pacer = ArrivalPacer::default();
    assert_eq!(pacer.arrivals(150, Duration::from_millis(1)), 0);
    assert_eq!(pacer.arrivals(1_000, Duration::from_millis(1)), 1);
}

#[test]
fn admitted_and_shed_demand_are_distinct_from_completions() {
    let stats = WorkloadStats::new(3);
    let read = stats.begin_admitted_read(0);
    stats.record_shed(0);
    let offered = stats.snapshot_and_reset();
    assert_eq!(offered.total.offered, 2);
    assert_eq!(offered.total.admitted, 1);
    assert_eq!(offered.total.shed, 1);
    assert_eq!(offered.total.completed(), 0);
    assert_eq!(offered.in_flight, 1);

    read.finish(RequestOutcome::Success, Duration::from_millis(10));
    let completed = stats.snapshot_and_reset();
    assert_eq!(completed.total.offered, 0);
    assert_eq!(completed.total.successful, 1);
    assert_eq!(completed.in_flight, 0);
}

#[test]
fn outage_primary_targeting_preserves_the_workload_and_selects_the_lost_owner() {
    let ring = DualRing::new(vec![0, 1, 2]).unwrap();
    let mut keys = KeyGenerator::with_fault_exponent(100_000, 1.40, 0.01);
    for _ in 0..100 {
        let key = keys.next_for_primary(&ring, 1, 50_000, true);
        assert_eq!(ring.placement_for(&key).primary, 1);
    }
}

#[test]
fn runner_lag_limits_scale_with_the_cache_timeout() {
    let vm = RunnerLagLimits::for_cache_timeout(Duration::from_millis(10));
    assert_eq!((vm.start_delay_p99_us, vm.tick_late_us), (1_000, 10_000));
    let local = RunnerLagLimits::for_cache_timeout(Duration::from_millis(50));
    assert_eq!((local.start_delay_p99_us, local.tick_late_us), (5_000, 50_000));
}

#[test]
fn a_window_is_runner_limited_when_reads_start_late_or_the_scheduler_stalls() {
    let limits = RunnerLagLimits::for_cache_timeout(Duration::from_millis(10));
    let mut healthy = RunnerWindow {
        start_delay_p99_us: Some(1_000),
        tick_late_max_us: 10_000,
        ..Default::default()
    };
    healthy.evaluate(limits);
    assert!(!healthy.limited, "exactly at the limits is still healthy");

    let mut late_starts = RunnerWindow {
        start_delay_p99_us: Some(1_001),
        ..Default::default()
    };
    late_starts.evaluate(limits);
    assert!(late_starts.limited);

    let mut stalled = RunnerWindow {
        start_delay_p99_us: Some(50),
        tick_late_max_us: 10_001,
        ..Default::default()
    };
    stalled.evaluate(limits);
    assert!(stalled.limited);

    let mut idle = RunnerWindow::default();
    idle.evaluate(limits);
    assert!(!idle.limited, "a window with no reads is not runner-limited");
}

#[test]
fn runner_delays_are_reported_once_per_window_and_then_reset() {
    let stats = WorkloadStats::new(1);
    for micros in [100, 200, 30_000] {
        stats.record_start_delay(Duration::from_micros(micros));
    }
    stats.record_tick_late(Duration::from_micros(400));
    stats.record_tick_late(Duration::from_micros(15_000));
    stats.record_tick_late(Duration::from_micros(300));
    stats.db_client_timeouts.fetch_add(2, Ordering::Relaxed);

    let window = stats.snapshot_and_reset().runner;
    assert!(window.start_delay_p99_us.unwrap() >= 29_000);
    assert!(window.start_delay_max_us.unwrap() >= 29_000);
    assert_eq!(window.tick_late_max_us, 15_000);
    assert_eq!(window.db_client_timeouts, 2);
    assert!(window.limited);

    let next = stats.snapshot_and_reset().runner;
    assert_eq!(next.start_delay_p99_us, None);
    assert_eq!(next.tick_late_max_us, 0);
    assert_eq!(next.db_client_timeouts, 0);
    assert!(!next.limited);
}

#[test]
fn intended_time_latency_includes_the_runners_own_delay() {
    let stats = WorkloadStats::new(1);
    let read = stats.begin_admitted_read(0);
    // 2 ms of work that started 8 ms late.
    read.finish_report_timed(
        &ReadReport::new(RequestOutcome::Success),
        Duration::from_millis(2),
        Duration::from_millis(10),
    );
    let total = stats.snapshot_and_reset().total;
    let measured = total.success_latency_p95_us.unwrap();
    let intended = total.success_latency_intended_p95_us.unwrap();
    assert!((1_990..=2_010).contains(&measured), "{measured}");
    assert!((9_990..=10_010).contains(&intended), "{intended}");
}

#[test]
fn resident_memory_is_read_from_proc_status() {
    let status = "Name:\texp\nVmPeak:\t  900000 kB\nVmRSS:\t  412345 kB\nThreads:\t9\n";
    assert_eq!(parse_vm_rss_bytes(status), Some(412_345 * 1024));
    assert_eq!(parse_vm_rss_bytes("Name:\texp\n"), None);
}

#[test]
fn l1_attempts_are_counted_per_node_by_how_they_ended() {
    let stats = WorkloadStats::new(3);
    stats.record_l1_attempt(1, L1Attempt::Answered, Duration::from_micros(400));
    stats.record_l1_attempt(
        1,
        L1Attempt::Failed(RequestFailure::Connection),
        Duration::from_millis(5),
    );
    stats.record_l1_attempt(
        1,
        L1Attempt::Failed(RequestFailure::Connection),
        Duration::from_millis(400),
    );
    stats.record_l1_attempt(1, L1Attempt::Failed(RequestFailure::Timeout), Duration::from_millis(10));
    stats.record_l1_attempt(0, L1Attempt::Failed(RequestFailure::Other), Duration::from_millis(1));

    let sample = stats.snapshot_and_reset();
    let node = &sample.by_primary[1];
    assert_eq!(node.l1_attempts, 4);
    assert_eq!((node.l1_connect_errors, node.l1_timeouts, node.l1_other_errors), (2, 1, 0));
    assert!((395..=405).contains(&node.l1_answered_p99_us.unwrap()));
    // A connect error that took 400 ms waited inside the runner, not on the network.
    assert!(node.l1_connect_error_p99_us.unwrap() >= 399_000);
    assert_eq!(sample.by_primary[0].l1_other_errors, 1);
    assert_eq!(sample.total.l1_attempts, 5);
}

#[test]
fn a_database_read_fetches_the_configured_rows_and_joins_them() {
    let single = DbQuery { rows_per_read: 0 };
    assert_eq!(single.cql(), "SELECT value FROM kvstore.kv WHERE key = ? LIMIT ?");
    assert_eq!(single.limit(), 1);
    let wide = DbQuery { rows_per_read: 20 };
    assert_eq!(wide.cql(), "SELECT value FROM kvstore.kv_rows WHERE key = ? LIMIT ?");
    assert_eq!(wide.limit(), 20);

    assert_eq!(joined_value(Vec::<String>::new()), None);
    assert_eq!(joined_value(vec!["ab".to_string()]), Some("ab".to_string()));
    assert_eq!(
        joined_value(vec!["ab".to_string(), "cd".to_string(), "e".to_string()]),
        Some("abcde".to_string())
    );
}

#[tokio::test(start_paused = true)]
async fn an_abandoned_request_keeps_its_slot_until_it_finishes() {
    let slots = Arc::new(Semaphore::new(1));
    let timeout = Duration::from_millis(120);

    // A request that answers after 500 ms: the caller gives up at 120 ms.
    let slow = bounded_request(&slots, timeout, async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        "late"
    })
    .await;
    assert_eq!(slow, Bounded::TimedOut);
    // Its slot is still taken: the next request is not sent.
    assert_eq!(slots.available_permits(), 0);
    assert_eq!(bounded_request(&slots, timeout, async { "x" }).await, Bounded::Busy);

    // Once the abandoned request finishes, the slot is free again.
    tokio::time::sleep(Duration::from_millis(400)).await;
    tokio::task::yield_now().await;
    assert_eq!(slots.available_permits(), 1);
    assert_eq!(
        bounded_request(&slots, timeout, async { "fast" }).await,
        Bounded::Answered("fast")
    );
    tokio::task::yield_now().await;
    assert_eq!(slots.available_permits(), 1);
}

#[tokio::test]
async fn a_read_never_sent_to_the_database_fails_but_adds_no_db_latency() {
    let stats = WorkloadStats::new(1);
    for path in [
        FakePath::new(vec![Ok(L1Reply::Miss(None))]).with_db(DbRead::Error),
        FakePath::new(vec![Ok(L1Reply::Miss(None))]).with_unsent_db(),
        FakePath::new(vec![Ok(L1Reply::Miss(None))]).with_unsent_db(),
    ] {
        let report = read(&path, false).await;
        stats.record_report(0, &report, Duration::from_millis(5));
    }
    let node = &stats.snapshot_and_reset().by_primary[0];
    // All three are failed database reads...
    assert_eq!((node.db_after_l1_miss, node.db_errors), (3, 3));
    // ...but only the one that reached the database has a latency: 3 ms.
    assert_eq!(node.db_p50_us.map(|us| us / 1000), Some(3));
    assert_eq!(node.db_p99_us.map(|us| us / 1000), Some(3));
}
