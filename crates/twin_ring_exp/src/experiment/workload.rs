//! Arrival-rate-controlled Zipfian load generator.
//!
//! The default uses thirty overlapping cohorts; an explicit scrambled mode
//! spreads a Zipf head across independently scrambled key mappings. A
//! wall-clock pacer offers requests independently of response time, so latency
//! cannot silently reduce demand. A bounded in-flight pool prevents runaway
//! memory and records rejected demand as shed load.

use hdrhistogram::Histogram;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use rand_distr::{Distribution, Zipf};
use reqwest::Client;
use scylla::execution_profile::ExecutionProfile;
use scylla::prepared_statement::PreparedStatement;
use scylla::transport::errors::QueryError;
use scylla::{Session, SessionBuilder};
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};
use twin_ring_core::DualRing;

use super::settings::KeyDistribution;

const NUM_COHORTS: usize = 30;
const COHORT_OVERLAP: u32 = 5;
/// Odd 64-bit step used to give each scrambled component a distinct
/// deterministic permutation of the rank space.
const SCRAMBLE_SALT_STEP: u64 = 0x9e37_79b9_7f4a_7c15;
/// Constants used by YCSB's 64-bit FNV helper. The implementation below keeps
/// its eight-byte, signed-long behavior so component zero matches YCSB's rank
/// mixing before reducing into TwinRing's configured key space.
const YCSB_FNV_OFFSET_BASIS_64: i64 = 0xcbf2_9ce4_8422_2325u64 as i64;
const YCSB_FNV_PRIME_64: i64 = 1_099_511_628_211;
const SCHEDULER_TICK: Duration = Duration::from_millis(1);
/// Completed reads at or above this duration are counted as slow. The count is
/// descriptive telemetry; recovery still uses goodput, errors, and p95 bounds.
const SLOW_REQUEST_US: u64 = 100_000;

pub type SharedRing = Arc<RwLock<Arc<DualRing>>>;

pub fn shared_ring(ring: DualRing) -> SharedRing {
    Arc::new(RwLock::new(Arc::new(ring)))
}

pub fn replace_ring(shared: &SharedRing, ring: DualRing) {
    *shared.write().unwrap() = Arc::new(ring);
}

/// How one logical read ended, from the client's point of view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestOutcome {
    /// The client got the value (from L1, a backup replica, or the database).
    Success,
    /// A cache node answered with an unexpected status.
    HttpError,
    /// A cache request timed out or failed without failover.
    TransportError,
    /// The client's own database read failed or timed out.
    DatabaseError,
    /// The database answered, but the key does not exist (all keys are preloaded).
    NotFound,
    /// Another client held the key's fill lease for the whole request deadline.
    LeaseWaitTimeout,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum RequestFailure {
    Timeout,
    Connection,
    Other,
}

/// A failure to *connect* means the node is down or unreachable, whether it
/// refused the connection or the attempt timed out with no reply: crashed
/// machines usually go silent, and some networks drop refusals. Only a
/// timeout on an established connection means the node is alive but slow.
/// Connect is checked first because a connect timeout is reported as both.
fn classify_request_error(error: &reqwest::Error) -> RequestFailure {
    if error.is_connect() {
        RequestFailure::Connection
    } else if error.is_timeout() {
        RequestFailure::Timeout
    } else {
        RequestFailure::Other
    }
}

/// Header carrying a leased/combined fill lease between node and client.
const LEASE_HEADER: &str = "x-lease-token";

/// A cache node's answer to `GET /get/{key}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum L1Reply {
    Hit,
    /// Read the database. `Some(token)`: this client holds the fill lease.
    Miss(Option<u64>),
    /// Another client is filling this key; wait and ask again.
    LeaseHeld,
    Status(u16),
}

/// A designated backup's answer to `GET /backup/{key}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BackupReply {
    Hit,
    Miss,
    Status(u16),
}

/// The client's database read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum DbRead {
    Found(String),
    NotFound,
    Error,
}

/// What happened to the value the client sent back to its L1 node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FillResult {
    Installed,
    /// The node refused it: the client's fill lease had expired or been replaced.
    Rejected,
    Failed,
}

/// Why the client read the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DbReason {
    /// L1 answered "miss"; the value is written back to L1 afterwards.
    L1Miss,
    /// L1 was unreachable and no backup replica served the key; the value is
    /// not cached anywhere.
    Failover,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DbAttempt {
    pub reason: DbReason,
    pub found: Option<bool>,
    /// `None` when the read was never sent to the database.
    pub latency: Option<Duration>,
}

/// Everything measured about one logical read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ReadReport {
    pub outcome: RequestOutcome,
    pub l1_hit: bool,
    /// `Some(true)`: served by a backup replica. `Some(false)`: the backup
    /// had no copy or could not be reached. `None`: no backup was asked.
    pub backup: Option<bool>,
    pub db: Option<DbAttempt>,
    /// How many times the client waited because another client held the lease.
    pub lease_waits: u64,
    /// A cache (L1 or backup) did not answer in time and was treated as a miss.
    pub cache_timeout: bool,
    /// Value to write back to L1 after the read is recorded, with its lease token.
    pub pending_fill: Option<(String, Option<u64>)>,
}

impl ReadReport {
    fn new(outcome: RequestOutcome) -> Self {
        Self {
            outcome,
            l1_hit: false,
            backup: None,
            db: None,
            lease_waits: 0,
            cache_timeout: false,
            pending_fill: None,
        }
    }
}

/// The steps of one look-aside read. Production uses HTTP and Cassandra;
/// tests substitute a scripted fake to check every path and its metrics.
pub(super) trait ReadPath {
    async fn get_l1(&self) -> Result<L1Reply, RequestFailure>;
    async fn get_backup(&self) -> Result<BackupReply, RequestFailure>;
    /// The read's result, and how long it took at the database: `None`
    /// when it was never sent (the outstanding-request limit was full), so
    /// it does not count as database latency.
    async fn read_db(&self) -> (DbRead, Option<Duration>);
    async fn fill(&self, value: String, token: Option<u64>) -> FillResult;
    async fn abandon(&self, token: u64);
}

/// One look-aside read.
///
/// 1. Ask the key's L1 node. A hit ends the read.
/// 2. Leased/combined: if another client holds the fill lease, wait
///    `lease_wait` and ask again (no database read) until `deadline`.
/// 3. On a miss, read the database; the value is then written back to L1
///    (with the lease token when there is one). A failed read releases the lease.
/// 4. Only when L1 is unreachable (connection error): strategies with
///    replicas ask the key's backup. A backup hit ends the read.
/// 5. Otherwise read the database and do not cache the value anywhere.
///
/// A timeout or unexpected status never fails over, as before: the node is
/// alive, so another server must not hide its slowness.
pub(super) async fn look_aside_read<P: ReadPath>(
    path: &P,
    policy: ReadPolicy,
    deadline: tokio::time::Instant,
) -> ReadReport {
    let ReadPolicy {
        has_backup: _,
        uses_leases,
        cache_timeout_as_miss,
        lease_wait,
    } = policy;
    let mut lease_waits = 0;
    loop {
        let reply = path.get_l1().await;
        let mut report = ReadReport::new(RequestOutcome::Success);
        report.lease_waits = lease_waits;
        match reply {
            Ok(L1Reply::Hit) => {
                report.l1_hit = true;
                return report;
            }
            Ok(L1Reply::LeaseHeld) => {
                if tokio::time::Instant::now() + lease_wait > deadline {
                    report.outcome = RequestOutcome::LeaseWaitTimeout;
                    return report;
                }
                lease_waits += 1;
                tokio::time::sleep(lease_wait).await;
            }
            Ok(L1Reply::Miss(token)) => {
                let (value, latency) = path.read_db().await;
                report.db = Some(db_attempt(DbReason::L1Miss, &value, latency));
                match value {
                    DbRead::Found(value) => report.pending_fill = Some((value, token)),
                    failed => {
                        if let Some(token) = token {
                            path.abandon(token).await;
                        }
                        report.outcome = failed_outcome(&failed);
                    }
                }
                return report;
            }
            Ok(L1Reply::Status(_)) => {
                report.outcome = RequestOutcome::HttpError;
                return report;
            }
            Err(RequestFailure::Connection) => return failover(path, policy, report).await,
            Err(RequestFailure::Timeout) if cache_timeout_as_miss => {
                // Fail open: an overloaded cache is treated as a miss. The
                // client reads the database and still tries to write the value
                // back, so a struggling cache node also receives the fill. A
                // leased/combined client got no lease, so it must not fill.
                report.cache_timeout = true;
                let (value, latency) = path.read_db().await;
                report.db = Some(db_attempt(DbReason::L1Miss, &value, latency));
                match value {
                    DbRead::Found(value) if !uses_leases => {
                        report.pending_fill = Some((value, None))
                    }
                    DbRead::Found(_) => {}
                    failed => report.outcome = failed_outcome(&failed),
                }
                return report;
            }
            Err(_) => {
                report.outcome = RequestOutcome::TransportError;
                return report;
            }
        }
    }
}

/// How a strategy's reads behave, fixed for the whole run.
#[derive(Debug, Clone, Copy)]
pub(super) struct ReadPolicy {
    /// Dual-ring and combined keep level-2 replicas; only they ask a backup.
    pub has_backup: bool,
    /// Leased and combined fill the cache only with a lease token.
    pub uses_leases: bool,
    /// Treat a cache that does not answer in time as a miss and read the
    /// database (fail open), instead of failing the read.
    pub cache_timeout_as_miss: bool,
    /// Pause before re-checking the cache while another client holds the lease.
    pub lease_wait: Duration,
}

/// L1 is unreachable: try the backup replica if the strategy has one, then
/// the database. Nothing is cached on this path.
async fn failover<P: ReadPath>(path: &P, policy: ReadPolicy, mut report: ReadReport) -> ReadReport {
    if policy.has_backup {
        match path.get_backup().await {
            Ok(BackupReply::Hit) => {
                report.backup = Some(true);
                return report;
            }
            Ok(BackupReply::Miss) | Err(RequestFailure::Connection) => report.backup = Some(false),
            Err(RequestFailure::Timeout) if policy.cache_timeout_as_miss => {
                report.cache_timeout = true;
                report.backup = Some(false);
            }
            Ok(BackupReply::Status(_)) => {
                report.outcome = RequestOutcome::HttpError;
                return report;
            }
            Err(_) => {
                report.outcome = RequestOutcome::TransportError;
                return report;
            }
        }
    }
    let (value, latency) = path.read_db().await;
    report.db = Some(db_attempt(DbReason::Failover, &value, latency));
    if !matches!(value, DbRead::Found(_)) {
        report.outcome = failed_outcome(&value);
    }
    report
}

fn db_attempt(reason: DbReason, value: &DbRead, latency: Option<Duration>) -> DbAttempt {
    DbAttempt {
        reason,
        found: match value {
            DbRead::Found(_) => Some(true),
            DbRead::NotFound => Some(false),
            DbRead::Error => None,
        },
        latency,
    }
}

fn failed_outcome(value: &DbRead) -> RequestOutcome {
    match value {
        DbRead::NotFound => RequestOutcome::NotFound,
        _ => RequestOutcome::DatabaseError,
    }
}

/// What one database read fetches; the cache stores its result as one value.
///
/// `rows_per_read == 0`: the single row of `kvstore.kv` (the original dataset).
/// `rows_per_read == N`: the first N rows of the key's partition in
/// `kvstore.kv_rows`, joined in order: an expensive query whose result is
/// worth caching. N sets how much work a cache miss costs Cassandra.
///
/// The statement is prepared once per session, as a real application does:
/// `Session::query` with bound values sends a PREPARE before every EXECUTE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbQuery {
    pub rows_per_read: u32,
}

impl DbQuery {
    pub fn cql(self) -> &'static str {
        if self.rows_per_read == 0 {
            "SELECT value FROM kvstore.kv WHERE key = ? LIMIT ?"
        } else {
            "SELECT value FROM kvstore.kv_rows WHERE key = ? LIMIT ?"
        }
    }

    /// The bound LIMIT: 1 for the single-row table.
    pub fn limit(self) -> i32 {
        i32::try_from(self.rows_per_read.max(1)).unwrap_or(i32::MAX)
    }
}

/// Join a read's rows into the one value the cache stores. `None` when the
/// key has no rows.
pub fn joined_value(rows: impl IntoIterator<Item = String>) -> Option<String> {
    let mut rows = rows.into_iter();
    let mut value = rows.next()?;
    for row in rows {
        value.push_str(&row);
    }
    Some(value)
}

/// How a database read failed, beyond its result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DbFailure {
    None,
    /// The client stopped waiting (120 ms); Cassandra may still be working on it.
    Timeout,
    /// Every outstanding-request slot of the session was in use, so the read
    /// was not sent (like a real driver's "busy" error).
    Busy,
}

/// How many reads one session may have outstanding at Cassandra.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbOutstandingLimit {
    /// 0: unlimited (the driver's own behaviour, as before).
    pub per_session: usize,
    /// How long an abandoned read may keep its slot while waiting for
    /// Cassandra's answer. Bounds the slot's life if an answer never comes.
    pub orphan_timeout: Duration,
}

struct DbSession {
    session: Arc<Session>,
    select: PreparedStatement,
    /// `Some` when outstanding reads are limited.
    slots: Option<Arc<Semaphore>>,
}

/// The client's Cassandra connections. Requests rotate across sessions.
///
/// With a limit, each session lets at most `per_session` reads be outstanding
/// at Cassandra, as real drivers do (the DataStax Java driver allows 1,024
/// per connection). A read that the client stops waiting for keeps its slot
/// until Cassandra answers it, so Cassandra never holds more than the limit
/// from this client, however long it falls behind.
pub struct DbReader {
    sessions: Vec<DbSession>,
    query: DbQuery,
    timeout: Duration,
    limit: DbOutstandingLimit,
    next: AtomicUsize,
}

impl DbReader {
    pub async fn connect(
        endpoint: &str,
        sessions: usize,
        timeout: Duration,
        query: DbQuery,
        limit: DbOutstandingLimit,
    ) -> anyhow::Result<Self> {
        // Unlimited: the driver deadline is the client's own (120 ms, just
        // above Cassandra's 100 ms read timeout in the original setup).
        // Limited: the client waits `timeout` itself, and the driver keeps
        // the request until Cassandra answers or `orphan_timeout` passes.
        let driver_timeout = if limit.per_session == 0 {
            timeout
        } else {
            limit.orphan_timeout
        };
        let profile = ExecutionProfile::builder()
            .request_timeout(Some(driver_timeout))
            .build();
        let mut connected = Vec::with_capacity(sessions);
        for _ in 0..sessions {
            let session = SessionBuilder::new()
                .known_node(endpoint)
                .default_execution_profile_handle(profile.clone().into_handle())
                .build()
                .await?;
            let select = session.prepare(query.cql()).await?;
            connected.push(DbSession {
                session: Arc::new(session),
                select,
                slots: (limit.per_session > 0)
                    .then(|| Arc::new(Semaphore::new(limit.per_session))),
            });
        }
        Ok(Self {
            sessions: connected,
            query,
            timeout,
            limit,
            next: AtomicUsize::new(0),
        })
    }

    /// Reads outstanding at Cassandra right now (0 when unlimited).
    pub fn outstanding(&self) -> usize {
        self.sessions
            .iter()
            .filter_map(|s| s.slots.as_ref())
            .map(|slots| self.limit.per_session - slots.available_permits())
            .sum()
    }

    /// Read one key.
    async fn read(&self, key: &str) -> (DbRead, DbFailure) {
        let db = &self.sessions[self.next.fetch_add(1, Ordering::Relaxed) % self.sessions.len()];
        let Some(slots) = &db.slots else {
            return read_outcome(db.session.execute(&db.select, (key, self.query.limit())).await);
        };
        let (session, select, key, rows) = (
            Arc::clone(&db.session),
            db.select.clone(),
            key.to_owned(),
            self.query.limit(),
        );
        let request = async move { session.execute(&select, (key, rows)).await };
        match bounded_request(slots, self.timeout, request).await {
            Bounded::Busy => (DbRead::Error, DbFailure::Busy),
            Bounded::TimedOut => (DbRead::Error, DbFailure::Timeout),
            Bounded::Answered(result) => read_outcome(result),
        }
    }
}

/// What happened to a request sent under an outstanding-request limit.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Bounded<T> {
    /// Every slot was in use; the request was not sent.
    Busy,
    /// The caller stopped waiting. The request still holds its slot until
    /// it finishes.
    TimedOut,
    Answered(T),
}

/// Send `request` if a slot is free, and wait for it up to `timeout`.
/// The slot is released only when the request itself finishes, so requests
/// the caller abandoned still count against the limit.
pub(super) async fn bounded_request<T, F>(
    slots: &Arc<Semaphore>,
    timeout: Duration,
    request: F,
) -> Bounded<T>
where
    F: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let Ok(slot) = Arc::clone(slots).try_acquire_owned() else {
        return Bounded::Busy;
    };
    let (answer_tx, answer_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let answer = request.await;
        drop(slot);
        let _ = answer_tx.send(answer);
    });
    match tokio::time::timeout(timeout, answer_rx).await {
        Ok(Ok(answer)) => Bounded::Answered(answer),
        // Timed out, or (never in practice) the task ended without answering.
        _ => Bounded::TimedOut,
    }
}

/// Turn the driver's answer into a read result.
fn read_outcome(
    result: Result<scylla::QueryResult, QueryError>,
) -> (DbRead, DbFailure) {
    match result {
        Err(QueryError::RequestTimeout(_)) => (DbRead::Error, DbFailure::Timeout),
        Err(_) => (DbRead::Error, DbFailure::None),
        Ok(result) => match result.rows_typed::<(String,)>() {
            Ok(rows) => match rows
                .map(|row| row.map(|(value,)| value))
                .collect::<Result<Vec<_>, _>>()
            {
                Ok(values) => match joined_value(values) {
                    Some(value) => (DbRead::Found(value), DbFailure::None),
                    None => (DbRead::NotFound, DbFailure::None),
                },
                Err(_) => (DbRead::Error, DbFailure::None),
            },
            Err(_) => (DbRead::Error, DbFailure::None),
        },
    }
}

/// The production read path: cache nodes over HTTP, Cassandra through `DbReader`.
struct HttpReadPath<'a> {
    /// Client for the key's L1 node (lookup, fill, abandon).
    client: &'a Client,
    /// Client for the key's backup node.
    backup_client: &'a Client,
    /// The key's L1 node, for per-node L1 attempt counters.
    primary: usize,
    /// Deadline for every request to a cache node (lookup, backup, fill,
    /// abandon). Short by design: the database is the fallback.
    cache_timeout: Duration,
    db: &'a DbReader,
    stats: &'a WorkloadStats,
    key: &'a str,
    l1: &'a str,
    backup: &'a str,
}

impl ReadPath for HttpReadPath<'_> {
    async fn get_l1(&self) -> Result<L1Reply, RequestFailure> {
        let attempt = Instant::now();
        let sent = self
            .client
            .get(format!("{}/get/{}", self.l1, self.key))
            .timeout(self.cache_timeout)
            .send()
            .await;
        let response = match sent {
            Ok(response) => {
                self.stats
                    .record_l1_attempt(self.primary, L1Attempt::Answered, attempt.elapsed());
                response
            }
            Err(error) => {
                let failure = classify_request_error(&error);
                self.stats
                    .record_l1_attempt(self.primary, L1Attempt::Failed(failure), attempt.elapsed());
                return Err(failure);
            }
        };
        let status = response.status().as_u16();
        let token = response
            .headers()
            .get(LEASE_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok());
        response.bytes().await.map_err(|_| RequestFailure::Other)?;
        Ok(match status {
            200 => L1Reply::Hit,
            404 => L1Reply::Miss(token),
            409 => L1Reply::LeaseHeld,
            other => L1Reply::Status(other),
        })
    }

    async fn get_backup(&self) -> Result<BackupReply, RequestFailure> {
        let response = self
            .backup_client
            .get(format!("{}/backup/{}", self.backup, self.key))
            .timeout(self.cache_timeout)
            .send()
            .await
            .map_err(|error| classify_request_error(&error))?;
        let status = response.status().as_u16();
        response.bytes().await.map_err(|_| RequestFailure::Other)?;
        Ok(match status {
            200 => BackupReply::Hit,
            404 => BackupReply::Miss,
            other => BackupReply::Status(other),
        })
    }

    async fn read_db(&self) -> (DbRead, Option<Duration>) {
        let _active = self.stats.begin_db_call();
        let started = tokio::time::Instant::now();
        let (value, failure) = self.db.read(self.key).await;
        match failure {
            DbFailure::Timeout => self.stats.db_client_timeouts.fetch_add(1, Ordering::Relaxed),
            DbFailure::Busy => self.stats.db_busy.fetch_add(1, Ordering::Relaxed),
            DbFailure::None => 0,
        };
        self.stats
            .db_outstanding_max
            .fetch_max(self.db.outstanding(), Ordering::Relaxed);
        let sent = failure != DbFailure::Busy;
        (value, sent.then(|| started.elapsed()))
    }

    async fn fill(&self, value: String, token: Option<u64>) -> FillResult {
        let mut request = self
            .client
            .post(format!("{}/fill/{}", self.l1, self.key))
            .timeout(self.cache_timeout)
            .body(value);
        if let Some(token) = token {
            request = request.header(LEASE_HEADER, token.to_string());
        }
        let Ok(response) = request.send().await else {
            return FillResult::Failed;
        };
        let status = response.status().as_u16();
        // Read the whole reply so the connection can be reused; an unread
        // body forces it closed.
        if response.bytes().await.is_err() {
            return FillResult::Failed;
        }
        match status {
            200 => FillResult::Installed,
            409 => FillResult::Rejected,
            _ => FillResult::Failed,
        }
    }

    async fn abandon(&self, token: u64) {
        // Best effort: an unreleased lease still expires on its own.
        if let Ok(response) = self
            .client
            .post(format!("{}/abandon/{}", self.l1, self.key))
            .timeout(self.cache_timeout)
            .header(LEASE_HEADER, token.to_string())
            .send()
            .await
        {
            // Read the reply so the connection can be reused.
            let _ = response.bytes().await;
        }
    }
}

#[derive(Debug)]
struct RequestCounters {
    offered: u64,
    admitted: u64,
    shed: u64,
    successful: u64,
    http_errors: u64,
    transport_errors: u64,
    db_failed_reads: u64,
    not_found_reads: u64,
    lease_timeouts: u64,
    slow_completed: u64,
    /// Latency for every completed logical read, including failed reads.
    completed_latency: Histogram<u64>,
    /// Latency restricted to completed successful reads; this remains the
    /// recovery metric because a fast failure is not healthy service.
    success_latency: Histogram<u64>,
    /// Successful reads timed from when they were *scheduled* to be sent, so
    /// any delay inside the runner is included (no coordinated omission).
    success_latency_intended: Histogram<u64>,

    // How reads were served.
    l1_hits: u64,
    backup_hits: u64,
    backup_misses: u64,
    // The client's own database reads (look-aside).
    db_after_l1_miss: u64,
    db_after_failover: u64,
    db_hits: u64,
    db_not_found: u64,
    db_errors: u64,
    db_latency: Histogram<u64>,
    // Leases and write-backs.
    lease_waits: u64,
    cache_timeouts: u64,
    fills_installed: u64,
    fills_rejected: u64,
    fills_failed: u64,
    // Every L1 lookup attempt, by how its HTTP request ended.
    l1_attempts: u64,
    l1_connect_errors: u64,
    l1_timeouts: u64,
    l1_other_errors: u64,
    /// Time from sending an L1 lookup to its answer or failure.
    l1_answered_latency: Histogram<u64>,
    l1_connect_error_latency: Histogram<u64>,
}

/// How one L1 lookup's HTTP request ended.
#[derive(Debug, Clone, Copy)]
enum L1Attempt {
    Answered,
    Failed(RequestFailure),
}

impl Default for RequestCounters {
    fn default() -> Self {
        Self {
            offered: 0,
            admitted: 0,
            shed: 0,
            successful: 0,
            http_errors: 0,
            transport_errors: 0,
            db_failed_reads: 0,
            not_found_reads: 0,
            lease_timeouts: 0,
            slow_completed: 0,
            completed_latency: Histogram::new(3).expect("valid histogram precision"),
            success_latency: Histogram::new(3).expect("valid histogram precision"),
            success_latency_intended: Histogram::new(3).expect("valid histogram precision"),
            l1_hits: 0,
            backup_hits: 0,
            backup_misses: 0,
            db_after_l1_miss: 0,
            db_after_failover: 0,
            db_hits: 0,
            db_not_found: 0,
            db_errors: 0,
            db_latency: Histogram::new(3).expect("valid histogram precision"),
            lease_waits: 0,
            cache_timeouts: 0,
            fills_installed: 0,
            fills_rejected: 0,
            fills_failed: 0,
            l1_attempts: 0,
            l1_connect_errors: 0,
            l1_timeouts: 0,
            l1_other_errors: 0,
            l1_answered_latency: Histogram::new(3).expect("valid histogram precision"),
            l1_connect_error_latency: Histogram::new(3).expect("valid histogram precision"),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct RequestWindow {
    pub offered: u64,
    pub admitted: u64,
    pub shed: u64,
    pub successful: u64,
    pub http_errors: u64,
    pub transport_errors: u64,
    /// Reads that failed because the client's database read failed or timed out.
    pub db_failed_reads: u64,
    /// Reads whose key the database did not have (every key is preloaded).
    pub not_found_reads: u64,
    /// Reads that waited on another client's fill lease past their deadline.
    pub lease_timeouts: u64,
    /// Completed logical reads that took at least 100ms, including failures.
    pub slow_completed: u64,
    /// p95 across every completed logical read, including failures and timeouts.
    /// This is diagnostic evidence of user-visible delay, not a recovery gate.
    pub completed_latency_p95_us: Option<u64>,
    /// p95 across successful logical reads, including failover and body read.
    pub success_latency_p95_us: Option<u64>,
    /// The same p95, timed from each read's scheduled send time. It matches
    /// `success_latency_p95_us` closely whenever the runner keeps up.
    pub success_latency_intended_p95_us: Option<u64>,

    /// Reads answered by the key's L1 node.
    pub l1_hits: u64,
    /// Reads answered by a backup replica while L1 was unreachable.
    pub backup_hits: u64,
    /// Backup asked while L1 was unreachable, but it had no copy or was unreachable.
    pub backup_misses: u64,
    /// Database reads after an L1 miss (value written back to L1).
    pub db_after_l1_miss: u64,
    /// Database reads while L1 was unreachable (value not cached anywhere).
    pub db_after_failover: u64,
    pub db_hits: u64,
    pub db_not_found: u64,
    pub db_errors: u64,
    pub db_p50_us: Option<u64>,
    pub db_p99_us: Option<u64>,
    /// Times a client waited because another client held the key's fill lease.
    pub lease_waits: u64,
    /// Cache lookups (L1 or backup) that timed out and were treated as misses.
    pub cache_timeouts: u64,
    pub fills_installed: u64,
    pub fills_rejected: u64,
    pub fills_failed: u64,
    /// L1 lookup HTTP requests sent, and how they ended. A lookup to a stopped
    /// node should end as a connect error after about the connect timeout
    /// (5 ms on the VMs); much longer means it waited inside the runner first.
    #[serde(default)]
    pub l1_attempts: u64,
    #[serde(default)]
    pub l1_connect_errors: u64,
    #[serde(default)]
    pub l1_timeouts: u64,
    #[serde(default)]
    pub l1_other_errors: u64,
    #[serde(default)]
    pub l1_answered_p99_us: Option<u64>,
    #[serde(default)]
    pub l1_connect_error_p50_us: Option<u64>,
    #[serde(default)]
    pub l1_connect_error_p99_us: Option<u64>,
}

impl RequestWindow {
    /// Every failed logical read, whatever the cause.
    pub fn failed(&self) -> u64 {
        self.http_errors
            + self.transport_errors
            + self.db_failed_reads
            + self.not_found_reads
            + self.lease_timeouts
    }

    pub fn completed(&self) -> u64 {
        self.successful + self.failed()
    }

    pub fn error_rate(&self) -> Option<f64> {
        let total = self.completed();
        (total > 0).then(|| self.failed() as f64 / total as f64)
    }

    pub fn shed_rate(&self) -> Option<f64> {
        (self.offered > 0).then(|| self.shed as f64 / self.offered as f64)
    }

    /// Every database read the client made in this window.
    pub fn db_calls(&self) -> u64 {
        self.db_hits + self.db_not_found + self.db_errors
    }
}

impl RequestCounters {
    fn window(&self) -> RequestWindow {
        let quantile = |histogram: &Histogram<u64>, q: f64| {
            (!histogram.is_empty()).then(|| histogram.value_at_quantile(q))
        };
        RequestWindow {
            offered: self.offered,
            admitted: self.admitted,
            shed: self.shed,
            successful: self.successful,
            http_errors: self.http_errors,
            transport_errors: self.transport_errors,
            db_failed_reads: self.db_failed_reads,
            not_found_reads: self.not_found_reads,
            lease_timeouts: self.lease_timeouts,
            slow_completed: self.slow_completed,
            completed_latency_p95_us: quantile(&self.completed_latency, 0.95),
            success_latency_p95_us: quantile(&self.success_latency, 0.95),
            success_latency_intended_p95_us: quantile(&self.success_latency_intended, 0.95),
            l1_hits: self.l1_hits,
            backup_hits: self.backup_hits,
            backup_misses: self.backup_misses,
            db_after_l1_miss: self.db_after_l1_miss,
            db_after_failover: self.db_after_failover,
            db_hits: self.db_hits,
            db_not_found: self.db_not_found,
            db_errors: self.db_errors,
            db_p50_us: quantile(&self.db_latency, 0.50),
            db_p99_us: quantile(&self.db_latency, 0.99),
            lease_waits: self.lease_waits,
            cache_timeouts: self.cache_timeouts,
            fills_installed: self.fills_installed,
            fills_rejected: self.fills_rejected,
            fills_failed: self.fills_failed,
            l1_attempts: self.l1_attempts,
            l1_connect_errors: self.l1_connect_errors,
            l1_timeouts: self.l1_timeouts,
            l1_other_errors: self.l1_other_errors,
            l1_answered_p99_us: quantile(&self.l1_answered_latency, 0.99),
            l1_connect_error_p50_us: quantile(&self.l1_connect_error_latency, 0.50),
            l1_connect_error_p99_us: quantile(&self.l1_connect_error_latency, 0.99),
        }
    }

    /// Add another partition's counters into this one (cluster totals).
    fn merge(&mut self, other: RequestCounters) {
        self.offered += other.offered;
        self.admitted += other.admitted;
        self.shed += other.shed;
        self.successful += other.successful;
        self.http_errors += other.http_errors;
        self.transport_errors += other.transport_errors;
        self.db_failed_reads += other.db_failed_reads;
        self.not_found_reads += other.not_found_reads;
        self.lease_timeouts += other.lease_timeouts;
        self.slow_completed += other.slow_completed;
        self.l1_hits += other.l1_hits;
        self.backup_hits += other.backup_hits;
        self.backup_misses += other.backup_misses;
        self.db_after_l1_miss += other.db_after_l1_miss;
        self.db_after_failover += other.db_after_failover;
        self.db_hits += other.db_hits;
        self.db_not_found += other.db_not_found;
        self.db_errors += other.db_errors;
        self.lease_waits += other.lease_waits;
        self.cache_timeouts += other.cache_timeouts;
        self.fills_installed += other.fills_installed;
        self.fills_rejected += other.fills_rejected;
        self.fills_failed += other.fills_failed;
        self.l1_attempts += other.l1_attempts;
        self.l1_connect_errors += other.l1_connect_errors;
        self.l1_timeouts += other.l1_timeouts;
        self.l1_other_errors += other.l1_other_errors;
        for (mine, theirs) in [
            (&mut self.completed_latency, other.completed_latency),
            (&mut self.success_latency, other.success_latency),
            (
                &mut self.success_latency_intended,
                other.success_latency_intended,
            ),
            (&mut self.db_latency, other.db_latency),
            (&mut self.l1_answered_latency, other.l1_answered_latency),
            (
                &mut self.l1_connect_error_latency,
                other.l1_connect_error_latency,
            ),
        ] {
            mine.add(theirs).expect("matching histogram precision");
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ClientSample {
    /// Indexed by the key's primary. A fallback remains part of the same read.
    pub by_primary: Vec<RequestWindow>,
    pub total: RequestWindow,
    pub in_flight: usize,
    pub prior_phase_in_flight: usize,
    pub prior_phase_finished: usize,
    /// Client database reads still running when the window closed.
    pub active_db_calls: usize,
    pub oldest_db_call_age_us: Option<u64>,
    /// Whether the load generator itself kept up in this window.
    #[serde(default)]
    pub runner: RunnerWindow,
}

/// When a window counts as "runner-limited": the load generator's own delay
/// was large enough to affect cache-timeout results. Derived from the cache
/// timeout so it scales with it (10 ms on the VMs, 50 ms in local Docker).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RunnerLagLimits {
    /// p99 delay between a read's dispatch and its start.
    pub start_delay_p99_us: u64,
    /// Any single scheduler tick this late is a stall.
    pub tick_late_us: u64,
}

impl RunnerLagLimits {
    /// p99 start delay above a tenth of the cache timeout, or any scheduler
    /// stall as long as the cache timeout itself.
    pub fn for_cache_timeout(cache_timeout: Duration) -> Self {
        let timeout_us = u64::try_from(cache_timeout.as_micros()).unwrap_or(u64::MAX);
        Self {
            start_delay_p99_us: (timeout_us / 10).max(100),
            tick_late_us: timeout_us.max(1_000),
        }
    }
}

impl Default for RunnerLagLimits {
    fn default() -> Self {
        Self::for_cache_timeout(Duration::from_millis(10))
    }
}

/// The load generator's own health in one window.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct RunnerWindow {
    /// Delay between the scheduler tick that dispatched a read and when the
    /// read actually started running (queueing inside the runner).
    pub start_delay_p99_us: Option<u64>,
    pub start_delay_max_us: Option<u64>,
    /// The latest any scheduler tick fired, beyond its 1 ms period.
    pub tick_late_max_us: u64,
    /// True when either delay passed `RunnerLagLimits`: the runner, not the
    /// system under test, may have shaped this window.
    pub limited: bool,
    /// The runner process's resident memory at the end of the window (Linux).
    pub rss_bytes: Option<u64>,
    /// Reads the scheduler still holds: running, or finished but not yet
    /// cleaned up. Far above `in_flight` would mean finished reads pile up.
    pub unjoined_tasks: usize,
    /// Database reads the driver gave up on (120 ms); Cassandra may still be
    /// working on them, and the driver keeps tracking them until it answers.
    pub db_client_timeouts: u64,
    /// Database reads not sent because the session's outstanding limit was
    /// full (`TR_DB_MAX_OUTSTANDING_PER_SESSION`); they count as DB errors.
    #[serde(default)]
    pub db_busy: u64,
    /// Most reads outstanding at Cassandra seen in the window, all sessions.
    #[serde(default)]
    pub db_outstanding_max: usize,
}

impl RunnerWindow {
    fn evaluate(&mut self, limits: RunnerLagLimits) {
        self.limited = self
            .start_delay_p99_us
            .is_some_and(|p99| p99 > limits.start_delay_p99_us)
            || self.tick_late_max_us > limits.tick_late_us;
    }
}

/// Resident memory of this process, from `/proc` (None on other systems).
fn process_rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    parse_vm_rss_bytes(&status)
}

fn parse_vm_rss_bytes(status: &str) -> Option<u64> {
    let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib * 1024)
}

#[derive(Debug, Default)]
struct PhaseRequests {
    generation: u64,
    in_flight: BTreeMap<u64, usize>,
    prior_phase_finished: usize,
}

impl PhaseRequests {
    fn finish(&mut self, generation: u64) {
        let count = self
            .in_flight
            .get_mut(&generation)
            .expect("registered request");
        *count -= 1;
        if *count == 0 {
            self.in_flight.remove(&generation);
        }
        if generation != self.generation {
            self.prior_phase_finished += 1;
        }
    }
}

pub(super) struct InFlightRead {
    stats: Arc<WorkloadStats>,
    generation: u64,
    primary: usize,
    finished: bool,
}

impl InFlightRead {
    #[cfg(test)]
    pub(super) fn finish(self, outcome: RequestOutcome, elapsed: Duration) {
        self.finish_report(&ReadReport::new(outcome), elapsed);
    }

    #[cfg(test)]
    pub(super) fn finish_report(self, report: &ReadReport, elapsed: Duration) {
        self.finish_report_timed(report, elapsed, elapsed);
    }

    /// `since_intended` is measured from the read's scheduled send time.
    pub(super) fn finish_report_timed(
        mut self,
        report: &ReadReport,
        elapsed: Duration,
        since_intended: Duration,
    ) {
        let mut phase = self.stats.phase.lock().unwrap();
        self.stats
            .record_report_timed(self.primary, report, elapsed, since_intended);
        phase.finish(self.generation);
        self.finished = true;
    }
}

impl Drop for InFlightRead {
    fn drop(&mut self) {
        if !self.finished {
            self.stats.phase.lock().unwrap().finish(self.generation);
        }
    }
}

#[derive(Debug)]
pub struct WorkloadStats {
    nodes: Vec<Mutex<RequestCounters>>,
    phase: Mutex<PhaseRequests>,
    succeeded: AtomicUsize,
    failed: AtomicUsize,
    /// Start times of the client's database reads that are still running.
    db_calls: Mutex<BTreeMap<u64, std::time::Instant>>,
    next_db_call: AtomicU64,
    // The runner's own health (see `RunnerWindow`).
    lag_limits: RunnerLagLimits,
    start_delay: Mutex<Histogram<u64>>,
    tick_late_max_us: AtomicU64,
    unjoined_tasks: AtomicUsize,
    db_client_timeouts: AtomicU64,
    db_busy: AtomicU64,
    db_outstanding_max: AtomicUsize,
}

/// Removes one running database read from `WorkloadStats` when dropped.
struct DbCallGuard<'a> {
    stats: &'a WorkloadStats,
    id: u64,
}

impl Drop for DbCallGuard<'_> {
    fn drop(&mut self) {
        self.stats.db_calls.lock().unwrap().remove(&self.id);
    }
}

impl WorkloadStats {
    pub fn new(node_count: usize) -> Arc<Self> {
        Self::with_lag_limits(node_count, RunnerLagLimits::default())
    }

    pub fn with_lag_limits(node_count: usize, lag_limits: RunnerLagLimits) -> Arc<Self> {
        Arc::new(Self {
            nodes: (0..node_count)
                .map(|_| Mutex::new(RequestCounters::default()))
                .collect(),
            phase: Mutex::new(PhaseRequests::default()),
            succeeded: AtomicUsize::new(0),
            failed: AtomicUsize::new(0),
            db_calls: Mutex::new(BTreeMap::new()),
            next_db_call: AtomicU64::new(0),
            lag_limits,
            start_delay: Mutex::new(Histogram::new(3).expect("valid histogram precision")),
            tick_late_max_us: AtomicU64::new(0),
            unjoined_tasks: AtomicUsize::new(0),
            db_client_timeouts: AtomicU64::new(0),
            db_busy: AtomicU64::new(0),
            db_outstanding_max: AtomicUsize::new(0),
        })
    }

    /// How long a read waited between its dispatch and its start.
    fn record_start_delay(&self, delay: Duration) {
        let micros = u64::try_from(delay.as_micros()).unwrap_or(u64::MAX).max(1);
        self.start_delay
            .lock()
            .unwrap()
            .record(micros)
            .expect("auto-resizing latency histogram");
    }

    /// How late a scheduler tick fired beyond its period.
    fn record_tick_late(&self, late: Duration) {
        let micros = u64::try_from(late.as_micros()).unwrap_or(u64::MAX);
        self.tick_late_max_us.fetch_max(micros, Ordering::Relaxed);
    }

    fn runner_window(&self) -> RunnerWindow {
        let start_delay = std::mem::replace(
            &mut *self.start_delay.lock().unwrap(),
            Histogram::new(3).expect("valid histogram precision"),
        );
        let mut window = RunnerWindow {
            start_delay_p99_us: (!start_delay.is_empty())
                .then(|| start_delay.value_at_quantile(0.99)),
            start_delay_max_us: (!start_delay.is_empty()).then(|| start_delay.max()),
            tick_late_max_us: self.tick_late_max_us.swap(0, Ordering::Relaxed),
            limited: false,
            rss_bytes: process_rss_bytes(),
            unjoined_tasks: self.unjoined_tasks.load(Ordering::Relaxed),
            db_client_timeouts: self.db_client_timeouts.swap(0, Ordering::Relaxed),
            db_busy: self.db_busy.swap(0, Ordering::Relaxed),
            db_outstanding_max: self.db_outstanding_max.swap(0, Ordering::Relaxed),
        };
        window.evaluate(self.lag_limits);
        window
    }

    pub fn begin_phase(&self) {
        self.phase.lock().unwrap().generation += 1;
    }

    #[cfg(test)]
    pub(super) fn begin_read(self: &Arc<Self>, primary: usize) -> InFlightRead {
        let mut phase = self.phase.lock().unwrap();
        let generation = phase.generation;
        *phase.in_flight.entry(generation).or_default() += 1;
        InFlightRead {
            stats: self.clone(),
            generation,
            primary,
            finished: false,
        }
    }

    fn begin_admitted_read(self: &Arc<Self>, primary: usize) -> InFlightRead {
        let mut phase = self.phase.lock().unwrap();
        let generation = phase.generation;
        {
            let mut counters = self.nodes[primary].lock().unwrap();
            counters.offered += 1;
            counters.admitted += 1;
        }
        *phase.in_flight.entry(generation).or_default() += 1;
        InFlightRead {
            stats: self.clone(),
            generation,
            primary,
            finished: false,
        }
    }

    fn record_shed(&self, primary: usize) {
        let _phase = self.phase.lock().unwrap();
        let mut counters = self.nodes[primary].lock().unwrap();
        counters.offered += 1;
        counters.shed += 1;
    }

    pub fn any_success(&self) -> bool {
        self.succeeded.load(Ordering::Relaxed) > 0
    }

    pub fn failed(&self) -> usize {
        self.failed.load(Ordering::Relaxed)
    }

    fn begin_db_call(&self) -> DbCallGuard<'_> {
        let id = self.next_db_call.fetch_add(1, Ordering::Relaxed);
        self.db_calls
            .lock()
            .unwrap()
            .insert(id, std::time::Instant::now());
        DbCallGuard { stats: self, id }
    }

    #[cfg(test)]
    pub(super) fn record(&self, primary: usize, outcome: RequestOutcome, elapsed: Duration) {
        self.record_report(primary, &ReadReport::new(outcome), elapsed);
    }

    #[cfg(test)]
    pub(super) fn record_report(&self, primary: usize, report: &ReadReport, elapsed: Duration) {
        self.record_report_timed(primary, report, elapsed, elapsed);
    }

    fn record_report_timed(
        &self,
        primary: usize,
        report: &ReadReport,
        elapsed: Duration,
        since_intended: Duration,
    ) {
        let mut counters = self.nodes[primary].lock().unwrap();
        let micros = u64::try_from(elapsed.as_micros())
            .unwrap_or(u64::MAX)
            .max(1);
        counters
            .completed_latency
            .record(micros)
            .expect("auto-resizing latency histogram");
        if micros >= SLOW_REQUEST_US {
            counters.slow_completed += 1;
        }
        match report.outcome {
            RequestOutcome::Success => {
                counters.successful += 1;
                counters
                    .success_latency
                    .record(micros)
                    .expect("auto-resizing latency histogram");
                let intended_micros = u64::try_from(since_intended.as_micros())
                    .unwrap_or(u64::MAX)
                    .max(micros);
                counters
                    .success_latency_intended
                    .record(intended_micros)
                    .expect("auto-resizing latency histogram");
            }
            RequestOutcome::HttpError => counters.http_errors += 1,
            RequestOutcome::TransportError => counters.transport_errors += 1,
            RequestOutcome::DatabaseError => counters.db_failed_reads += 1,
            RequestOutcome::NotFound => counters.not_found_reads += 1,
            RequestOutcome::LeaseWaitTimeout => counters.lease_timeouts += 1,
        }
        if report.outcome == RequestOutcome::Success {
            self.succeeded.fetch_add(1, Ordering::Relaxed);
        } else {
            self.failed.fetch_add(1, Ordering::Relaxed);
        }

        counters.l1_hits += u64::from(report.l1_hit);
        match report.backup {
            Some(true) => counters.backup_hits += 1,
            Some(false) => counters.backup_misses += 1,
            None => {}
        }
        counters.lease_waits += report.lease_waits;
        counters.cache_timeouts += u64::from(report.cache_timeout);
        if let Some(db) = report.db {
            match db.reason {
                DbReason::L1Miss => counters.db_after_l1_miss += 1,
                DbReason::Failover => counters.db_after_failover += 1,
            }
            match db.found {
                Some(true) => counters.db_hits += 1,
                Some(false) => counters.db_not_found += 1,
                None => counters.db_errors += 1,
            }
            // A read that was never sent (busy) is a failed read, but it
            // says nothing about how fast the database answers.
            if let Some(latency) = db.latency {
                let db_micros = u64::try_from(latency.as_micros())
                    .unwrap_or(u64::MAX)
                    .max(1);
                counters
                    .db_latency
                    .record(db_micros)
                    .expect("auto-resizing latency histogram");
            }
        }
    }

    /// Record how one L1 lookup's HTTP request ended, and how long it took.
    fn record_l1_attempt(&self, primary: usize, attempt: L1Attempt, elapsed: Duration) {
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX).max(1);
        let mut counters = self.nodes[primary].lock().unwrap();
        counters.l1_attempts += 1;
        let histogram = match attempt {
            L1Attempt::Answered => Some(&mut counters.l1_answered_latency),
            L1Attempt::Failed(RequestFailure::Connection) => {
                counters.l1_connect_errors += 1;
                Some(&mut counters.l1_connect_error_latency)
            }
            L1Attempt::Failed(RequestFailure::Timeout) => {
                counters.l1_timeouts += 1;
                None
            }
            L1Attempt::Failed(RequestFailure::Other) => {
                counters.l1_other_errors += 1;
                None
            }
        };
        if let Some(histogram) = histogram {
            histogram
                .record(micros)
                .expect("auto-resizing latency histogram");
        }
    }

    /// Record the write-back of a database value to the key's L1 node.
    fn record_fill(&self, primary: usize, result: FillResult) {
        let mut counters = self.nodes[primary].lock().unwrap();
        match result {
            FillResult::Installed => counters.fills_installed += 1,
            FillResult::Rejected => counters.fills_rejected += 1,
            FillResult::Failed => counters.fills_failed += 1,
        }
    }

    pub fn snapshot_and_reset(&self) -> ClientSample {
        let mut phase = self.phase.lock().unwrap();
        let counters: Vec<_> = self
            .nodes
            .iter()
            .map(|node| std::mem::take(&mut *node.lock().unwrap()))
            .collect();
        let in_flight = phase.in_flight.values().sum();
        let prior_phase_in_flight = phase
            .in_flight
            .iter()
            .filter(|(generation, _)| **generation != phase.generation)
            .map(|(_, count)| *count)
            .sum();
        let prior_phase_finished = std::mem::take(&mut phase.prior_phase_finished);
        drop(phase);

        let by_primary = counters.iter().map(RequestCounters::window).collect();
        let mut total = RequestCounters::default();
        for node in counters {
            total.merge(node);
        }
        let (active_db_calls, oldest_db_call_age_us) = {
            let calls = self.db_calls.lock().unwrap();
            let oldest = calls
                .values()
                .map(|started| u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX))
                .max();
            (calls.len(), oldest)
        };
        ClientSample {
            by_primary,
            total: total.window(),
            in_flight,
            prior_phase_in_flight,
            prior_phase_finished,
            active_db_calls,
            oldest_db_call_age_us,
            runner: self.runner_window(),
        }
    }
}

/// Turns elapsed wall time into arrivals while retaining fractional credit.
#[derive(Debug, Default)]
struct ArrivalPacer {
    fractional: f64,
    previous_rate: usize,
}

impl ArrivalPacer {
    fn arrivals(&mut self, rate_per_sec: usize, elapsed: Duration) -> usize {
        if rate_per_sec != self.previous_rate {
            self.fractional = 0.0;
            self.previous_rate = rate_per_sec;
        }
        let due = self.fractional + rate_per_sec as f64 * elapsed.as_secs_f64();
        let whole = due.floor().min(usize::MAX as f64) as usize;
        self.fractional = due - whole as f64;
        whole
    }
}

enum KeySamplingMode {
    Cohort {
        regular_zipfs: Vec<Zipf<f64>>,
        fault_zipfs: Vec<Zipf<f64>>,
        next_cohort: usize,
        step: u32,
    },
    Scrambled {
        regular_zipfs: Vec<Zipf<f64>>,
        fault_zipfs: Vec<Zipf<f64>>,
        component_salts: Vec<u64>,
    },
}

struct KeyGenerator {
    rng: ChaCha8Rng,
    mode: KeySamplingMode,
    key_space: u32,
}

impl KeyGenerator {
    #[cfg(test)]
    fn with_fault_exponent(
        key_space: u32,
        regular_zipf_exponent: f64,
        fault_zipf_exponent: f64,
    ) -> Self {
        Self::with_distribution(
            key_space,
            regular_zipf_exponent,
            fault_zipf_exponent,
            KeyDistribution::CohortZipf,
            10,
        )
    }

    fn with_distribution(
        key_space: u32,
        regular_zipf_exponent: f64,
        fault_zipf_exponent: f64,
        key_distribution: KeyDistribution,
        scrambled_zipf_components: usize,
    ) -> Self {
        let mode = match key_distribution {
            // Preserve the old generator bit-for-bit for the default workload
            // so historical cohort-zipf runs remain reproducible.
            KeyDistribution::CohortZipf => KeySamplingMode::Cohort {
                regular_zipfs: Self::cohort_distributions(key_space, regular_zipf_exponent),
                fault_zipfs: Self::cohort_distributions(key_space, fault_zipf_exponent),
                next_cohort: 0,
                step: (key_space / (NUM_COHORTS as u32 * COHORT_OVERLAP)).max(1),
            },
            KeyDistribution::ScrambledZipf => KeySamplingMode::Scrambled {
                regular_zipfs: Self::identical_distributions(
                    key_space,
                    regular_zipf_exponent,
                    scrambled_zipf_components,
                ),
                fault_zipfs: Self::identical_distributions(
                    key_space,
                    fault_zipf_exponent,
                    scrambled_zipf_components,
                ),
                component_salts: (0..scrambled_zipf_components)
                    .map(scramble_component_salt)
                    .collect(),
            },
        };
        Self {
            rng: ChaCha8Rng::seed_from_u64(0),
            mode,
            key_space,
        }
    }

    fn cohort_distributions(key_space: u32, exponent: f64) -> Vec<Zipf<f64>> {
        (0..NUM_COHORTS)
            .map(|cohort| {
                Zipf::new(key_space as f64, exponent + cohort as f64 * 0.005)
                    .expect("validated Zipf parameters")
            })
            .collect()
    }

    fn identical_distributions(key_space: u32, exponent: f64, count: usize) -> Vec<Zipf<f64>> {
        (0..count)
            .map(|_| Zipf::new(key_space as f64, exponent).expect("validated Zipf parameters"))
            .collect()
    }

    fn next(&mut self, key_offset: u32, fault_distribution: bool) -> String {
        let raw = self.next_raw(fault_distribution);
        let key = (u64::from(raw) + u64::from(key_offset)) % u64::from(self.key_space);
        format!("key{key}")
    }

    fn next_raw(&mut self, fault_distribution: bool) -> u32 {
        let key_space = self.key_space;
        let (rng, mode) = (&mut self.rng, &mut self.mode);
        match mode {
            KeySamplingMode::Cohort {
                regular_zipfs,
                fault_zipfs,
                next_cohort,
                step,
            } => {
                let cohort = *next_cohort;
                *next_cohort = (*next_cohort + 1) % NUM_COHORTS;
                let base = (cohort as u32 * *step) % key_space;
                let zipfs = if fault_distribution {
                    fault_zipfs
                } else {
                    regular_zipfs
                };
                let rank = (zipfs[cohort].sample(rng) as u32).saturating_sub(1);
                (rank + base) % key_space
            }
            KeySamplingMode::Scrambled {
                regular_zipfs,
                fault_zipfs,
                component_salts,
            } => {
                let component = rng.random_range(0..component_salts.len());
                let zipfs = if fault_distribution {
                    fault_zipfs
                } else {
                    regular_zipfs
                };
                let rank = (zipfs[component].sample(rng) as u64).saturating_sub(1);
                scramble_rank(rank, component_salts[component], key_space)
            }
        }
    }

    /// Draw from the normal Zipf workload until the selected key belongs to one
    /// L1 owner. This preserves the warmed working set while making the lost
    /// owner explicit; it does not clear cache state or inspect cache strategy.
    fn next_for_primary(
        &mut self,
        ring: &DualRing,
        primary: usize,
        key_offset: u32,
        fault_distribution: bool,
    ) -> String {
        for _ in 0..10_000 {
            let key = self.next(key_offset, fault_distribution);
            if ring.placement_for(&key).primary == primary {
                return key;
            }
        }
        unreachable!("every ring member must own part of the key space")
    }
}

/// Mirrors the byte order and wrapping arithmetic of YCSB's `fnvhash64`.
///
/// The load generator samples TwinRing's finite key space directly, rather
/// than YCSB's fixed ten-billion-rank universe, so this is a compatible rank
/// scramble rather than a byte-for-byte implementation of YCSB's generator.
fn ycsb_fnvhash64(mut value: i64) -> i64 {
    let mut hash = YCSB_FNV_OFFSET_BASIS_64;
    for _ in 0..8 {
        let octet = value & 0xff;
        value >>= 8;
        hash = (hash ^ octet).wrapping_mul(YCSB_FNV_PRIME_64);
    }
    hash.wrapping_abs()
}

fn scramble_component_salt(component: usize) -> u64 {
    (component as u64).wrapping_mul(SCRAMBLE_SALT_STEP)
}

fn scramble_rank(rank: u64, salt: u64, key_space: u32) -> u32 {
    let hash = ycsb_fnvhash64((rank ^ salt) as i64);
    (hash.unsigned_abs() % u64::from(key_space)) as u32
}

/// How each read reaches the cache nodes and the database.
#[derive(Clone)]
pub struct ReadAccess {
    pub db: Arc<DbReader>,
    /// Dual-ring and combined keep level-2 replicas; only they ask a backup.
    pub has_backup: bool,
    /// Leased and combined fill the cache only with a lease token.
    pub uses_leases: bool,
    /// Fail open: treat a cache timeout as a miss and read the database.
    pub cache_timeout_as_miss: bool,
    /// Deadline for every request to a cache node.
    pub cache_timeout: Duration,
    /// Pause before re-checking the cache while another client holds the lease.
    pub lease_wait: Duration,
    /// Longest a read may wait on another client's lease.
    pub request_deadline: Duration,
}

/// Spawn the fixed-rate scheduler. Aborting it also cancels its child requests.
pub fn spawn_scheduler(
    // One client per node index; shared mode repeats the same client.
    clients: Vec<Arc<Client>>,
    nodes: Vec<String>,
    ring: SharedRing,
    target_rps: Arc<AtomicUsize>,
    max_in_flight: usize,
    key_space: u32,
    zipf_exponent: f64,
    fault_zipf_exponent: f64,
    key_distribution: KeyDistribution,
    scrambled_zipf_components: usize,
    fault_key_offset: u32,
    outage_target: Option<(usize, f64)>,
    phase_rx: tokio::sync::watch::Receiver<String>,
    stats: Arc<WorkloadStats>,
    access: ReadAccess,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let permits = Arc::new(Semaphore::new(max_in_flight));
        let mut reads = JoinSet::new();
        let mut keys = KeyGenerator::with_distribution(
            key_space,
            zipf_exponent,
            fault_zipf_exponent,
            key_distribution,
            scrambled_zipf_components,
        );
        let mut pacer = ArrivalPacer::default();
        let mut tick = tokio::time::interval(SCHEDULER_TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut last_tick = Instant::now();

        loop {
            tokio::select! {
                _ = tick.tick() => {
                    let now = Instant::now();
                    let gap = now.saturating_duration_since(last_tick);
                    stats.record_tick_late(gap.saturating_sub(SCHEDULER_TICK));
                    // A suspended or starved host invalidates the measurement;
                    // do not answer it with an enormous catch-up burst.
                    let elapsed = gap.min(Duration::from_secs(1));
                    let window_start = now - elapsed;
                    last_tick = now;
                    let scheduled_rate = target_rps.load(Ordering::Relaxed);
                    let due = pacer.arrivals(scheduled_rate, elapsed);
                    for arrival in 0..due {
                        // When this read was due: arrivals are spread evenly
                        // across the time since the previous tick.
                        let intended = window_start
                            + elapsed.mul_f64((arrival + 1) as f64 / due as f64);
                        let phase = phase_rx.borrow().clone();
                        // A configured fault working-set shift applies throughout
                        // the fault, including an outage. Owner targeting is layered
                        // on top and is identical for every cache strategy.
                        let fault_phase = matches!(
                            phase.as_str(),
                            "overload" | "stopping_node" | "node_outage"
                        );
                        let key_offset = if fault_phase { fault_key_offset } else { 0 };
                        let current_ring = Arc::clone(&ring.read().unwrap());
                        let target_outage_primary = phase == "node_outage"
                            && outage_target.is_some_and(|(_, fraction)| keys.rng.random_bool(fraction));
                        let key = match (target_outage_primary, outage_target) {
                            (true, Some((primary, _))) => keys.next_for_primary(
                                &current_ring,
                                primary,
                                key_offset,
                                fault_phase,
                            ),
                            _ => keys.next(key_offset, fault_phase),
                        };
                        let placement = current_ring.placement_for(&key);
                        drop(current_ring);

                        let Ok(permit) = permits.clone().try_acquire_owned() else {
                            if target_rps.load(Ordering::Relaxed) == scheduled_rate {
                                stats.record_shed(placement.primary);
                            }
                            continue;
                        };
                        if target_rps.load(Ordering::Relaxed) != scheduled_rate {
                            drop(permit);
                            continue;
                        }
                        let primary = placement.primary;
                        let read = stats.begin_admitted_read(primary);
                        let client = clients[primary].clone();
                        let backup_client = clients[placement.backup].clone();
                        let stats = stats.clone();
                        let db = access.db.clone();
                        let l1 = nodes[primary].clone();
                        let backup = nodes[placement.backup].clone();
                        let policy = ReadPolicy {
                            has_backup: access.has_backup,
                            uses_leases: access.uses_leases,
                            cache_timeout_as_miss: access.cache_timeout_as_miss,
                            lease_wait: access.lease_wait,
                        };
                        let deadline = access.request_deadline;
                        let cache_timeout = access.cache_timeout;
                        reads.spawn(async move {
                            let started = Instant::now();
                            // Queueing inside the runner: from the tick that
                            // dispatched this read until it starts. The pacing
                            // batch (reads due earlier in the tick period) is
                            // not lag; it shows in the intended-time latency.
                            stats.record_start_delay(started.saturating_duration_since(now));
                            let path = HttpReadPath {
                                client: &client,
                                backup_client: &backup_client,
                                primary,
                                cache_timeout,
                                db: &db,
                                stats: &stats,
                                key: &key,
                                l1: &l1,
                                backup: &backup,
                            };
                            let mut report =
                                look_aside_read(&path, policy, started + deadline)
                                    .await;
                            // The read ends when the client has its value. The
                            // write-back to L1 follows and is counted separately.
                            let pending_fill = report.pending_fill.take();
                            read.finish_report_timed(
                                &report,
                                started.elapsed(),
                                intended.elapsed(),
                            );
                            if let Some((value, token)) = pending_fill {
                                let result = path.fill(value, token).await;
                                stats.record_fill(primary, result);
                            }
                            drop(permit);
                        });
                    }
                    // Release every finished read now. Joining one per loop
                    // pass let finished reads (and their memory) pile up
                    // whenever many completed at once.
                    while reads.try_join_next().is_some() {}
                    stats.unjoined_tasks.store(reads.len(), Ordering::Relaxed);
                }
                result = reads.join_next(), if !reads.is_empty() => {
                    let _ = result;
                }
            }
        }
    })
}

#[cfg(test)]
#[path = "workload_tests.rs"]
mod workload_tests;
