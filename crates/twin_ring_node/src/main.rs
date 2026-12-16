use actix_web::{App, HttpRequest, HttpResponse, HttpServer, Responder, web};
use anyhow::Result;
use clap::Parser;
use hdrhistogram::Histogram;
use serde_json::json;
use std::collections::BTreeMap;
use std::env;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use twin_ring_core::{
    CacheBackend, CombinedCache, CombinedLease, CombinedLookup, CsvLogger, DualRing, DualRingCache,
    Lease, LeaseLookup, LeasedCache, LruCache, ReplicatePayload, ReplicateStats, TtlTieredCache,
};

// ============================================================
// CLI args
// ============================================================

#[derive(Parser, Debug)]
struct Args {
    #[arg(long, default_value_t = 8080)]
    port: u16,

    /// Dedicated listener for metrics. It has its own HTTP worker so metrics
    /// remain observable when the request-serving listener is saturated.
    #[arg(long, default_value_t = 9080)]
    metrics_port: u16,

    /// How long (in seconds) a cached value stays valid before expiring
    #[arg(long, default_value_t = 10)]
    ttl: u64,

    /// Maximum number of entries the LRU cache will hold.
    /// Set to ~1/3 of the total keyspace so the cache cannot absorb both
    /// native keys AND foreign keys when a peer node goes down.
    #[arg(long, default_value_t = 35_000)]
    max_entries: usize,

    /// Optional per-cache-operation CSV log. Omit this during experiments: it
    /// synchronously flushes every cache get and put and changes the workload.
    #[arg(long)]
    log: Option<String>,

    /// Cache backend strategy: lru | dual-ring | ttl-tiered | leased
    #[arg(long, default_value = "lru")]
    cache_strategy: String,

    /// (dual-ring only) How often to replicate hot keys to backup nodes, in seconds
    #[arg(long, default_value_t = 5)]
    replicate_interval: u64,

    /// (dual-ring and combined) Share of this node's own live keys, hottest
    /// first, copied to their backups each interval. 0.05 = the top 5%.
    #[arg(long, default_value_t = 0.05)]
    hot_fraction: f64,

    /// (dual-ring and combined) Folder for replicas received from other nodes.
    /// Point this at an SSD on a VM. Defaults to `<temp dir>/twinring-hot-store-<port>`.
    #[arg(long)]
    hot_store_dir: Option<std::path::PathBuf>,
}

impl Args {
    fn hot_store_dir(&self) -> std::path::PathBuf {
        self.hot_store_dir
            .clone()
            .unwrap_or_else(|| env::temp_dir().join(format!("twinring-hot-store-{}", self.port)))
    }
}

// ============================================================
// NodeStats — per-node metrics collected on every GET request.
//
// Rust concept: AtomicU64
//   A counter that many threads can increment simultaneously without
//   needing a Mutex. Each fetch_add() is a single CPU instruction.
//   Ordering::Relaxed means "I don't care about ordering relative
//   to other memory operations — I just need the count to be correct
//   eventually." This is the right choice for simple event counters.
//
// HDR histograms retain precise percentile information in bounded memory.
// ============================================================

struct ActiveOperations {
    next_id: AtomicU64,
    started: Mutex<BTreeMap<u64, Instant>>,
}

impl ActiveOperations {
    fn begin(&self) -> ActiveOperation<'_> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.started.lock().unwrap().insert(id, Instant::now());
        ActiveOperation {
            operations: self,
            id,
        }
    }

    fn snapshot(&self) -> (usize, Option<u64>) {
        let started = self.started.lock().unwrap();
        let oldest = started
            .values()
            .map(|at| at.elapsed().as_micros() as u64)
            .max();
        (started.len(), oldest)
    }
}

impl Default for ActiveOperations {
    fn default() -> Self {
        Self {
            next_id: AtomicU64::new(0),
            started: Mutex::new(BTreeMap::new()),
        }
    }
}

struct ActiveOperation<'a> {
    operations: &'a ActiveOperations,
    id: u64,
}

impl Drop for ActiveOperation<'_> {
    fn drop(&mut self) {
        self.operations.started.lock().unwrap().remove(&self.id);
    }
}

pub struct NodeStats {
    // ---- Cache-level results ----
    /// Requests answered from the cache (L1 or a level-2 replica).
    hits: AtomicU64,
    /// Hits served by the normal level-1 cache path.
    l1_hits: AtomicU64,
    /// Hits served from a level-2 replica through `/backup`.
    l2_hits: AtomicU64,
    /// `/get` lookups that missed L1; the client then reads the database.
    misses: AtomicU64,
    /// `/backup` requests whose level-2 replica was absent.
    backup_misses: AtomicU64,
    /// Leased/combined `/get` lookups told to wait because another client
    /// holds the fill lease for that key. Not counted in `misses`: a waiting
    /// client is re-checking, not causing another database read.
    lease_held: AtomicU64,
    /// Values the client installed with `/fill` after its database read.
    cache_fills: AtomicU64,
    /// Fills refused because the client's lease had expired or been replaced.
    fills_rejected: AtomicU64,

    // ---- Latency samples ----
    /// Handler latency for every `/get` and `/backup` (µs). The node never
    /// waits on the database, so this is pure cache work.
    cache_latencies_us: Mutex<Histogram<u64>>,
    /// Operations that entered a handler but have not yet completed.
    active_requests: ActiveOperations,
}

impl NodeStats {
    fn new() -> Self {
        NodeStats {
            hits: AtomicU64::new(0),
            l1_hits: AtomicU64::new(0),
            l2_hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            backup_misses: AtomicU64::new(0),
            lease_held: AtomicU64::new(0),
            cache_fills: AtomicU64::new(0),
            fills_rejected: AtomicU64::new(0),
            cache_latencies_us: Mutex::new(Histogram::new(3).expect("valid histogram")),
            active_requests: ActiveOperations::default(),
        }
    }

    fn record_l1_hit(&self, latency_us: u128) {
        self.hits.fetch_add(1, Ordering::Relaxed);
        self.l1_hits.fetch_add(1, Ordering::Relaxed);
        record_latency(&self.cache_latencies_us, latency_us);
    }

    fn record_l2_hit(&self, latency_us: u128) {
        self.hits.fetch_add(1, Ordering::Relaxed);
        self.l2_hits.fetch_add(1, Ordering::Relaxed);
        record_latency(&self.cache_latencies_us, latency_us);
    }

    fn record_miss(&self, latency_us: u128) {
        self.misses.fetch_add(1, Ordering::Relaxed);
        record_latency(&self.cache_latencies_us, latency_us);
    }

    fn record_lease_held(&self, latency_us: u128) {
        self.lease_held.fetch_add(1, Ordering::Relaxed);
        record_latency(&self.cache_latencies_us, latency_us);
    }

    fn record_backup_miss(&self, latency_us: u128) {
        self.backup_misses.fetch_add(1, Ordering::Relaxed);
        record_latency(&self.cache_latencies_us, latency_us);
    }

    fn record_fill(&self, installed: bool) {
        if installed {
            self.cache_fills.fetch_add(1, Ordering::Relaxed);
        } else {
            self.fills_rejected.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn begin_request(&self) -> ActiveOperation<'_> {
        self.active_requests.begin()
    }

    /// Build a JSON snapshot of the current window and reset everything to zero.
    ///
    /// Rust concept: .swap(0, Ordering::Relaxed)
    ///   Atomically reads the current value AND sets it to 0 in one step.
    ///   Returns the value that was there before the swap.
    fn snapshot_and_reset(&self) -> serde_json::Value {
        // Swap the bounded histogram. A delayed metrics poll does not create
        // an unbounded vector or a later sort pause.
        let cache_lats = std::mem::replace(
            &mut *self.cache_latencies_us.lock().unwrap(),
            Histogram::new(3).expect("valid histogram"),
        );
        let (active_requests, oldest_request_age_us) = self.active_requests.snapshot();

        json!({
            "hits":           self.hits.swap(0, Ordering::Relaxed),
            "l1_hits":        self.l1_hits.swap(0, Ordering::Relaxed),
            "l2_hits":        self.l2_hits.swap(0, Ordering::Relaxed),
            "misses":         self.misses.swap(0, Ordering::Relaxed),
            "backup_misses":  self.backup_misses.swap(0, Ordering::Relaxed),
            "lease_held":     self.lease_held.swap(0, Ordering::Relaxed),
            "cache_fills":    self.cache_fills.swap(0, Ordering::Relaxed),
            "fills_rejected": self.fills_rejected.swap(0, Ordering::Relaxed),
            "active_requests": active_requests,
            "oldest_request_age_us": oldest_request_age_us,
            "cache_p50_us": percentile(&cache_lats, 0.50),
            "cache_p99_us": percentile(&cache_lats, 0.99),
        })
    }
}

fn record_latency(histogram: &Mutex<Histogram<u64>>, latency_us: u128) {
    histogram
        .lock()
        .unwrap()
        .record(u64::try_from(latency_us).unwrap_or(u64::MAX).max(1))
        .expect("auto-resizing histogram");
}

/// p = 0.99 → p99, p = 0.50 → median (p50). Zero when nothing was recorded.
fn percentile(lats: &Histogram<u64>, p: f64) -> u64 {
    (!lats.is_empty())
        .then(|| lats.value_at_quantile(p))
        .unwrap_or(0)
}

// ============================================================
// HTTP handlers
//
// Look-aside: this node never reads the database. It answers from its cache,
// and the client reads Cassandra on a miss, then sends the value back with
// `POST /fill/{key}`.
// ============================================================

/// Header carrying a leased/combined fill lease between node and client.
const LEASE_HEADER: &str = "x-lease-token";

async fn hello() -> impl Responder {
    HttpResponse::Ok().body("TwinRing node alive!")
}

/// GET /strategy
///
/// Reports which cache backend this node is actually running.
///
/// Experiment binaries call this during preflight to verify the cluster matches
/// the strategy they were asked to measure. Without it, running `--strategy
/// dual-ring` against nodes started as `lru` silently produces LRU results
/// labeled "dual-ring".
///
/// Deliberately separate from `GET /stats`: that endpoint drains and resets the
/// counters, so a preflight check against it would discard the first window of
/// every run. This handler has no side effects.
async fn strategy(cache_strategy: web::Data<Arc<String>>) -> impl Responder {
    HttpResponse::Ok().json(serde_json::json!({ "strategy": cache_strategy.as_str() }))
}

/// GET /stats
///
/// Returns a JSON snapshot of this window's cache metrics, then resets all
/// counters so the next poll gets a clean window. Database metrics are
/// measured by the client, which is the only component that reads Cassandra.
async fn stats(node_stats: web::Data<Arc<NodeStats>>) -> impl Responder {
    // Keep this endpoint independent of the cache mutex. In particular, LRU's
    // live_len() scans the cache while holding that mutex; including it here
    // turns an overloaded metrics probe into an additional source of blocking.
    HttpResponse::Ok().json(node_stats.snapshot_and_reset())
}

/// Clear one node's cache for the explicitly labeled cache-flush experiment.
async fn flush(cache: web::Data<Arc<dyn CacheBackend>>) -> impl Responder {
    let cleared = cache.clear();
    HttpResponse::Ok().json(serde_json::json!({ "cleared_entries": cleared }))
}

/// What one L1 lookup found.
enum L1Lookup {
    Hit(String),
    /// Miss: the client reads the database. `Some(token)` means this client
    /// holds the fill lease (leased/combined) and must send it with the fill.
    Miss(Option<u64>),
    /// Another client holds the fill lease: wait and ask again.
    LeaseHeld,
}

/// GET /get/{key}
///
/// - 200 + value: L1 hit.
/// - 404: miss. The client reads the database and sends the value back with
///   `POST /fill/{key}`. For leased/combined the 404 carries `x-lease-token`.
/// - 409: another client is already filling this key; wait and ask again.
async fn get(
    key: web::Path<String>,
    cache: web::Data<Arc<dyn CacheBackend>>,
    leased_cache: web::Data<Option<Arc<LeasedCache>>>,
    combined_cache: web::Data<Option<Arc<CombinedCache>>>,
    node_stats: web::Data<Arc<NodeStats>>,
) -> impl Responder {
    let _request = node_stats.begin_request();
    let started = Instant::now();
    let lookup = if let Some(leased) = leased_cache.get_ref().as_ref() {
        match leased.lookup_or_acquire(&key) {
            LeaseLookup::Hit(value) => L1Lookup::Hit(value),
            LeaseLookup::LeaseGranted(lease) => L1Lookup::Miss(Some(lease.token())),
            LeaseLookup::LeaseHeld => L1Lookup::LeaseHeld,
        }
    } else if let Some(combined) = combined_cache.get_ref().as_ref() {
        match combined.lookup_or_acquire(&key) {
            CombinedLookup::Hit(value) => L1Lookup::Hit(value),
            CombinedLookup::LeaseGranted(lease) => L1Lookup::Miss(Some(lease.token())),
            CombinedLookup::LeaseHeld => L1Lookup::LeaseHeld,
        }
    } else {
        cache.get(&key).map_or(L1Lookup::Miss(None), L1Lookup::Hit)
    };

    let elapsed_us = started.elapsed().as_micros();
    match lookup {
        L1Lookup::Hit(value) => {
            node_stats.record_l1_hit(elapsed_us);
            HttpResponse::Ok().body(value)
        }
        L1Lookup::Miss(token) => {
            node_stats.record_miss(elapsed_us);
            let mut response = HttpResponse::NotFound();
            if let Some(token) = token {
                response.insert_header((LEASE_HEADER, token.to_string()));
            }
            response.finish()
        }
        L1Lookup::LeaseHeld => {
            node_stats.record_lease_held(elapsed_us);
            HttpResponse::Conflict().body("cache fill in progress")
        }
    }
}

/// GET /backup/{key}
///
/// The client calls this only when it cannot reach the key's L1 primary, and
/// only for strategies with level-2 replicas (dual-ring, combined). A replica
/// held by this node — as the key's designated backup — is promoted into L1
/// and returned (200). Otherwise 404: the client reads the database and does
/// not cache the value anywhere.
async fn get_backup(
    key: web::Path<String>,
    dual_ring: web::Data<Option<Arc<DualRingCache>>>,
    combined: web::Data<Option<Arc<CombinedCache>>>,
    node_stats: web::Data<Arc<NodeStats>>,
) -> impl Responder {
    let _request = node_stats.begin_request();
    let started = Instant::now();
    let replica = if let Some(dual_ring) = dual_ring.get_ref().as_ref() {
        dual_ring.get_from_backup(&key)
    } else if let Some(combined) = combined.get_ref().as_ref() {
        combined.get_from_backup(&key)
    } else {
        None
    };
    match replica {
        Some(value) => {
            node_stats.record_l2_hit(started.elapsed().as_micros());
            HttpResponse::Ok().body(value)
        }
        None => {
            node_stats.record_backup_miss(started.elapsed().as_micros());
            HttpResponse::NotFound().finish()
        }
    }
}

/// Read and parse the optional lease token header.
fn lease_token(request: &HttpRequest) -> Result<Option<u64>, HttpResponse> {
    match request.headers().get(LEASE_HEADER) {
        None => Ok(None),
        Some(value) => value
            .to_str()
            .ok()
            .and_then(|text| text.parse().ok())
            .map(Some)
            .ok_or_else(|| HttpResponse::BadRequest().body("invalid lease token")),
    }
}

/// POST /fill/{key}  (body = value the client read from the database)
///
/// Leased/combined require the lease token from the 404; a stale token is
/// refused with 409 so a slow client cannot overwrite a newer fill. Other
/// strategies install the value directly.
async fn fill(
    request: HttpRequest,
    key: web::Path<String>,
    body: String,
    cache: web::Data<Arc<dyn CacheBackend>>,
    leased_cache: web::Data<Option<Arc<LeasedCache>>>,
    combined_cache: web::Data<Option<Arc<CombinedCache>>>,
    node_stats: web::Data<Arc<NodeStats>>,
) -> impl Responder {
    let token = match lease_token(&request) {
        Ok(token) => token,
        Err(response) => return response,
    };
    let key = key.into_inner();
    let installed = if let Some(leased) = leased_cache.get_ref().as_ref() {
        let Some(token) = token else {
            return HttpResponse::BadRequest().body("leased fills require a lease token");
        };
        leased.complete_fill(&Lease::from_token(key, token), body)
    } else if let Some(combined) = combined_cache.get_ref().as_ref() {
        let Some(token) = token else {
            return HttpResponse::BadRequest().body("combined fills require a lease token");
        };
        combined.complete_fill(&CombinedLease::from_token(key, token), body)
    } else {
        cache.put(key, body);
        true
    };
    node_stats.record_fill(installed);
    if installed {
        HttpResponse::Ok().finish()
    } else {
        HttpResponse::Conflict().body("fill lease expired or replaced")
    }
}

/// POST /abandon/{key}
///
/// Leased/combined: release the caller's lease after its database read failed,
/// so a waiting client can take over immediately instead of after expiry.
async fn abandon(
    request: HttpRequest,
    key: web::Path<String>,
    leased_cache: web::Data<Option<Arc<LeasedCache>>>,
    combined_cache: web::Data<Option<Arc<CombinedCache>>>,
) -> impl Responder {
    let Ok(Some(token)) = lease_token(&request) else {
        return HttpResponse::BadRequest().body("abandon requires a lease token");
    };
    let key = key.into_inner();
    if let Some(leased) = leased_cache.get_ref().as_ref() {
        leased.abandon_fill(&Lease::from_token(key, token));
    } else if let Some(combined) = combined_cache.get_ref().as_ref() {
        combined.abandon_fill(&CombinedLease::from_token(key, token));
    }
    HttpResponse::Ok().finish()
}

/// POST /put/{key}  (request body = value string)
async fn put(
    key: web::Path<String>,
    body: String,
    cache: web::Data<Arc<dyn CacheBackend>>,
) -> impl Responder {
    cache.put(key.to_string(), body);
    HttpResponse::Ok().finish()
}

/// DELETE /delete/{key}
async fn delete(key: web::Path<String>, cache: web::Data<Arc<dyn CacheBackend>>) -> impl Responder {
    if cache.delete(&key) {
        HttpResponse::Ok().finish()
    } else {
        HttpResponse::NotFound().finish()
    }
}

/// POST /replicate  (dual-ring and combined only)
///
/// Peer nodes POST their top-K hot keys here. Replaces the hot store for the
/// sender atomically. Returns 404 if neither dual-ring nor combined is active.
async fn replicate(
    body: web::Json<ReplicatePayload>,
    dual_ring: web::Data<Option<Arc<DualRingCache>>>,
    combined: web::Data<Option<Arc<CombinedCache>>>,
) -> impl Responder {
    let payload = body.into_inner();
    if let Some(cache) = dual_ring.as_ref() {
        cache.receive_replicate(payload);
        return HttpResponse::Ok().finish();
    }
    if let Some(cache) = combined.as_ref() {
        cache.receive_replicate(payload);
        return HttpResponse::Ok().finish();
    }
    HttpResponse::NotFound().body("replication not active for this strategy")
}

/// GET /replicate-stats  (dual-ring only)
///
/// Returns a JSON snapshot of the hot store and top hot keys.
/// Used by the experiment binary to verify replication arrived before fault injection.
/// Returns 404 for non-dual-ring strategies.
async fn replicate_stats_handler(
    dual_ring: web::Data<Option<Arc<DualRingCache>>>,
) -> impl Responder {
    if let Some(cache) = dual_ring.as_ref() {
        let stats: ReplicateStats = cache.replicate_stats();
        return HttpResponse::Ok().json(stats);
    }
    HttpResponse::NotFound().body("replicate-stats not available for this strategy")
}

/// GET /replicas/{primary}
///
/// Used only by the experiment controller during a planned failure
/// reconfiguration. It reads the in-memory stand-in for the backup SSD tier;
/// the controller copies these selected hot values to their new L1 owners.
async fn replicas_from_handler(
    primary: web::Path<usize>,
    dual_ring: web::Data<Option<Arc<DualRingCache>>>,
    combined: web::Data<Option<Arc<CombinedCache>>>,
) -> impl Responder {
    if let Some(cache) = dual_ring.get_ref().as_ref() {
        return HttpResponse::Ok().json(cache.replicas_from(*primary));
    }
    if let Some(cache) = combined.get_ref().as_ref() {
        return HttpResponse::Ok().json(cache.replicas_from(*primary));
    }
    HttpResponse::NotFound().body("replicas are only available for dual-ring")
}

/// POST /ring-members
///
/// Install a new, coordinated membership view on a healthy dual-ring node.
/// The experiment controller sends this before it begins routing workers with
/// the matching ring. This endpoint changes placement only; it does not erase
/// the node's L1 cache or its received L2 replicas.
async fn replace_ring_members(
    body: web::Json<serde_json::Value>,
    dual_ring: web::Data<Option<Arc<DualRingCache>>>,
    combined: web::Data<Option<Arc<CombinedCache>>>,
) -> impl Responder {
    let Some(members) = body["members"].as_array().and_then(|members| {
        members
            .iter()
            .map(|member| member.as_u64().and_then(|member| member.try_into().ok()))
            .collect::<Option<Vec<usize>>>()
    }) else {
        return HttpResponse::BadRequest().body("members must be an array of server indexes");
    };
    let Some(ring) = DualRing::new(members.clone()) else {
        return HttpResponse::BadRequest().body("a ring requires at least two distinct members");
    };

    let result = if let Some(cache) = dual_ring.get_ref().as_ref() {
        cache.replace_ring(ring)
    } else if let Some(cache) = combined.get_ref().as_ref() {
        cache.replace_ring(ring)
    } else {
        return HttpResponse::NotFound().body("ring reconfiguration is not available");
    };
    match result {
        Ok(()) => HttpResponse::Ok().json(json!({ "members": members })),
        Err(message) => HttpResponse::BadRequest().body(message),
    }
}

// ============================================================
// Entry point
// ============================================================

#[actix_web::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let hot_store_dir = args.hot_store_dir();

    let logger = args.log.as_deref().map(CsvLogger::new);

    // Build the cache backend.
    // For dual-ring and combined we keep typed Arcs so the /replicate handler
    // can call receive_replicate() without downcasting through the trait object.
    // CACHE_STRATEGY env var overrides --cache-strategy CLI flag.
    // This lets docker-compose inject the strategy without editing the compose file.
    let cache_strategy = env::var("CACHE_STRATEGY").unwrap_or(args.cache_strategy);

    let dual_ring_cache: Option<Arc<DualRingCache>>;
    let combined_cache: Option<Arc<CombinedCache>>;
    let leased_cache: Option<Arc<LeasedCache>>;
    let cache: Arc<dyn CacheBackend> = match cache_strategy.as_str() {
        "lru" => {
            dual_ring_cache = None;
            combined_cache = None;
            leased_cache = None;
            Arc::new(LruCache::new(
                Duration::from_secs(args.ttl),
                args.max_entries,
                logger,
            ))
        }
        "dual-ring" => {
            let server_index = env::var("NODE_INDEX")
                .expect("dual-ring requires NODE_INDEX")
                .parse()
                .expect("NODE_INDEX must be a zero-based integer");
            // `CLUSTER_MEMBERS` is the membership snapshot shared with clients
            // and peers, for example `0,2` after node 1 is removed. Keep the
            // older count setting as a default for the existing 3-node compose
            // experiment while it is migrated.
            let members: Vec<usize> = match env::var("CLUSTER_MEMBERS") {
                Ok(raw) => raw
                    .split(',')
                    .map(str::trim)
                    .filter(|part| !part.is_empty())
                    .map(|part| {
                        part.parse()
                            .expect("CLUSTER_MEMBERS must contain comma-separated integers")
                    })
                    .collect(),
                Err(_) => {
                    let server_count = env::var("CLUSTER_SIZE")
                        .unwrap_or_else(|_| "3".to_string())
                        .parse()
                        .expect("CLUSTER_SIZE must be an integer");
                    (0..server_count).collect()
                }
            };
            let ring = DualRing::new(members)
                .expect("dual-ring requires at least two distinct cache servers");
            let c = Arc::new(
                DualRingCache::new(
                    Duration::from_secs(args.ttl),
                    args.max_entries,
                    args.hot_fraction,
                    server_index,
                    ring,
                    &hot_store_dir,
                )
                .expect("cannot open the hot-store folder"),
            );
            c.spawn_replication_task(Duration::from_secs(args.replicate_interval));
            dual_ring_cache = Some(Arc::clone(&c));
            combined_cache = None;
            leased_cache = None;
            c
        }
        "ttl-tiered" => {
            dual_ring_cache = None;
            combined_cache = None;
            leased_cache = None;
            Arc::new(TtlTieredCache::new(
                Duration::from_secs(args.ttl),
                args.max_entries,
            ))
        }
        "leased" => {
            dual_ring_cache = None;
            combined_cache = None;
            let c = Arc::new(LeasedCache::new(
                Duration::from_secs(args.ttl),
                args.max_entries,
            ));
            leased_cache = Some(Arc::clone(&c));
            c
        }
        "combined" => {
            let server_index = env::var("NODE_INDEX")
                .expect("combined requires NODE_INDEX")
                .parse()
                .expect("NODE_INDEX must be an integer");
            let server_count: usize = env::var("CLUSTER_SIZE")
                .unwrap_or_else(|_| "3".into())
                .parse()
                .expect("CLUSTER_SIZE must be an integer");
            let c = Arc::new(
                CombinedCache::new(
                    Duration::from_secs(args.ttl),
                    args.max_entries,
                    args.hot_fraction,
                    server_index,
                    DualRing::new(0..server_count).expect("combined requires at least two servers"),
                    &hot_store_dir,
                )
                .expect("cannot open the hot-store folder"),
            );
            c.spawn_replication_task(Duration::from_secs(args.replicate_interval));
            dual_ring_cache = None;
            combined_cache = Some(Arc::clone(&c));
            leased_cache = None;
            c
        }
        other => panic!(
            "Unknown cache strategy: {other}. Valid values: lru | dual-ring | ttl-tiered | leased | combined"
        ),
    };
    let node_stats = Arc::new(NodeStats::new());
    // No extra Arc here: `web::Data` is already an Arc internally, and actix
    // resolves app_data by exact type. Wrapping these in Arc registers
    // `web::Data<Arc<Option<..>>>`, which never matches the handlers'
    // `web::Data<Option<..>>` — the extractor then fails and every /replicate
    // request 500s.
    let dual_ring_data: Option<Arc<DualRingCache>> = dual_ring_cache;
    let combined_data: Option<Arc<CombinedCache>> = combined_cache;
    let leased_data: Option<Arc<LeasedCache>> = leased_cache;
    // Served by GET /strategy so experiments can verify the cluster matches what
    // they were asked to measure.
    let strategy_data: Arc<String> = Arc::new(cache_strategy.clone());

    println!(
        "🚀 TwinRing node starting on port {} (metrics port {}, strategy={}, TTL={}s, max_entries={})",
        args.port, args.metrics_port, cache_strategy, args.ttl, args.max_entries
    );

    let metrics_stats = Arc::clone(&node_stats);
    let metrics_server = HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(Arc::clone(&metrics_stats)))
            .route("/stats", web::get().to(stats))
    })
    .workers(1)
    .backlog(128)
    .bind(("0.0.0.0", args.metrics_port))?
    .run();

    let data_server = HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(Arc::clone(&cache)))
            .app_data(web::Data::new(node_stats.clone()))
            .app_data(web::Data::new(dual_ring_data.clone()))
            .app_data(web::Data::new(combined_data.clone()))
            .app_data(web::Data::new(leased_data.clone()))
            .app_data(web::Data::new(Arc::clone(&strategy_data)))
            .route("/", web::get().to(hello))
            .route("/strategy", web::get().to(strategy))
            .route("/stats", web::get().to(stats))
            .route("/flush", web::post().to(flush))
            .route("/get/{key}", web::get().to(get))
            .route("/backup/{key}", web::get().to(get_backup))
            .route("/fill/{key}", web::post().to(fill))
            .route("/abandon/{key}", web::post().to(abandon))
            .route("/put/{key}", web::post().to(put))
            .route("/delete/{key}", web::delete().to(delete))
            .route("/replicate", web::post().to(replicate))
            .route("/replicate-stats", web::get().to(replicate_stats_handler))
            .route("/replicas/{primary}", web::get().to(replicas_from_handler))
            .route("/ring-members", web::post().to(replace_ring_members))
    })
    .workers(num_cpus::get())
    .backlog(2048)
    .max_connections(100_000)
    .max_connection_rate(250_000)
    .keep_alive(actix_web::http::KeepAlive::Os)
    .bind(("0.0.0.0", args.port))?
    .run();

    tokio::try_join!(metrics_server, data_server)?;
    Ok(())
}
