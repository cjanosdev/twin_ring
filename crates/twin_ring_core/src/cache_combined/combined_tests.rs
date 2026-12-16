//! Combined strategy unit tests.
//!
//! Pure in-memory tests: L1 expiry/promotion, fill leases, the L2 hot store,
//! and hot-key selection. No Cassandra, HTTP, Docker, or Tokio runtime.

use super::{CombinedCache, CombinedInner, CombinedLookup};
use crate::cache_backend::CacheBackend;
use crate::cache_dual_ring::{DualRing, ReplicateEntry, ReplicatePayload, SnapshotVersion};
use std::time::{Duration, Instant};

fn three_node_ring() -> DualRing {
    DualRing::new([0, 1, 2]).expect("three servers can form two rings")
}

fn version(sequence: u64) -> SnapshotVersion {
    SnapshotVersion {
        epoch_ms: 1,
        sequence,
    }
}

fn entry(key: &str, value: &str) -> ReplicateEntry {
    ReplicateEntry {
        key: key.into(),
        value: value.into(),
    }
}

/// The first experiment-style key whose placement matches `wanted`.
fn key_where(ring: &DualRing, wanted: impl Fn(usize, usize) -> bool) -> String {
    (0..10_000)
        .map(|n| format!("key{n}"))
        .find(|key| {
            let placement = ring.placement_for(key);
            wanted(placement.primary, placement.backup)
        })
        .expect("a three-node ring places some key this way")
}

#[test]
fn l1_second_and_eighth_reads_promote_ttl_from_the_original_fill_time() {
    let start = Instant::now();
    let mut cache = CombinedInner::new(2, Duration::from_secs(10));
    cache.put_at("key".into(), "value".into(), start);

    cache.get_at("key", start + Duration::from_secs(1));
    assert_eq!(
        cache.entries["key"].expires_at,
        start + Duration::from_secs(10)
    );
    cache.get_at("key", start + Duration::from_secs(2));
    assert_eq!(
        cache.entries["key"].expires_at,
        start + Duration::from_secs(20)
    );

    for second in 3..=8 {
        cache.get_at("key", start + Duration::from_secs(second));
    }
    assert_eq!(
        cache.entries["key"].expires_at,
        start + Duration::from_secs(40)
    );
}

#[test]
fn l1_reads_update_lru_order_and_capacity_evicts_the_oldest_key() {
    let start = Instant::now();
    let mut cache = CombinedInner::new(2, Duration::from_secs(10));
    cache.put_at("a".into(), "a".into(), start);
    cache.put_at("b".into(), "b".into(), start);
    cache.get_at("a", start + Duration::from_millis(1));
    cache.put_at("c".into(), "c".into(), start + Duration::from_millis(2));

    assert!(cache.entries.contains_key("a"));
    assert!(!cache.entries.contains_key("b"));
    assert!(cache.entries.contains_key("c"));
}

#[test]
fn l1_read_does_not_extend_an_entry_before_a_promotion_threshold() {
    let start = Instant::now();
    let mut cache = CombinedInner::new(1, Duration::from_secs(10));
    cache.put_at("key".into(), "value".into(), start);

    assert_eq!(
        cache.get_at("key", start + Duration::from_secs(9)),
        Some("value".into())
    );
    assert_eq!(cache.get_at("key", start + Duration::from_secs(10)), None);
}

#[test]
fn first_miss_gets_a_lease_and_a_second_miss_is_held() {
    let start = Instant::now();
    let mut cache = CombinedInner::new(1, Duration::from_secs(10));
    assert!(matches!(
        cache.lookup_or_acquire_at("key", start),
        CombinedLookup::LeaseGranted(_)
    ));
    assert_eq!(
        cache.lookup_or_acquire_at("key", start),
        CombinedLookup::LeaseHeld
    );
}

#[test]
fn only_the_current_lease_can_fill_and_then_read_as_a_hit() {
    let start = Instant::now();
    let mut cache = CombinedInner::new(1, Duration::from_secs(10));
    let CombinedLookup::LeaseGranted(lease) = cache.lookup_or_acquire_at("key", start) else {
        panic!("first miss grants")
    };
    assert!(cache.complete_fill_at(&lease, "value".into(), start + Duration::from_millis(1)));
    assert_eq!(
        cache.lookup_or_acquire_at("key", start + Duration::from_millis(2)),
        CombinedLookup::Hit("value".into())
    );
}

#[test]
fn expired_lease_can_be_replaced_but_cannot_fill_afterwards() {
    let start = Instant::now();
    let mut cache = CombinedInner::new(1, Duration::from_secs(10));
    let CombinedLookup::LeaseGranted(old) = cache.lookup_or_acquire_at("key", start) else {
        panic!("first miss grants")
    };
    let later = start + Duration::from_millis(501);
    let CombinedLookup::LeaseGranted(new) = cache.lookup_or_acquire_at("key", later) else {
        panic!("expired lease is replaced")
    };
    assert!(!cache.complete_fill_at(&old, "old".into(), later));
    assert!(cache.complete_fill_at(&new, "new".into(), later));
}

// ── L2 hot store ──────────────────────────────────────────────────────────────

#[test]
fn a_newer_snapshot_replaces_only_that_senders_previous_snapshot() {
    let mut cache = CombinedInner::new(10, Duration::from_secs(10));
    assert!(
        cache
            .hot_store
            .replace_from(0, version(1), vec![entry("a", "a1")])
    );
    assert!(
        cache
            .hot_store
            .replace_from(2, version(1), vec![entry("z", "z1")])
    );

    assert!(
        cache
            .hot_store
            .replace_from(0, version(2), vec![entry("b", "b2")])
    );

    // Node 0's old key is gone, its new key is present, node 2 is untouched.
    assert_eq!(cache.hot_store.get_from(0, "a"), None);
    assert_eq!(cache.hot_store.get_from(0, "b"), Some("b2".into()));
    assert_eq!(cache.hot_store.get_from(2, "z"), Some("z1".into()));
}

#[test]
fn an_older_or_repeated_snapshot_cannot_restore_stale_replicas() {
    let mut cache = CombinedInner::new(10, Duration::from_secs(10));
    assert!(
        cache
            .hot_store
            .replace_from(0, version(5), vec![entry("new", "v5")])
    );

    // A delayed older POST, and a duplicate of the current one, are both ignored.
    assert!(
        !cache
            .hot_store
            .replace_from(0, version(4), vec![entry("old", "v4")])
    );
    assert!(
        !cache
            .hot_store
            .replace_from(0, version(5), vec![entry("dup", "v5")])
    );

    assert_eq!(cache.hot_store.get_from(0, "old"), None);
    assert_eq!(cache.hot_store.get_from(0, "dup"), None);
    assert_eq!(cache.hot_store.get_from(0, "new"), Some("v5".into()));
}

#[test]
fn only_the_designated_backup_promotes_a_replica() {
    let ring = three_node_ring();
    let start = Instant::now();
    let key = key_where(&ring, |primary, backup| primary == 0 && backup == 1);

    // Give the same snapshot to the designated backup (1) and to a bystander (2).
    let mut backup = CombinedInner::new(10, Duration::from_secs(10));
    let mut bystander = CombinedInner::new(10, Duration::from_secs(10));
    for node in [&mut backup, &mut bystander] {
        node.hot_store
            .replace_from(0, version(1), vec![entry(&key, "value")]);
    }

    assert_eq!(
        backup.l2_lookup_at(&key, 1, &ring, start),
        Some("value".into())
    );
    assert_eq!(bystander.l2_lookup_at(&key, 2, &ring, start), None);
    assert!(!bystander.entries.contains_key(&key));
}

#[test]
fn a_promoted_replica_is_a_new_cold_fill_of_only_the_requested_key() {
    let ring = three_node_ring();
    let start = Instant::now();
    let requested = key_where(&ring, |primary, backup| primary == 0 && backup == 1);
    let mut cache = CombinedInner::new(10, Duration::from_secs(10));
    cache.hot_store.replace_from(
        0,
        version(1),
        vec![entry(&requested, "requested"), entry("sibling", "sibling")],
    );

    assert_eq!(
        cache.l2_lookup_at(&requested, 1, &ring, start),
        Some("requested".into())
    );

    // Promotion copies one key, not the whole snapshot.
    assert!(!cache.entries.contains_key("sibling"));
    // It starts a fresh T lifetime from the promotion time; the promoting read
    // counts as its first hit, so it is still in the 0–1 (Cold) class.
    let promoted = &cache.entries[&requested];
    assert_eq!(promoted.filled_at, start);
    assert_eq!(promoted.expires_at, start + Duration::from_secs(10));
    assert_eq!(promoted.access_count, 1);
    // The replica stays in L2; promotion does not consume it.
    assert_eq!(
        cache.hot_store.get_from(0, &requested),
        Some("requested".into())
    );
}

#[test]
fn an_l2_miss_returns_none_and_fills_nothing() {
    let ring = three_node_ring();
    let start = Instant::now();
    let key = key_where(&ring, |primary, backup| primary == 0 && backup == 1);
    let mut cache = CombinedInner::new(10, Duration::from_secs(10));

    assert_eq!(cache.l2_lookup_at(&key, 1, &ring, start), None);
    assert!(cache.entries.is_empty());
}

// ── Hot-key selection for replication ────────────────────────────────────────

#[test]
fn hot_key_selection_picks_owned_live_keys_by_access_count() {
    let ring = three_node_ring();
    // top_k_hot reads the real clock, so fill relative to now.
    let now = Instant::now();
    let owned: Vec<String> = (0..10_000)
        .map(|n| format!("key{n}"))
        .filter(|key| ring.placement_for(key).primary == 0)
        .take(3)
        .collect();
    let foreign = key_where(&ring, |primary, _| primary != 0);
    let mut cache = CombinedInner::new(10, Duration::from_secs(10));

    for key in owned.iter().chain([&foreign]) {
        cache.put_at(key.clone(), format!("v-{key}"), now);
    }
    // owned[1] and the foreign key are read 3 times; owned[0] and owned[2] once.
    for _ in 0..3 {
        cache.get_at(&owned[1], now);
        cache.get_at(&foreign, now);
    }
    cache.get_at(&owned[0], now);
    cache.get_at(&owned[2], now);

    let hot: Vec<String> = cache
        .top_k_hot(0.5, 0, &ring)
        .into_iter()
        .map(|e| e.key)
        .collect();

    // Hottest owned key first; the foreign key is never sent even though it is
    // hotter; the tie between owned[0] and owned[2] breaks by key order; 50% of 3 owned
    // keys rounds up to 2.
    let mut tied = [owned[0].clone(), owned[2].clone()];
    tied.sort();
    assert_eq!(hot, vec![owned[1].clone(), tied[0].clone()]);
}

#[test]
fn hot_key_selection_skips_expired_entries() {
    let ring = three_node_ring();
    let key = key_where(&ring, |primary, _| primary == 0);
    let long_ago = Instant::now()
        .checked_sub(Duration::from_secs(60))
        .expect("the monotonic clock is at least a minute past its origin");
    let mut cache = CombinedInner::new(10, Duration::from_secs(10));
    cache.put_at(key, "value".into(), long_ago);

    assert!(cache.top_k_hot(1.0, 0, &ring).is_empty());
}

// ── Public API ────────────────────────────────────────────────────────────────

#[test]
fn clear_empties_both_l1_and_the_l2_hot_store() {
    let dir = std::env::temp_dir().join(format!("twinring-combined-clear-{}", std::process::id()));
    let cache = CombinedCache::new(
        Duration::from_secs(10),
        10,
        0.05,
        1,
        three_node_ring(),
        &dir,
    )
    .unwrap();
    cache.put("l1-key".into(), "value".into());
    cache.receive_replicate(ReplicatePayload {
        from_node: 0,
        version: version(1),
        entries: vec![entry("replica", "value")],
    });

    assert_eq!(cache.clear(), 1);
    assert_eq!(cache.live_len(), 0);
    assert!(cache.replicas_from(0).is_empty());
    assert!(!dir.join("primary-0.snap").exists());
    drop(cache);
    std::fs::remove_dir_all(&dir).unwrap();
}
