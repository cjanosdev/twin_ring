//! Disk-backed L2 replica store tests. Real files in a temporary folder;
//! no Cassandra, HTTP, Docker, or Tokio runtime.

use super::*;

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

#[test]
fn replica_values_are_stored_in_a_file_and_read_back_from_disk() {
    let mut store = DiskHotStore::temporary();
    assert!(store.replace_from(0, version(1), vec![entry("a", "alpha"), entry("b", "beta")]));

    // The values are in the snapshot file itself, not only in memory.
    let on_disk = fs::read_to_string(store.dir.join("primary-0.snap")).unwrap();
    assert!(on_disk.contains("alpha") && on_disk.contains("beta"));

    assert_eq!(store.get_from(0, "a"), Some("alpha".into()));
    assert_eq!(store.get_from(0, "b"), Some("beta".into()));
    assert_eq!(store.get_from(0, "missing"), None);
    assert_eq!(store.get_from(1, "a"), None);
}

#[test]
fn a_newer_snapshot_replaces_the_file_and_drops_keys_no_longer_hot() {
    let mut store = DiskHotStore::temporary();
    store.replace_from(0, version(1), vec![entry("old", "old-value")]);
    store.replace_from(2, version(1), vec![entry("z", "z-value")]);

    assert!(store.replace_from(0, version(2), vec![entry("new", "new-value")]));

    assert_eq!(store.get_from(0, "old"), None);
    assert_eq!(store.get_from(0, "new"), Some("new-value".into()));
    assert_eq!(store.get_from(2, "z"), Some("z-value".into()));
    let on_disk = fs::read_to_string(store.dir.join("primary-0.snap")).unwrap();
    assert!(!on_disk.contains("old-value"));
}

#[test]
fn an_older_or_repeated_snapshot_is_ignored() {
    let mut store = DiskHotStore::temporary();
    store.replace_from(0, version(5), vec![entry("current", "v5")]);

    assert!(!store.replace_from(0, version(4), vec![entry("stale", "v4")]));
    assert!(!store.replace_from(0, version(5), vec![entry("dup", "v5")]));

    assert_eq!(store.get_from(0, "current"), Some("v5".into()));
    assert_eq!(store.get_from(0, "stale"), None);
}

#[test]
fn opening_a_folder_removes_only_old_snapshot_files() {
    let first = DiskHotStore::temporary();
    let dir = first.dir.clone();
    fs::write(dir.join("primary-0.snap"), "left over").unwrap();
    fs::write(dir.join("primary-1.tmp"), "half written").unwrap();
    fs::write(dir.join("notes.txt"), "not ours").unwrap();

    let reopened = DiskHotStore::open(&dir).unwrap();

    assert!(!dir.join("primary-0.snap").exists());
    assert!(!dir.join("primary-1.tmp").exists());
    assert!(dir.join("notes.txt").exists());
    assert!(reopened.count_by_node().is_empty());
    drop(reopened);
    drop(first); // the temporary store deletes the folder
}

#[test]
fn clear_deletes_snapshot_files_and_counts() {
    let mut store = DiskHotStore::temporary();
    store.replace_from(0, version(1), vec![entry("a", "1"), entry("b", "2")]);
    store.replace_from(1, version(1), vec![entry("c", "3")]);
    assert_eq!(store.count_by_node(), HashMap::from([(0, 2), (1, 1)]));

    store.clear();

    assert!(store.count_by_node().is_empty());
    assert!(!store.dir.join("primary-0.snap").exists());
    assert!(!store.dir.join("primary-1.snap").exists());
}

#[test]
fn entries_from_reads_every_replica_of_one_primary() {
    let mut store = DiskHotStore::temporary();
    store.replace_from(0, version(1), vec![entry("a", "1"), entry("b", "22")]);

    let mut entries = store.entries_from(0);
    entries.sort_by(|left, right| left.key.cmp(&right.key));
    assert_eq!(entries, vec![entry("a", "1"), entry("b", "22")]);
    assert!(store.entries_from(1).is_empty());
}
