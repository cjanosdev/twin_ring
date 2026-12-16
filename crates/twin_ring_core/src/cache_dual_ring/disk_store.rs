//! Level-2 replica store kept on disk (SSD), shared by dual-ring and combined.
//!
//! Cache servers keep RAM for their own L1 data, so replicas from other
//! servers live in files. RAM holds only a small index per snapshot: each key
//! and where its value sits in the file. A value is read from disk only when a
//! client asks this server for it as a backup.
//!
//! Each L1 primary that sends replicas gets one file, rewritten in full on
//! every replication tick (a snapshot, not a merge). The new file is written
//! under a temporary name and then renamed over the old one, so a reader never
//! sees a half-written snapshot.
//!
//! Note: the operating system may still serve recently read file pages from
//! its own memory cache, as it would for any SSD-backed store.

use super::{NodeId, ReplicateEntry, SnapshotVersion};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

/// Where one value sits inside a snapshot file.
#[derive(Clone, Copy)]
struct ValueLocation {
    offset: u64,
    len: u32,
}

/// One primary's current snapshot: its version, the open file, and the index.
struct DiskSnapshot {
    version: SnapshotVersion,
    file: File,
    index: HashMap<String, ValueLocation>,
}

pub(crate) struct DiskHotStore {
    dir: PathBuf,
    by_node: HashMap<NodeId, DiskSnapshot>,
    /// Temporary stores (used by tests) delete their whole folder when dropped.
    remove_dir_on_drop: bool,
}

impl DiskHotStore {
    /// Open a store in `dir`, creating the folder if needed.
    ///
    /// Snapshot files left by an earlier process are deleted: their versions
    /// are unknown, and primaries resend a full snapshot every tick anyway.
    /// Only this store's own files are removed, never anything else in `dir`.
    pub(crate) fn open(dir: impl Into<PathBuf>) -> io::Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        for entry in fs::read_dir(&dir)? {
            let path = entry?.path();
            if is_own_file(&path) {
                fs::remove_file(&path)?;
            }
        }
        Ok(DiskHotStore {
            dir,
            by_node: HashMap::new(),
            remove_dir_on_drop: false,
        })
    }

    /// A store in a fresh, unique temporary folder that is deleted on drop.
    #[cfg(test)]
    pub(crate) fn temporary() -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "twinring-hot-store-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut store = Self::open(dir).expect("temporary hot-store folder can be created");
        store.remove_dir_on_drop = true;
        store
    }

    /// Replace the complete replica snapshot received from one L1 primary.
    ///
    /// Returns `false`, keeping the current snapshot, when `version` is not
    /// newer (a delayed or repeated POST) or when the file cannot be written.
    pub(crate) fn replace_from(
        &mut self,
        primary: NodeId,
        version: SnapshotVersion,
        entries: Vec<ReplicateEntry>,
    ) -> bool {
        if self
            .by_node
            .get(&primary)
            .is_some_and(|current| version <= current.version)
        {
            return false;
        }
        match self.write_snapshot(primary, version, entries) {
            Ok(snapshot) => {
                // Dropping the old snapshot closes its file handle.
                self.by_node.insert(primary, snapshot);
                true
            }
            Err(error) => {
                eprintln!("hot store: could not write snapshot from node {primary}: {error}");
                false
            }
        }
    }

    fn write_snapshot(
        &self,
        primary: NodeId,
        version: SnapshotVersion,
        entries: Vec<ReplicateEntry>,
    ) -> io::Result<DiskSnapshot> {
        let final_path = self.dir.join(format!("primary-{primary}.snap"));
        let temp_path = self.dir.join(format!("primary-{primary}.tmp"));

        // Write every value back to back, remembering where each one starts.
        let mut index = HashMap::with_capacity(entries.len());
        let mut writer = BufWriter::new(File::create(&temp_path)?);
        let mut offset = 0_u64;
        for entry in entries {
            let bytes = entry.value.as_bytes();
            let len = u32::try_from(bytes.len())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "value too large"))?;
            writer.write_all(bytes)?;
            index.insert(entry.key, ValueLocation { offset, len });
            offset += u64::from(len);
        }
        writer.flush()?;
        drop(writer);

        // Atomic swap: readers see either the old file or the complete new one.
        fs::rename(&temp_path, &final_path)?;
        Ok(DiskSnapshot {
            version,
            file: File::open(&final_path)?,
            index,
        })
    }

    /// Read one replica owned by `primary` from disk.
    pub(crate) fn get_from(&self, primary: NodeId, key: &str) -> Option<String> {
        let snapshot = self.by_node.get(&primary)?;
        let location = *snapshot.index.get(key)?;
        read_value(&snapshot.file, location)
            .map_err(|error| eprintln!("hot store: could not read {key}: {error}"))
            .ok()
    }

    /// Every replica received from `primary`, read back from disk.
    pub(crate) fn entries_from(&self, primary: NodeId) -> Vec<ReplicateEntry> {
        let Some(snapshot) = self.by_node.get(&primary) else {
            return Vec::new();
        };
        snapshot
            .index
            .iter()
            .filter_map(|(key, location)| {
                Some(ReplicateEntry {
                    key: key.clone(),
                    value: read_value(&snapshot.file, *location).ok()?,
                })
            })
            .collect()
    }

    /// Number of replicas held per sending primary.
    pub(crate) fn count_by_node(&self) -> HashMap<NodeId, usize> {
        self.by_node
            .iter()
            .map(|(node, snapshot)| (*node, snapshot.index.len()))
            .collect()
    }

    /// Drop every snapshot and delete its file (used by `/flush`).
    pub(crate) fn clear(&mut self) {
        for primary in self.by_node.keys() {
            let _ = fs::remove_file(self.dir.join(format!("primary-{primary}.snap")));
        }
        self.by_node.clear();
    }
}

impl Drop for DiskHotStore {
    fn drop(&mut self) {
        if self.remove_dir_on_drop {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

/// Read exactly one value at its recorded position (a positioned read, so
/// concurrent readers never move a shared file cursor).
fn read_value(file: &File, location: ValueLocation) -> io::Result<String> {
    let mut buffer = vec![0_u8; location.len as usize];
    file.read_exact_at(&mut buffer, location.offset)?;
    String::from_utf8(buffer).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// Snapshot files this store writes: `primary-<n>.snap` and `primary-<n>.tmp`.
fn is_own_file(path: &Path) -> bool {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    name.starts_with("primary-") && (name.ends_with(".snap") || name.ends_with(".tmp"))
}

#[cfg(test)]
mod disk_store_tests;
