//! A local content cache: a byte budget, a last-used record and least-recently-used trimming.
//!
//! The module is generic. It knows nothing about what the files are or where their originals
//! live; the caller lists its cached files as [`Entry`]s, and decides per file whether it is
//! safe to remove (typically: the bucket verifiably holds the content again).
//!
//! * [`UsageRecord`] remembers when each key was last used, in one JSON file.
//! * [`removal_order`] and [`plan`] are pure: they say what would go, least recently used
//!   first, never a pinned entry, so a caller can show the plan without removing anything.
//! * [`trim`] walks that order until the total fits the budget. It asks the caller's check
//!   about each entry, confirms the file still has the size it was listed with, removes it
//!   and forgets it in the record.
//!
//! The pure parts build everywhere. Reading, writing and removing files are native only,
//! like [`crate::fs`], which does the file access.

use std::collections::BTreeMap;
use std::path::PathBuf;

use crate::json::Value;
use crate::time::Clock;

/// Version written into a usage record file.
const RECORD_VERSION: u64 = 1;

/// The largest usage record file [`UsageRecord::load`] reads. A bigger file reads as empty.
pub const MAX_RECORD_BYTES: u64 = 32 * 1024 * 1024;

/// One cached file, as the caller lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The caller's key for this file. Unique among the entries.
    pub key: String,
    /// Where the file is on disk.
    pub path: PathBuf,
    /// The file's size in bytes, as the caller knows it. [`trim`] removes the file only if it
    /// still has this size.
    pub size: u64,
    /// When the file was last used, in Unix milliseconds. Smaller is older.
    pub last_used_ms: u64,
    /// A pinned entry counts toward the total but is never removed.
    pub pinned: bool,
}

impl Entry {
    /// An unpinned entry.
    pub fn new(
        key: impl Into<String>,
        path: impl Into<PathBuf>,
        size: u64,
        last_used_ms: u64,
    ) -> Self {
        Self {
            key: key.into(),
            path: path.into(),
            size,
            last_used_ms,
            pinned: false,
        }
    }

    /// This entry, pinned or not.
    #[must_use]
    pub fn pinned(mut self, pinned: bool) -> Self {
        self.pinned = pinned;
        self
    }
}

/// When each key was last used, kept in one JSON file.
///
/// A key that was never recorded has no time; [`UsageRecord::entries`] gives it `0`, the oldest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UsageRecord {
    used: BTreeMap<String, u64>,
}

impl UsageRecord {
    /// An empty record.
    pub fn new() -> Self {
        Self::default()
    }

    /// Mark `key` as used now, by `clock`.
    pub fn touch(&mut self, key: &str, clock: &dyn Clock) {
        self.set_last_used(key, clock.now_ms());
    }

    /// Record that `key` was last used at `ms` (for example when importing an older record).
    pub fn set_last_used(&mut self, key: &str, ms: u64) {
        self.used.insert(key.to_string(), ms);
    }

    /// Drop `key` from the record.
    pub fn forget(&mut self, key: &str) {
        self.used.remove(key);
    }

    /// When `key` was last used, if it is recorded.
    pub fn last_used(&self, key: &str) -> Option<u64> {
        self.used.get(key).copied()
    }

    /// How many keys are recorded.
    pub fn len(&self) -> usize {
        self.used.len()
    }

    /// Whether nothing is recorded.
    pub fn is_empty(&self) -> bool {
        self.used.is_empty()
    }

    /// Build entries from `(key, path, size)` files, stamping each with its recorded time (`0`
    /// when it has none). None is pinned; use [`Entry::pinned`] on the ones that are.
    pub fn entries<K: Into<String>>(
        &self,
        files: impl IntoIterator<Item = (K, PathBuf, u64)>,
    ) -> Vec<Entry> {
        files
            .into_iter()
            .map(|(key, path, size)| {
                let key = key.into();
                let last = self.last_used(&key).unwrap_or(0);
                Entry::new(key, path, size, last)
            })
            .collect()
    }

    /// The record as JSON text.
    pub fn to_json(&self) -> String {
        let used = Value::Object(
            self.used
                .iter()
                .map(|(k, ms)| (k.clone(), Value::Number(ms.to_string())))
                .collect(),
        );
        Value::object([
            ("version", Value::Number(RECORD_VERSION.to_string())),
            ("used", used),
        ])
        .to_json()
    }

    /// Read a record from JSON text. Damaged text reads as empty, and an entry whose time is
    /// not a non-negative whole number is left out.
    pub fn from_json(text: &str) -> Self {
        let Ok(doc) = crate::json::parse(text) else {
            return Self::default();
        };
        let Some(pairs) = doc.get("used").and_then(Value::as_object) else {
            return Self::default();
        };
        let used = pairs
            .iter()
            .filter_map(|(k, v)| v.as_u64().map(|ms| (k.clone(), ms)))
            .collect();
        Self { used }
    }
}

/// The entries that may be removed, in the order to remove them: least recently used first.
/// Pinned entries are left out; ties on time go in key order.
pub fn removal_order(entries: &[Entry]) -> Vec<&Entry> {
    let mut order: Vec<&Entry> = entries.iter().filter(|e| !e.pinned).collect();
    order.sort_by(|a, b| {
        a.last_used_ms
            .cmp(&b.last_used_ms)
            .then_with(|| a.key.cmp(&b.key))
    });
    order
}

/// What it would take to bring the total of `entries` within `budget` bytes: the shortest start
/// of [`removal_order`] that does it (empty when the total already fits; every removable entry
/// when even that is not enough, because pinned entries are never removed). Nothing is removed.
///
/// [`trim`] may go further down the order than this, because the caller's check can keep an
/// entry the plan counted on.
pub fn plan(entries: &[Entry], budget: u64) -> Vec<&Entry> {
    let mut total = total_size(entries);
    let mut out = Vec::new();
    for e in removal_order(entries) {
        if total <= budget {
            break;
        }
        total = total.saturating_sub(e.size);
        out.push(e);
    }
    out
}

fn total_size(entries: &[Entry]) -> u64 {
    entries.iter().fold(0u64, |t, e| t.saturating_add(e.size))
}

/// An entry [`trim`] removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Removed {
    /// The entry's key.
    pub key: String,
    /// Its size in bytes.
    pub size: u64,
}

/// An entry [`trim`] looked at and kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    /// The entry's key.
    pub key: String,
    /// Its size in bytes.
    pub size: u64,
    /// Why it stayed: the caller's reason, or what the file system showed.
    pub reason: String,
}

/// What [`trim`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrimReport {
    /// Entries removed, in the order they went. A file that was already gone is listed here.
    pub removed: Vec<Removed>,
    /// Entries that were due to go but stayed. Entries the trim never reached are not listed.
    pub kept: Vec<Kept>,
    /// Bytes of the entries that remain, pinned ones included.
    pub bytes_left: u64,
    /// How many entries remain.
    pub files_left: usize,
}

impl TrimReport {
    /// The keys of the removed entries.
    pub fn removed_keys(&self) -> Vec<&str> {
        self.removed.iter().map(|r| r.key.as_str()).collect()
    }

    /// Bytes freed.
    pub fn bytes_freed(&self) -> u64 {
        self.removed
            .iter()
            .fold(0u64, |t, r| t.saturating_add(r.size))
    }
}

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use std::path::Path;

    use super::{
        Entry, Kept, MAX_RECORD_BYTES, Removed, TrimReport, UsageRecord, removal_order, total_size,
    };
    use crate::Result;
    use crate::fs::{RemoveOutcome, read_file_capped, remove_file_of_size, write_file_atomic};
    use crate::time::Clock;

    impl UsageRecord {
        /// Read the record at `path`. A missing, unreadable, oversized (over
        /// [`MAX_RECORD_BYTES`]) or damaged file reads as empty.
        pub fn load(path: &Path) -> Self {
            Self::load_capped(path, MAX_RECORD_BYTES)
        }

        /// Like [`UsageRecord::load`] with another size cap.
        pub fn load_capped(path: &Path, max_bytes: u64) -> Self {
            match read_file_capped(path, max_bytes) {
                Ok(Some(bytes)) => std::str::from_utf8(&bytes)
                    .map(Self::from_json)
                    .unwrap_or_default(),
                _ => Self::default(),
            }
        }

        /// Write the record to `path` atomically (a temporary file, then a rename), creating
        /// missing folders. `clock` only stamps the temporary file.
        pub fn save(&self, path: &Path, clock: &dyn Clock) -> Result<()> {
            write_file_atomic(path, self.to_json().as_bytes(), clock.now_ms())
        }
    }

    /// Remove least recently used files until the total of `entries` fits `budget` bytes.
    ///
    /// Same as [`trim_with_progress`] without a progress callback.
    pub fn trim(
        entries: &[Entry],
        budget: u64,
        usage: &mut UsageRecord,
        check: impl FnMut(&Entry) -> std::result::Result<(), String>,
    ) -> TrimReport {
        trim_with_progress(entries, budget, usage, check, |_| {})
    }

    /// Remove least recently used files until the total of `entries` fits `budget` bytes.
    ///
    /// Walks [`removal_order`] and stops as soon as the total fits. For each entry it calls
    /// `progress`, then `check`; `Err(reason)` keeps the entry and the walk goes on to the next.
    /// A file is removed only if it still has the entry's `size`, otherwise it is kept. A
    /// file that is already gone counts as removed. A removed entry is forgotten in `usage`; the
    /// caller saves `usage` afterwards. A file that cannot be removed is kept with the error.
    pub fn trim_with_progress(
        entries: &[Entry],
        budget: u64,
        usage: &mut UsageRecord,
        mut check: impl FnMut(&Entry) -> std::result::Result<(), String>,
        mut progress: impl FnMut(&Entry),
    ) -> TrimReport {
        let mut report = TrimReport::default();
        let mut total = total_size(entries);
        let mut files = entries.len();
        for e in removal_order(entries) {
            if total <= budget {
                break;
            }
            progress(e);
            if let Err(reason) = check(e) {
                report.kept.push(Kept {
                    key: e.key.clone(),
                    size: e.size,
                    reason,
                });
                continue;
            }
            match remove_file_of_size(&e.path, e.size) {
                Ok(RemoveOutcome::Removed | RemoveOutcome::Missing) => {
                    usage.forget(&e.key);
                    total = total.saturating_sub(e.size);
                    files -= 1;
                    report.removed.push(Removed {
                        key: e.key.clone(),
                        size: e.size,
                    });
                }
                Ok(RemoveOutcome::SizeChanged(now)) => report.kept.push(Kept {
                    key: e.key.clone(),
                    size: e.size,
                    reason: format!("its size changed from {} to {now} bytes", e.size),
                }),
                Err(err) => report.kept.push(Kept {
                    key: e.key.clone(),
                    size: e.size,
                    reason: format!("could not remove it: {err}"),
                }),
            }
        }
        report.bytes_left = total;
        report.files_left = files;
        report
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub use native::{trim, trim_with_progress};

#[cfg(test)]
#[cfg(not(target_arch = "wasm32"))]
#[path = "cache_test.rs"]
mod tests;
