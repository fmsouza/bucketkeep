//! Where a replica keeps its local state between runs.

use std::sync::{Arc, Mutex, PoisonError};

use crate::Result;

/// Durable storage for one replica's local state: an opaque blob, plus optionally an
/// append-only log of small records that follow it.
///
/// Saving the whole blob costs the size of the whole state. A store that also implements
/// [`StateStore::append`] and [`StateStore::load_appended`] lets the replica write only what
/// changed (a record per change) and fold the log back into the blob now and then. The two
/// methods have defaults, so a store that only knows `load` and `save` keeps working: the
/// replica then saves the whole blob every time.
pub trait StateStore {
    /// The last saved bytes, or `None` before the first save.
    fn load(&mut self) -> Result<Option<Vec<u8>>>;
    /// Replace the saved bytes. Must be atomic: a crash leaves the old or the new bytes.
    ///
    /// Records appended before this call are obsolete once it succeeds; a store should drop them
    /// (the replica ignores any that survive a crash between the replace and the drop).
    fn save(&mut self, bytes: &[u8]) -> Result<()>;
    /// Durably add `record` after the saved bytes. Returns `Ok(false)` when this store keeps no
    /// log, and the caller falls back to [`StateStore::save`]. A crash during the call must
    /// leave either no trace of the record or a tail [`StateStore::load_appended`] ignores.
    fn append(&mut self, record: &[u8]) -> Result<bool> {
        let _ = record;
        Ok(false)
    }
    /// The records appended since the last save, oldest first, up to the first torn or
    /// corrupt one (which is discarded so later appends follow the last good record).
    fn load_appended(&mut self) -> Result<Vec<Vec<u8>>> {
        Ok(Vec::new())
    }
}

/// State in memory. Clones share the same bytes; [`MemoryStateStore::deep_copy`] does not.
#[derive(Debug, Clone, Default)]
pub struct MemoryStateStore(Arc<Mutex<Option<Vec<u8>>>>);

impl MemoryStateStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// An independent store holding the same bytes (simulates copying a state folder).
    pub fn deep_copy(&self) -> Self {
        Self(Arc::new(Mutex::new(self.snapshot())))
    }

    /// The current bytes.
    pub fn snapshot(&self) -> Option<Vec<u8>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl StateStore for MemoryStateStore {
    fn load(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(self.snapshot())
    }

    fn save(&mut self, bytes: &[u8]) -> Result<()> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(bytes.to_vec());
        Ok(())
    }
}

/// State in one file, replaced atomically (write a temp file, flush it to disk, rename).
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Clone)]
pub struct FileStateStore {
    path: std::path::PathBuf,
}

#[cfg(not(target_arch = "wasm32"))]
impl FileStateStore {
    /// A store at `path` (its directory must exist). Appended records live beside it in
    /// `<path>.log`, each framed as a little-endian `u32` length, 8 bytes of the record's
    /// SHA-256 and the record, so a torn or damaged tail is detected and dropped on load.
    pub fn new(path: impl AsRef<std::path::Path>) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
        }
    }

    fn log_path(&self) -> std::path::PathBuf {
        let mut p = self.path.clone().into_os_string();
        p.push(".log");
        std::path::PathBuf::from(p)
    }
}

#[cfg(not(target_arch = "wasm32"))]
const FRAME_HEAD: usize = 12;

#[cfg(not(target_arch = "wasm32"))]
fn frame_check(record: &[u8]) -> [u8; 8] {
    let mut out = [0u8; 8];
    out.copy_from_slice(&crate::crypto::sha256(record)[..8]);
    out
}

#[cfg(not(target_arch = "wasm32"))]
fn state_err(what: &str, e: &std::io::Error) -> crate::Error {
    crate::Error::State(format!("{what}: {e}"))
}

#[cfg(not(target_arch = "wasm32"))]
impl StateStore for FileStateStore {
    fn load(&mut self) -> Result<Option<Vec<u8>>> {
        match std::fs::read(&self.path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(state_err("reading state", &e)),
        }
    }

    fn save(&mut self, bytes: &[u8]) -> Result<()> {
        use std::io::Write as _;
        let mut tmp = self.path.clone().into_os_string();
        tmp.push(".tmp");
        let tmp = std::path::PathBuf::from(tmp);
        {
            let mut f = std::fs::File::create(&tmp).map_err(|e| state_err("creating state", &e))?;
            f.write_all(bytes)
                .map_err(|e| state_err("writing state", &e))?;
            f.sync_all().map_err(|e| state_err("flushing state", &e))?;
        }
        std::fs::rename(&tmp, &self.path).map_err(|e| state_err("replacing state", &e))?;
        if let Some(dir) = self.path.parent()
            && let Ok(d) = std::fs::File::open(dir)
        {
            // Persist the rename itself; not every platform allows syncing a directory.
            let _ = d.sync_all();
        }
        // The log belongs to the replaced bytes, and goes only once the rename is durable. If
        // this fails or a crash intervenes, the replica recognises the stale records by their
        // generation and ignores them.
        let _ = std::fs::remove_file(self.log_path());
        Ok(())
    }

    fn append(&mut self, record: &[u8]) -> Result<bool> {
        use std::io::Write as _;
        let Ok(len) = u32::try_from(record.len()) else {
            return Ok(false);
        };
        let mut frame = Vec::with_capacity(FRAME_HEAD + record.len());
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(&frame_check(record));
        frame.extend_from_slice(record);
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_path())
            .map_err(|e| state_err("opening state log", &e))?;
        let before = f
            .metadata()
            .map_err(|e| state_err("reading state log", &e))?
            .len();
        let written = f
            .write_all(&frame)
            .and_then(|()| f.sync_data())
            .map_err(|e| state_err("appending to state log", &e));
        if let Err(e) = written {
            // Do not leave half a frame in front of the next append.
            let _ = f.set_len(before);
            return Err(e);
        }
        if before == 0
            && let Some(dir) = self.path.parent()
            && let Ok(d) = std::fs::File::open(dir)
        {
            // Persist the log file's creation.
            let _ = d.sync_all();
        }
        Ok(true)
    }

    fn load_appended(&mut self) -> Result<Vec<Vec<u8>>> {
        let raw = match std::fs::read(self.log_path()) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(state_err("reading state log", &e)),
        };
        let mut out = Vec::new();
        let mut at = 0usize;
        while let Some(head) = raw.get(at..at + FRAME_HEAD) {
            let mut len_bytes = [0u8; 4];
            len_bytes.copy_from_slice(&head[..4]);
            let len = u32::from_le_bytes(len_bytes) as usize;
            let Some(record) = raw.get(at + FRAME_HEAD..at + FRAME_HEAD + len) else {
                break;
            };
            if head[4..] != frame_check(record) {
                if at + FRAME_HEAD + len < raw.len() {
                    // Not a torn tail: valid-looking data follows. Dropping it would silently
                    // lose later changes.
                    return Err(crate::Error::State(
                        "the state log is damaged before its end".into(),
                    ));
                }
                break;
            }
            out.push(record.to_vec());
            at += FRAME_HEAD + len;
        }
        if at < raw.len() {
            let f = std::fs::OpenOptions::new()
                .write(true)
                .open(self.log_path())
                .map_err(|e| state_err("repairing state log", &e))?;
            f.set_len(at as u64)
                .and_then(|()| f.sync_data())
                .map_err(|e| state_err("repairing state log", &e))?;
        }
        Ok(out)
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn returns_saved_bytes_when_memory_store_is_loaded() {
        // Arrange
        let mut s = MemoryStateStore::new();
        // Act
        let empty = s.load().unwrap();
        s.save(b"state").unwrap();
        // Assert
        assert!(empty.is_none());
        assert_eq!(s.load().unwrap().as_deref(), Some(&b"state"[..]));
    }

    #[test]
    fn shares_bytes_when_store_is_cloned_but_not_when_deep_copied() {
        // Arrange
        let mut s = MemoryStateStore::new();
        let shared = s.clone();
        let copy = s.deep_copy();
        // Act
        s.save(b"x").unwrap();
        // Assert
        assert_eq!(shared.snapshot().as_deref(), Some(&b"x"[..]));
        assert!(copy.snapshot().is_none());
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn replaces_file_atomically_when_file_store_saves() {
        // Arrange
        let dir = std::env::temp_dir().join("bucketkeep-state-store-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        let mut s = FileStateStore::new(&path);
        // Act
        let empty = s.load().unwrap();
        s.save(b"one").unwrap();
        s.save(b"two").unwrap();
        let mut reopened = FileStateStore::new(&path);
        // Assert
        assert!(empty.is_none());
        assert_eq!(reopened.load().unwrap().as_deref(), Some(&b"two"[..]));
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(leftovers.len(), 1, "{leftovers:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn declines_appends_when_store_has_no_log() {
        // Arrange
        let mut s = MemoryStateStore::new();
        // Act
        let accepted = s.append(b"delta").unwrap();
        // Assert
        assert!(!accepted);
        assert!(s.load_appended().unwrap().is_empty());
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn returns_appended_records_in_order_when_file_store_reopens() {
        // Arrange
        let dir = temp_dir("bucketkeep-state-log-order");
        let path = dir.join("state.json");
        let mut s = FileStateStore::new(&path);
        s.save(b"base").unwrap();
        // Act
        let first = s.append(b"one").unwrap();
        let second = s.append(b"two").unwrap();
        let mut reopened = FileStateStore::new(&path);
        // Assert
        assert!(first && second);
        assert_eq!(reopened.load().unwrap().as_deref(), Some(&b"base"[..]));
        assert_eq!(
            reopened.load_appended().unwrap(),
            vec![b"one".to_vec(), b"two".to_vec()]
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn drops_appended_records_when_file_store_saves() {
        // Arrange
        let dir = temp_dir("bucketkeep-state-log-save");
        let path = dir.join("state.json");
        let mut s = FileStateStore::new(&path);
        s.save(b"base").unwrap();
        s.append(b"one").unwrap();
        // Act
        s.save(b"newer").unwrap();
        // Assert
        assert!(
            FileStateStore::new(&path)
                .load_appended()
                .unwrap()
                .is_empty()
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn ignores_torn_tail_and_keeps_appending_when_file_store_crashed_mid_append() {
        // Arrange
        use std::io::Write as _;
        let dir = temp_dir("bucketkeep-state-log-torn");
        let path = dir.join("state.json");
        let mut s = FileStateStore::new(&path);
        s.save(b"base").unwrap();
        s.append(b"one").unwrap();
        let log = dir.join("state.json.log");
        let mut f = std::fs::OpenOptions::new().append(true).open(&log).unwrap();
        // A header promising 100 bytes, followed by only a few.
        f.write_all(&100u32.to_le_bytes()).unwrap();
        f.write_all(&[7; 12]).unwrap();
        drop(f);
        // Act
        let mut reopened = FileStateStore::new(&path);
        let seen = reopened.load_appended().unwrap();
        reopened.append(b"two").unwrap();
        let after = FileStateStore::new(&path).load_appended().unwrap();
        // Assert
        assert_eq!(seen, vec![b"one".to_vec()]);
        assert_eq!(after, vec![b"one".to_vec(), b"two".to_vec()]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn stops_at_corrupt_record_when_file_store_checksum_fails() {
        // Arrange
        let dir = temp_dir("bucketkeep-state-log-corrupt");
        let path = dir.join("state.json");
        let mut s = FileStateStore::new(&path);
        s.save(b"base").unwrap();
        s.append(b"one").unwrap();
        s.append(b"two").unwrap();
        let log = dir.join("state.json.log");
        let mut raw = std::fs::read(&log).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 0xff;
        std::fs::write(&log, raw).unwrap();
        // Act
        let seen = FileStateStore::new(&path).load_appended().unwrap();
        // Assert
        assert_eq!(seen, vec![b"one".to_vec()]);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
