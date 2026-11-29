//! Where a replica keeps its local state between runs.

use std::sync::{Arc, Mutex, PoisonError};

use crate::Result;

/// Durable storage for one replica's local state (a single opaque blob).
pub trait StateStore {
    /// The last saved bytes, or `None` before the first save.
    fn load(&mut self) -> Result<Option<Vec<u8>>>;
    /// Replace the saved bytes. Must be atomic: a crash leaves the old or the new bytes.
    fn save(&mut self, bytes: &[u8]) -> Result<()>;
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
    /// A store at `path` (its directory must exist).
    pub fn new(path: impl AsRef<std::path::Path>) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
        }
    }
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
        Ok(())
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
}
