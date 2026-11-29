//! Staging many changes with one save: [`Replica::put_many`] and [`Replica::batch`].

use crate::http::Transport;
use crate::{Phase, Result};

use super::{LogicalPath, Origin, PutOptions, Replica, RevId, StateStore};

/// What a running batch has deferred.
#[derive(Debug, Default)]
pub(super) struct BatchState {
    /// Some staged revision references chunks the staged marker does not list yet.
    pub(super) chunks_dirty: bool,
}

/// The replica while [`Replica::batch`] runs. Each call stages as the replica's own method of
/// the same name does, but the state is saved once, when the batch ends.
pub struct Batch<'a, T: Transport, S: StateStore> {
    replica: &'a mut Replica<T, S>,
}

impl<T: Transport, S: StateStore> Batch<'_, T, S> {
    /// Write a file. See [`Replica::put`].
    pub fn put(&mut self, path: &str, data: &[u8], opts: PutOptions) -> Result<RevId> {
        self.replica.put(path, data, opts)
    }

    /// Record a directory. See [`Replica::put_dir`].
    pub fn put_dir(&mut self, path: &str, opts: PutOptions) -> Result<RevId> {
        self.replica.put_dir(path, opts)
    }

    /// Record a symbolic link. See [`Replica::put_symlink`].
    pub fn put_symlink(&mut self, path: &str, target: &str, opts: PutOptions) -> Result<RevId> {
        self.replica.put_symlink(path, target, opts)
    }

    /// Delete a path. See [`Replica::delete`].
    pub fn delete(&mut self, path: &str) -> Result<()> {
        self.replica.delete(path)
    }

    /// Rename a path. See [`Replica::rename`].
    pub fn rename(&mut self, from: &str, to: &str) -> Result<()> {
        self.replica.rename(from, to)
    }

    /// Write an old revision back. See [`Replica::restore`].
    pub fn restore(&mut self, path: &str, rev: &RevId) -> Result<RevId> {
        self.replica.restore(path, rev)
    }
}

impl<T: Transport, S: StateStore> Replica<T, S> {
    /// Stage a group of changes and save the local state once, however many there are.
    ///
    /// Staging one change at a time saves after each (an appended record, or the whole state
    /// for a store without a log); a batch saves when `f` returns. Content blobs are still
    /// uploaded as each change is staged, and the marker that protects the staged chunks from
    /// garbage collection is written once, at the end.
    ///
    /// A batch is not transactional. If `f` fails, the changes it already staged stay staged
    /// (and are saved) and its error is returned; nothing is rolled back. Validate input first
    /// when that matters, as [`Replica::put_many`] does. A panic inside `f` leaves the replica
    /// deferring its saves until the next batch.
    pub fn batch<R>(&mut self, f: impl FnOnce(&mut Batch<'_, T, S>) -> Result<R>) -> Result<R> {
        self.operation("batch", "", Phase::Stage, |r| r.batch_inner(f))
    }

    fn batch_inner<R>(&mut self, f: impl FnOnce(&mut Batch<'_, T, S>) -> Result<R>) -> Result<R> {
        self.batch = Some(BatchState::default());
        // One feed append for the whole batch, not one per staged call.
        let owned = self.begin_batch();
        let out = f(&mut Batch { replica: self });
        self.end_batch(owned, Origin::Local);
        let flushed = self.flush_batch();
        match out {
            Ok(v) => flushed.map(|()| v),
            Err(e) => Err(e),
        }
    }

    /// Stop deferring saves: write the staged marker if a staged revision needs it, then save.
    pub(super) fn flush_batch(&mut self) -> Result<()> {
        let done = self.batch.take().unwrap_or_default();
        let marked = if done.chunks_dirty {
            // Even after a cancellation: the staged revisions stay, so their chunks must be
            // listed before garbage collection can look.
            self.uncancellable(|r| r.write_staged_marker(&[]))
        } else {
            Ok(())
        };
        // Save even when the marker failed: the staged revisions must not be lost with it.
        let saved = self.save();
        marked.and(saved)
    }

    /// Write many files and save the local state once. Returns each revision's id, in order.
    ///
    /// Every path is validated before anything is staged, so a bad path rejects the whole call.
    /// The changes are queued for the next push, which writes them as few commits as the
    /// per-commit limit allows ([`MAX_REVISIONS_PER_COMMIT`](super::MAX_REVISIONS_PER_COMMIT)).
    pub fn put_many<P: AsRef<str>, D: AsRef<[u8]>>(
        &mut self,
        entries: &[(P, D, PutOptions)],
    ) -> Result<Vec<RevId>> {
        self.operation("put_many", "", Phase::Stage, |r| {
            for (path, _, _) in entries {
                LogicalPath::new(path.as_ref())?;
            }
            r.batch_inner(|b| {
                entries
                    .iter()
                    .map(|(p, d, o)| b.put(p.as_ref(), d.as_ref(), o.clone()))
                    .collect()
            })
        })
    }
}

impl<T: Transport, S: StateStore> std::fmt::Debug for Batch<'_, T, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Batch").finish_non_exhaustive()
    }
}
