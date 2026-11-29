//! Progress reporting and cancellation, shared by every operation.
//!
//! A [`CallOptions`] pairs an [`Arc<dyn Progress>`](Progress) with a [`CancelToken`]. Both default
//! to doing nothing, so code that never mentions them behaves as before. An
//! [`S3Client`](crate::s3::S3Client) and a [`Replica`](crate::sync::Replica) each carry one, and
//! the per-call `*_with` methods and `with_call` scopes swap in another for a single transfer.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::{Error, Result};

/// What an operation is doing when it reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Phase {
    /// Sending content to the bucket.
    Upload,
    /// Reading content from the bucket.
    Download,
    /// Reading journal entries (or a snapshot) to catch up.
    PullJournal,
    /// Writing a commit to this client's journal.
    PushCommit,
    /// Writing a snapshot and pruning what it covers.
    Compact,
    /// Collecting unreferenced blobs.
    Gc,
    /// Any other request to the bucket (listings, deletes, leases, bucket configuration).
    Request,
    /// Recording a change locally, with no request.
    Stage,
}

impl Phase {
    /// A stable snake_case name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Upload => "upload",
            Self::Download => "download",
            Self::PullJournal => "pull_journal",
            Self::PushCommit => "push_commit",
            Self::Compact => "compact",
            Self::Gc => "gc",
            Self::Request => "request",
            Self::Stage => "stage",
        }
    }
}

impl fmt::Display for Phase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One step of an operation's progress. Every object (a file, a journal entry, a snapshot) gets
/// at least a `done == 0` event and a final event with `done` equal to `total`, and long ones
/// report in between, so even a 3 KiB file reports `0 -> 3072`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProgressEvent {
    /// The operation, e.g. `put`, `sync` or `GetObject`.
    pub op: &'static str,
    /// The logical path of the file being moved, or the key of the journal entry, snapshot or
    /// object the step is about; empty for an operation as a whole.
    pub path: String,
    /// What the operation is doing.
    pub phase: Phase,
    /// Bytes moved so far.
    pub done: u64,
    /// Bytes to move in all, when known.
    pub total: Option<u64>,
}

/// Receives [`ProgressEvent`]s, on the thread that runs the operation.
///
/// A closure `Fn(&ProgressEvent) + Send + Sync` is a `Progress`. The callback may raise a
/// [`CancelToken`]; the operation then stops before its next request.
pub trait Progress: Send + Sync {
    /// One step happened.
    fn report(&self, event: &ProgressEvent);
}

impl<F: Fn(&ProgressEvent) + Send + Sync> Progress for F {
    fn report(&self, event: &ProgressEvent) {
        self(event);
    }
}

/// Ignores every event (the default).
#[derive(Debug, Clone, Copy, Default)]
pub struct NoProgress;

impl Progress for NoProgress {
    fn report(&self, _event: &ProgressEvent) {}
}

/// Two progress receivers are equal when they are the same object, so options holding one can
/// still be compared.
impl PartialEq for dyn Progress {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::addr_eq(std::ptr::from_ref(self), std::ptr::from_ref(other))
    }
}

impl Eq for dyn Progress {}

impl fmt::Debug for dyn Progress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("dyn Progress")
    }
}

/// A flag any clone can raise to ask the operations holding it to stop.
///
/// Operations check it before every request, between chunks, inside the transport while bytes
/// move and while waiting to retry, and then fail with [`Error::Cancelled`]. A raised token
/// stays raised until [`CancelToken::reset`], so one token can pause everything. Cleanup that
/// must finish whatever happens (releasing a lease, aborting a multipart upload) runs without it.
#[derive(Clone, Default)]
pub struct CancelToken(Arc<TokenState>);

#[derive(Default)]
struct TokenState {
    raised: AtomicBool,
    /// Tokens this one is also raised by.
    parents: Vec<CancelToken>,
}

impl CancelToken {
    /// A token that is not raised.
    pub fn new() -> Self {
        Self::default()
    }

    /// A token that is raised when this one or `other` is (and can also be raised on its own).
    /// A replica uses it to honour both its own token and the one on its S3 client.
    #[must_use]
    pub fn or(&self, other: &Self) -> Self {
        Self(Arc::new(TokenState {
            raised: AtomicBool::new(false),
            parents: vec![self.clone(), other.clone()],
        }))
    }

    /// Ask the operations holding this token (or a clone) to stop.
    pub fn cancel(&self) {
        self.0.raised.store(true, Ordering::SeqCst);
    }

    /// Lower this token, so operations may run again. A token made by [`CancelToken::or`] is
    /// still raised while either of its sources is.
    pub fn reset(&self) {
        self.0.raised.store(false, Ordering::SeqCst);
    }

    /// Whether the token is raised.
    pub fn is_cancelled(&self) -> bool {
        self.0.raised.load(Ordering::SeqCst) || self.0.parents.iter().any(Self::is_cancelled)
    }

    /// `Err(Error::Cancelled)` while the token is raised.
    pub fn check(&self) -> Result<()> {
        if self.is_cancelled() {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }
}

/// Two tokens are equal when raising one raises the other.
impl PartialEq for CancelToken {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for CancelToken {}

impl fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CancelToken")
            .field(&self.is_cancelled())
            .finish()
    }
}

/// The progress receiver and cancel token one call (or every call of a client) runs with.
#[derive(Debug, Clone)]
pub struct CallOptions {
    /// Where events go.
    pub progress: Arc<dyn Progress>,
    /// What stops the call.
    pub cancel: CancelToken,
}

impl Default for CallOptions {
    fn default() -> Self {
        Self {
            progress: Arc::new(NoProgress),
            cancel: CancelToken::new(),
        }
    }
}

impl PartialEq for CallOptions {
    fn eq(&self, other: &Self) -> bool {
        *self.progress == *other.progress && self.cancel == other.cancel
    }
}

impl Eq for CallOptions {}

impl CallOptions {
    /// Options reporting to `progress` and stopped by `cancel`.
    pub fn new(progress: Arc<dyn Progress>, cancel: CancelToken) -> Self {
        Self { progress, cancel }
    }

    /// Builder: report to `progress`.
    #[must_use]
    pub fn with_progress(mut self, progress: Arc<dyn Progress>) -> Self {
        self.progress = progress;
        self
    }

    /// Builder: stop when `cancel` is raised.
    #[must_use]
    pub fn with_cancel(mut self, cancel: CancelToken) -> Self {
        self.cancel = cancel;
        self
    }

    /// Report one event.
    pub(crate) fn report(
        &self,
        op: &'static str,
        path: &str,
        phase: Phase,
        done: u64,
        total: Option<u64>,
    ) {
        emit(&*self.progress, op, path, phase, done, total);
    }
}

/// Report one event to `progress`.
pub(crate) fn emit(
    progress: &dyn Progress,
    op: &'static str,
    path: &str,
    phase: Phase,
    done: u64,
    total: Option<u64>,
) {
    progress.report(&ProgressEvent {
        op,
        path: path.to_string(),
        phase,
        done,
        total,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn raises_every_clone_when_one_cancels() {
        // Arrange
        let token = CancelToken::new();
        let clone = token.clone();
        // Act
        clone.cancel();
        // Assert
        assert!(token.is_cancelled());
        assert_eq!(token.check(), Err(Error::Cancelled));
    }

    #[test]
    fn raises_a_linked_token_when_either_source_is_raised() {
        // Arrange
        let (a, b) = (CancelToken::new(), CancelToken::new());
        let both = a.or(&b);
        // Act
        let before = both.is_cancelled();
        b.cancel();
        let after = both.is_cancelled();
        b.reset();
        a.cancel();
        // Assert
        assert!(!before);
        assert!(after);
        assert!(both.is_cancelled());
        assert_eq!(both.check(), Err(Error::Cancelled));
    }

    #[test]
    fn runs_again_when_token_is_reset() {
        // Arrange
        let token = CancelToken::new();
        token.cancel();
        // Act
        token.reset();
        // Assert
        assert_eq!(token.check(), Ok(()));
    }

    #[test]
    fn compares_equal_when_options_share_receiver_and_token() {
        // Arrange
        let a = CallOptions::default();
        let b = a.clone();
        let c = CallOptions::default();
        // Act / Assert
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn delivers_event_when_receiver_is_a_closure() {
        // Arrange
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        let options = CallOptions::default().with_progress(Arc::new(move |e: &ProgressEvent| {
            if let Ok(mut v) = sink.lock() {
                v.push((e.op, e.done, e.total));
            }
        }));
        // Act
        options.report("put", "a", Phase::Upload, 3, Some(9));
        // Assert
        assert_eq!(*seen.lock().unwrap(), vec![("put", 3, Some(9))]);
    }
}
