//! `MemoryS3`: S3 semantics in a `Mutex`, reachable through [`Transport`](crate::http::Transport).

use std::sync::Arc;

use super::MemBackend;
use crate::adapter::S3Adapter;
use crate::time::Clock;

/// An in-memory, SigV4-verifying S3-compatible server: an [`S3Adapter`] over a [`MemBackend`].
/// Clones share the same store, so several replicas (each holding a clone as its transport)
/// see one bucket.
pub type MemoryS3 = S3Adapter<MemBackend>;

impl S3Adapter<MemBackend> {
    /// An empty server whose responses carry `clock`'s time in their `Date` header. It verifies
    /// the signature of every request against the credentials given to
    /// [`add_credentials`](S3Adapter::add_credentials) and records every request.
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        let server = Self::with_backend(MemBackend::new(), clock);
        server.set_verify_signatures(true);
        server.record_requests(true);
        server
    }
}

#[cfg(test)]
#[path = "memory_s3_test.rs"]
mod tests;
