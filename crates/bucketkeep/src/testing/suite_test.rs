//! The servers the shared test suites run against.
//!
//! A suite is written once against a `Server` type with `new(clock)` and the helpers of
//! [`S3Adapter`] (credentials, buckets, faults, request log, direct inserts); each suite file is
//! included twice, once per server below, so the same tests hold the in-memory server and the
//! folder backend to the same behaviour.

use std::ops::Deref;
use std::sync::Arc;

use crate::Result;
use crate::adapter::{DirBackend, S3Adapter, TempDir};
use crate::http::{HttpRequest, HttpResponse, Transport};
use crate::time::Clock;

/// The in-memory server.
pub(crate) type MemServer = super::MemoryS3;

/// An [`S3Adapter`] over a [`DirBackend`] in a temporary folder that goes away with the last
/// clone.
#[derive(Clone)]
pub(crate) struct DirServer {
    adapter: S3Adapter<DirBackend>,
    _dir: Arc<TempDir>,
}

impl std::fmt::Debug for DirServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DirServer")
    }
}

impl DirServer {
    /// An empty server that verifies signatures and records requests, like [`MemServer`].
    #[allow(
        clippy::unwrap_used,
        reason = "a test helper fails the test on any error"
    )]
    pub(crate) fn new(clock: Arc<dyn Clock>) -> Self {
        let dir = Arc::new(TempDir::new());
        let backend = DirBackend::new(dir.path()).unwrap();
        let adapter = S3Adapter::with_backend(backend, clock);
        adapter.set_verify_signatures(true);
        adapter.record_requests(true);
        Self { adapter, _dir: dir }
    }
}

impl Deref for DirServer {
    type Target = S3Adapter<DirBackend>;

    fn deref(&self) -> &Self::Target {
        &self.adapter
    }
}

impl Transport for DirServer {
    fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse> {
        self.adapter.send(req)
    }
}
