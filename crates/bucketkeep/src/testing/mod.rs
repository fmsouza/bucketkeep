//! Test support: an in-memory S3-compatible server that verifies SigV4 on every request.
//!
//! Enabled for this crate's own tests and, with the `testing` feature, for downstream crates
//! that want to test their sync logic without a network.

mod mem_backend;
mod memory_s3;
#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "suite_test.rs"]
pub(crate) mod suite;

pub use crate::adapter::{Fault, RecordedRequest};
pub use mem_backend::MemBackend;
pub use memory_s3::MemoryS3;
