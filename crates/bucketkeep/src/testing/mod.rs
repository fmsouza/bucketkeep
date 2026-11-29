//! Test support: an in-memory S3-compatible server that verifies SigV4 on every request.
//!
//! Enabled for this crate's own tests and, with the `testing` feature, for downstream crates
//! that want to test their sync logic without a network.

mod memory_s3;

pub use memory_s3::{Fault, MemoryS3, RecordedRequest};
