//! bucketkeep: an S3 bucket as revisioned, conflict-aware backup and sync storage.
//!
//! The crate is sans-IO: it builds signed HTTP requests and parses responses, and a
//! [`http::Transport`] moves the bytes.
#![forbid(unsafe_code)]

pub mod adapter;
pub mod cache;
pub mod crypto;
pub mod encoding;
mod error;
#[cfg(not(target_arch = "wasm32"))]
pub mod fs;
pub mod http;
pub mod json;
pub mod progress;
pub(crate) mod rand;
pub mod s3;
mod secret;
pub mod sigv4;
pub mod sync;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod time;
pub mod xml;

pub use error::{Error, Result, ServiceError, TransportKind};
pub use progress::{CallOptions, CancelToken, NoProgress, Phase, Progress, ProgressEvent};
pub use secret::Secret;
