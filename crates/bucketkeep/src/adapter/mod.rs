//! An S3 server over storage that is not an S3 server.
//!
//! bucketkeep speaks the S3 protocol and keeps one object layout. An [`S3Adapter`] answers the
//! requests [`S3Client`](crate::s3::S3Client) builds (it implements
//! [`Transport`](crate::http::Transport)), storing the objects in an [`ObjectBackend`]: so a
//! [`Replica`](crate::sync::Replica) works unchanged on a folder, a share or an external disk,
//! and the folder holds the same keys a bucket would.
//!
//! The adapter owns the protocol (XML listings with prefixes, delimiters and continuation
//! tokens, conditional writes, multipart uploads, range reads, S3 error documents); a backend
//! owns only storage. [`DirBackend`] stores objects as files.

mod backend;
#[cfg(not(target_arch = "wasm32"))]
mod dir;
#[cfg(not(target_arch = "wasm32"))]
mod escape;
mod server;

pub use backend::{
    BackendError, BackendResult, BucketEntry, Deleted, Found, ListedObject, ObjectAttrs,
    ObjectBackend, ObjectInfo, PartEntry, PutRequest, Stored, StoredObject, UploadEntry,
    VersionEntry,
};
#[cfg(not(target_arch = "wasm32"))]
pub use dir::DirBackend;
#[cfg(all(test, not(target_arch = "wasm32")))]
pub(crate) use dir::testkit::TempDir;
pub use server::{Fault, RecordedRequest, S3Adapter};
