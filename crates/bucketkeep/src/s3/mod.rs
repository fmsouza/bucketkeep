//! A typed S3 client over any [`Transport`](crate::http::Transport).
//!
//! Every operation S3-compatible servers implement for buckets, objects, listings, versions,
//! tagging and multipart uploads is typed here; [`S3Client::raw`] signs and sends anything else,
//! so the whole S3 API is reachable.

mod bucket;
mod client;
mod config;
mod list;
mod multipart;
mod object;
mod retry;

#[cfg(test)]
#[path = "progress_test.rs"]
mod progress_tests;
#[cfg(test)]
#[path = "test_support_test.rs"]
mod test_support;

pub use bucket::{BucketInfo, VersioningStatus};
pub use client::{Observer, OpEvent, RawRequest, S3Client, check_response};
pub(crate) use config::valid_client_id;
pub use config::{Addressing, Config, Credentials};
pub use list::{ListObjectsV2, ListPage, ObjectSummary, ObjectVersion, VersionsPage};
pub use multipart::{CompletedPart, PartInfo, UploadInfo, UploadOptions};
pub use object::{
    CopyObject, CopyObjectOutput, DeleteFailure, DeleteObjectOutput, DeleteObjectsOutput,
    DeletedObject, GetObject, GetObjectOutput, HeadObjectOutput, PutObject, PutObjectOutput,
};
#[cfg(not(target_arch = "wasm32"))]
pub use retry::ThreadSleeper;
pub use retry::{CANCEL_SLICE_MS, NoSleep, RetryPolicy, Sleeper};
