//! [`ObjectBackend`]: the storage underneath an [`S3Adapter`](super::S3Adapter).
//!
//! A backend stores objects and nothing else. It knows nothing of HTTP, XML, SigV4, listing
//! pages or delimiters: the adapter parses requests and writes responses, and calls the backend
//! for the few things that need storage. Every method takes `&mut self`; the adapter serialises
//! the calls of one adapter (and of its clones), so a backend only has to be atomic against
//! *other* writers of the same storage (other adapters, other processes).

use std::fmt;

/// A failed backend operation, already shaped as the S3 error the client will see.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendError {
    /// HTTP status.
    pub status: u16,
    /// S3 error code (`InvalidArgument`, `NoSuchBucket`, ...).
    pub code: &'static str,
    /// Human-readable message.
    pub message: String,
}

impl BackendError {
    /// An error with this status and S3 error code.
    pub fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    /// The key (or bucket name) cannot be stored: `400 InvalidArgument`.
    pub fn invalid_key(message: impl Into<String>) -> Self {
        Self::new(400, "InvalidArgument", message)
    }

    /// The storage failed in a way the client cannot fix: `500 InternalError`.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(500, "InternalError", message)
    }

    /// The backend does not offer this operation: `501 NotImplemented`.
    pub fn not_implemented(what: &str) -> Self {
        Self::new(
            501,
            "NotImplemented",
            format!("{what} is not supported by this storage"),
        )
    }
}

impl fmt::Display for BackendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: {}", self.status, self.code, self.message)
    }
}

impl std::error::Error for BackendError {}

/// The result of a backend operation.
pub type BackendResult<T> = core::result::Result<T, BackendError>;

/// What an object carries besides its bytes. Backends that cannot store some of it (a plain
/// folder has nowhere to put a content type) drop it; the adapter does not mind.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjectAttrs {
    /// `Content-Type`.
    pub content_type: Option<String>,
    /// User metadata (`x-amz-meta-*`, names lower-cased and without the prefix).
    pub meta: Vec<(String, String)>,
    /// Object tags.
    pub tags: Vec<(String, String)>,
}

/// What a backend knows about one stored object.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjectInfo {
    /// The ETag, quoted (`"5d41402abc4b2a76b9719d911017c592"`).
    pub etag: String,
    /// Size in bytes.
    pub size: u64,
    /// Last modification, ms since the epoch.
    pub last_modified_ms: u64,
    /// Content type, metadata and tags.
    pub attrs: ObjectAttrs,
    /// The version id, on a backend that keeps versions.
    pub version_id: Option<String>,
}

/// An object with its bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredObject {
    /// The content.
    pub data: Vec<u8>,
    /// Everything else.
    pub info: ObjectInfo,
}

/// How a lookup ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found<T> {
    /// The object (or version) exists.
    Present(T),
    /// The latest version is a delete marker.
    DeleteMarker,
    /// There is no such key or version.
    Missing,
}

/// One entry of a key listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    /// The key.
    pub key: String,
    /// Size in bytes.
    pub size: u64,
    /// The ETag, quoted.
    pub etag: String,
    /// Last modification, ms since the epoch.
    pub last_modified_ms: u64,
}

/// A write.
#[derive(Debug, Clone, Copy)]
pub struct PutRequest<'a> {
    /// The bucket (it exists).
    pub bucket: &'a str,
    /// The key.
    pub key: &'a str,
    /// The content.
    pub body: &'a [u8],
    /// Content type, metadata and tags.
    pub attrs: &'a ObjectAttrs,
    /// The adapter's clock, ms since the epoch: the new object's last-modified time.
    pub now_ms: u64,
}

/// What a write left behind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    /// The ETag, quoted.
    pub etag: String,
    /// The version id, on a backend that keeps versions.
    pub version_id: Option<String>,
    /// Last modification, ms since the epoch.
    pub last_modified_ms: u64,
}

/// What a delete did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Deleted {
    /// The version removed, or the id of the delete marker added.
    pub version_id: Option<String>,
    /// Whether a delete marker was added instead of removing data.
    pub delete_marker: bool,
}

/// A bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketEntry {
    /// Its name.
    pub name: String,
    /// Creation time, ms since the epoch.
    pub created_ms: u64,
}

/// A multipart upload that has been started and not finished.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadEntry {
    /// The upload id.
    pub id: String,
    /// The key the object will have.
    pub key: String,
    /// When it started, ms since the epoch.
    pub initiated_ms: u64,
}

/// A staged part.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartEntry {
    /// Its number (1 to 10 000).
    pub number: u32,
    /// Size in bytes.
    pub size: u64,
    /// The ETag, quoted.
    pub etag: String,
}

/// One version of a key, for `ListObjectVersions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionEntry {
    /// The key.
    pub key: String,
    /// The version id (`null` for an unversioned object).
    pub version_id: String,
    /// Whether this is the current version.
    pub is_latest: bool,
    /// Whether this is a delete marker.
    pub delete_marker: bool,
    /// The ETag, quoted (empty for a delete marker).
    pub etag: String,
    /// Size in bytes (0 for a delete marker).
    pub size: u64,
    /// When it was written, ms since the epoch.
    pub last_modified_ms: u64,
}

/// Storage for the objects an [`S3Adapter`](super::S3Adapter) serves.
///
/// Keys are the raw S3 keys (any UTF-8 string); a backend that cannot store a key refuses it
/// with [`BackendError::invalid_key`]. Buckets exist before any object call names them. ETags
/// are quoted strings; for a plain `PUT` they are the MD5 of the content, as on S3.
///
/// The first group of methods is what every backend provides. The last group (versions, tags
/// and bucket configuration) is optional and answers `501 NotImplemented` by default.
pub trait ObjectBackend: Send {
    /// Every bucket, by name.
    fn list_buckets(&mut self) -> BackendResult<Vec<BucketEntry>>;

    /// Whether `name` exists.
    fn bucket_exists(&mut self, name: &str) -> BackendResult<bool>;

    /// Create `name`; `false` when it already existed.
    fn create_bucket(&mut self, name: &str, now_ms: u64) -> BackendResult<bool>;

    /// Delete the empty bucket `name` (`409 BucketNotEmpty` when it has objects).
    fn delete_bucket(&mut self, name: &str) -> BackendResult<()>;

    /// The object (or the given version of it).
    fn get(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
    ) -> BackendResult<Found<StoredObject>>;

    /// Like [`get`](Self::get) without the bytes.
    fn head(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
    ) -> BackendResult<Found<ObjectInfo>>;

    /// Write the object, replacing any previous one. A reader sees the old object or the new
    /// one, never a mixture; a crash leaves one of them.
    fn put_atomic(&mut self, req: &PutRequest<'_>) -> BackendResult<Stored>;

    /// Write the object only when the key holds none; `None` when it does (`If-None-Match: *`).
    /// Two writers racing on one key get exactly one `Some`.
    fn put_if_absent(&mut self, req: &PutRequest<'_>) -> BackendResult<Option<Stored>>;

    /// Write the object only when the current one has this ETag; `None` when it does not
    /// (`If-Match`).
    fn put_if_match(&mut self, req: &PutRequest<'_>, etag: &str) -> BackendResult<Option<Stored>>;

    /// Delete the object (a version of it, or add a delete marker on a versioned bucket).
    /// Deleting what is not there succeeds.
    fn delete(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
        now_ms: u64,
    ) -> BackendResult<Deleted>;

    /// Up to `limit` current objects whose key starts with `prefix` and sorts after
    /// `start_after`, in byte order of the key.
    fn list(
        &mut self,
        bucket: &str,
        prefix: &str,
        start_after: &str,
        limit: usize,
    ) -> BackendResult<Vec<ListedObject>>;

    /// Start a multipart upload and return its id. Nothing is visible until it completes.
    fn create_upload(
        &mut self,
        bucket: &str,
        key: &str,
        attrs: &ObjectAttrs,
        now_ms: u64,
    ) -> BackendResult<String>;

    /// The upload, or `None` when there is no such upload.
    fn upload(&mut self, bucket: &str, id: &str) -> BackendResult<Option<UploadEntry>>;

    /// Every unfinished upload whose key starts with `prefix`.
    fn list_uploads(&mut self, bucket: &str, prefix: &str) -> BackendResult<Vec<UploadEntry>>;

    /// Stage part `number` (replacing an earlier one) and return its ETag.
    fn put_part(
        &mut self,
        bucket: &str,
        id: &str,
        number: u32,
        data: &[u8],
    ) -> BackendResult<String>;

    /// The staged parts, by number.
    fn list_parts(&mut self, bucket: &str, id: &str) -> BackendResult<Vec<PartEntry>>;

    /// Forget the upload and its parts; `false` when there was none.
    fn abort_upload(&mut self, bucket: &str, id: &str) -> BackendResult<bool>;

    /// Join the staged parts `numbers` (ascending, all staged) into the object, atomically as
    /// [`put_atomic`](Self::put_atomic), and forget the upload.
    fn complete_upload(
        &mut self,
        bucket: &str,
        id: &str,
        numbers: &[u32],
        now_ms: u64,
    ) -> BackendResult<Stored>;

    /// Replace the bytes of an object in place, keeping the ETag the backend recorded where it
    /// records one. Simulates bit rot in tests; the default is a plain overwrite.
    fn corrupt(&mut self, bucket: &str, key: &str, data: &[u8], now_ms: u64) -> BackendResult<()> {
        let attrs = match self.head(bucket, key, None)? {
            Found::Present(info) => info.attrs,
            _ => ObjectAttrs::default(),
        };
        self.put_atomic(&PutRequest {
            bucket,
            key,
            body: data,
            attrs: &attrs,
            now_ms,
        })
        .map(|_| ())
    }

    /// The bucket's versioning status (`Enabled`, `Suspended`), if ever set.
    fn versioning(&mut self, _bucket: &str) -> BackendResult<Option<String>> {
        Ok(None)
    }

    /// Set the bucket's versioning status (`Enabled` or `Suspended`).
    fn set_versioning(&mut self, _bucket: &str, _status: &str) -> BackendResult<()> {
        Err(BackendError::not_implemented("versioning"))
    }

    /// Every version of every key under `prefix`: keys ascending, newest version first.
    fn list_versions(&mut self, _bucket: &str, _prefix: &str) -> BackendResult<Vec<VersionEntry>> {
        Err(BackendError::not_implemented("object versions"))
    }

    /// The tags of the current object; `None` when there is no such object.
    fn tags(&mut self, _bucket: &str, _key: &str) -> BackendResult<Option<Vec<(String, String)>>> {
        Err(BackendError::not_implemented("object tagging"))
    }

    /// Replace the tags of the current object; `false` when there is no such object.
    fn set_tags(
        &mut self,
        _bucket: &str,
        _key: &str,
        _tags: Vec<(String, String)>,
    ) -> BackendResult<bool> {
        Err(BackendError::not_implemented("object tagging"))
    }

    /// The stored document of a bucket sub-resource (`policy`, `cors`, ...).
    fn bucket_config(&mut self, _bucket: &str, _name: &str) -> BackendResult<Option<Vec<u8>>> {
        Err(BackendError::not_implemented("bucket configuration"))
    }

    /// Store the document of a bucket sub-resource.
    fn set_bucket_config(&mut self, _bucket: &str, _name: &str, _doc: &[u8]) -> BackendResult<()> {
        Err(BackendError::not_implemented("bucket configuration"))
    }

    /// Remove the document of a bucket sub-resource.
    fn delete_bucket_config(&mut self, _bucket: &str, _name: &str) -> BackendResult<()> {
        Err(BackendError::not_implemented("bucket configuration"))
    }
}

impl<B: ObjectBackend + ?Sized> ObjectBackend for Box<B> {
    fn list_buckets(&mut self) -> BackendResult<Vec<BucketEntry>> {
        (**self).list_buckets()
    }
    fn bucket_exists(&mut self, name: &str) -> BackendResult<bool> {
        (**self).bucket_exists(name)
    }
    fn create_bucket(&mut self, name: &str, now_ms: u64) -> BackendResult<bool> {
        (**self).create_bucket(name, now_ms)
    }
    fn delete_bucket(&mut self, name: &str) -> BackendResult<()> {
        (**self).delete_bucket(name)
    }
    fn get(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
    ) -> BackendResult<Found<StoredObject>> {
        (**self).get(bucket, key, version)
    }
    fn head(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
    ) -> BackendResult<Found<ObjectInfo>> {
        (**self).head(bucket, key, version)
    }
    fn put_atomic(&mut self, req: &PutRequest<'_>) -> BackendResult<Stored> {
        (**self).put_atomic(req)
    }
    fn put_if_absent(&mut self, req: &PutRequest<'_>) -> BackendResult<Option<Stored>> {
        (**self).put_if_absent(req)
    }
    fn put_if_match(&mut self, req: &PutRequest<'_>, etag: &str) -> BackendResult<Option<Stored>> {
        (**self).put_if_match(req, etag)
    }
    fn delete(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
        now_ms: u64,
    ) -> BackendResult<Deleted> {
        (**self).delete(bucket, key, version, now_ms)
    }
    fn list(
        &mut self,
        bucket: &str,
        prefix: &str,
        start_after: &str,
        limit: usize,
    ) -> BackendResult<Vec<ListedObject>> {
        (**self).list(bucket, prefix, start_after, limit)
    }
    fn create_upload(
        &mut self,
        bucket: &str,
        key: &str,
        attrs: &ObjectAttrs,
        now_ms: u64,
    ) -> BackendResult<String> {
        (**self).create_upload(bucket, key, attrs, now_ms)
    }
    fn upload(&mut self, bucket: &str, id: &str) -> BackendResult<Option<UploadEntry>> {
        (**self).upload(bucket, id)
    }
    fn list_uploads(&mut self, bucket: &str, prefix: &str) -> BackendResult<Vec<UploadEntry>> {
        (**self).list_uploads(bucket, prefix)
    }
    fn put_part(
        &mut self,
        bucket: &str,
        id: &str,
        number: u32,
        data: &[u8],
    ) -> BackendResult<String> {
        (**self).put_part(bucket, id, number, data)
    }
    fn list_parts(&mut self, bucket: &str, id: &str) -> BackendResult<Vec<PartEntry>> {
        (**self).list_parts(bucket, id)
    }
    fn abort_upload(&mut self, bucket: &str, id: &str) -> BackendResult<bool> {
        (**self).abort_upload(bucket, id)
    }
    fn complete_upload(
        &mut self,
        bucket: &str,
        id: &str,
        numbers: &[u32],
        now_ms: u64,
    ) -> BackendResult<Stored> {
        (**self).complete_upload(bucket, id, numbers, now_ms)
    }
    fn corrupt(&mut self, bucket: &str, key: &str, data: &[u8], now_ms: u64) -> BackendResult<()> {
        (**self).corrupt(bucket, key, data, now_ms)
    }
    fn versioning(&mut self, bucket: &str) -> BackendResult<Option<String>> {
        (**self).versioning(bucket)
    }
    fn set_versioning(&mut self, bucket: &str, status: &str) -> BackendResult<()> {
        (**self).set_versioning(bucket, status)
    }
    fn list_versions(&mut self, bucket: &str, prefix: &str) -> BackendResult<Vec<VersionEntry>> {
        (**self).list_versions(bucket, prefix)
    }
    fn tags(&mut self, bucket: &str, key: &str) -> BackendResult<Option<Vec<(String, String)>>> {
        (**self).tags(bucket, key)
    }
    fn set_tags(
        &mut self,
        bucket: &str,
        key: &str,
        tags: Vec<(String, String)>,
    ) -> BackendResult<bool> {
        (**self).set_tags(bucket, key, tags)
    }
    fn bucket_config(&mut self, bucket: &str, name: &str) -> BackendResult<Option<Vec<u8>>> {
        (**self).bucket_config(bucket, name)
    }
    fn set_bucket_config(&mut self, bucket: &str, name: &str, doc: &[u8]) -> BackendResult<()> {
        (**self).set_bucket_config(bucket, name, doc)
    }
    fn delete_bucket_config(&mut self, bucket: &str, name: &str) -> BackendResult<()> {
        (**self).delete_bucket_config(bucket, name)
    }
}
