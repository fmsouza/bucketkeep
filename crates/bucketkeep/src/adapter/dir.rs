//! `DirBackend`: objects as files under a root folder.
//!
//! The layout is the one a bucket has: `<root>/<bucket>/<key>`, with `/` in a key becoming a
//! subfolder. Copy `<root>/<bucket>` to a real bucket with `rclone` or `mc mirror` and every
//! object keeps its key and its bytes. The one exception is a key a host filesystem cannot
//! store as a file name; see [Escaped names](#escaped-names).
//!
//! # Escaped names
//!
//! Windows forbids `<>:"|?*` and control characters in file names, strips a trailing dot or
//! space, and reserves device names such as `CON` and `NUL.txt`. S3 keys may have all of them,
//! and a folder written on one system must work on another, so on **every** platform each such
//! path segment is stored under a reversible `%XX` name (`d<e>` is the file `d%3Ce%3E`, `con`
//! is `%63on`, `a.` is `a%2E`; the rules live in `escape.rs`). A literal `%` is escaped (as
//! `%25`) only where it would otherwise read as one of these escapes, so no key and no escaped
//! key share a file name and ordinary keys, including URL-encoded ones such as `a%20b`, keep
//! their names. Listings decode the names and order the decoded keys, so continuation tokens
//! and prefixes behave as on S3. A file whose name is not the escaped form of any key (made by
//! another tool) is not an object and is not listed. Uploading such a folder to a real bucket
//! with `rclone` stores the escaped names as keys; escaped names are the exception to the
//! byte-for-byte layout.
//!
//! This is the one module besides `fs` and `sync::state` that touches `std::fs`: it *is* the
//! filesystem layer of the adapter.
//!
//! # Atomicity
//!
//! Every write goes to a temporary file in the target's folder (named `.bk-tmp-…`, never listed
//! and never accepted as a key), is flushed, then renamed into place: a reader sees the old
//! object or the new one, and a crash leaves one of them plus, at worst, a stray temporary file.
//! `put_if_absent` links the finished temporary file to the key (`hard_link` fails if the key
//! exists), so two writers racing on a key get exactly one winner without any lock. Where the
//! filesystem cannot hard-link, and for `If-Match`, deletes and plain writes, the adapter takes
//! an exclusive advisory lock on `<root>/.bk-lock` around the check and the rename. Advisory
//! locks are what the OS gives; a filesystem without them (some network shares) loses the
//! `If-Match` guarantee between processes, not the atomic replacement.
//!
//! # Limits
//!
//! The ETag of an object is the MD5 of its content (also after a multipart upload), computed
//! when asked, so listings and `HEAD` read every object they report. Content types, user
//! metadata and tags have nowhere to live in a plain folder and are not kept; neither are
//! versions, bucket configuration or tagging calls (they answer `501`). Keys that would
//! escape the bucket folder (`..`, absolute paths, backslashes, NUL), name a temporary file or
//! need more than 255 bytes of file name once escaped are refused with `400 InvalidArgument`; a key that is also a folder of
//! other keys (`a` next to `a/b`) is refused with `409`. The folder should be case-sensitive:
//! `A` and `a` are two keys here and one file on a case-insensitive filesystem. Symbolic links
//! are never followed or listed.

use std::collections::hash_map::RandomState;
use std::fs::{self, File, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use super::backend::{
    BackendError, BackendResult, BucketEntry, Deleted, Found, ListedObject, ObjectAttrs,
    ObjectBackend, ObjectInfo, PartEntry, PutRequest, Stored, StoredObject, UploadEntry,
};
use super::escape::{escape_segment, unescape_segment};
use crate::crypto::Md5Hasher;
use crate::encoding::hex;
use crate::fs::TEMP_PREFIX;
use crate::json::{self, Value};
use crate::{Error, Result};

/// Folder under the root that holds staged multipart parts (a bucket cannot start with `.`).
const UPLOADS_DIR: &str = ".bk-uploads";
/// The advisory lock file under the root.
const LOCK_FILE: &str = ".bk-lock";
/// S3's key length limit.
const MAX_KEY_BYTES: usize = 1024;
/// File names longer than this do not exist on any common filesystem.
const MAX_SEGMENT_BYTES: usize = 255;
/// How many times a write retries when a folder it just made is pruned from under it.
const RETRIES: usize = 5;

/// Objects stored as files under a root folder, one subfolder per bucket.
#[derive(Debug, Clone)]
pub struct DirBackend {
    root: PathBuf,
}

impl DirBackend {
    /// A backend over `root`, created if it does not exist.
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        fs::create_dir_all(&root)
            .map_err(|e| Error::Io(format!("create {}: {e}", root.display())))?;
        Ok(Self { root })
    }

    /// The root folder.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The folder of `bucket`.
    pub fn bucket_path(&self, bucket: &str) -> BackendResult<PathBuf> {
        check_bucket_name(bucket)?;
        Ok(self.root.join(bucket))
    }

    /// The file `key` is stored in.
    pub fn object_path(&self, bucket: &str, key: &str) -> BackendResult<PathBuf> {
        let mut path = self.bucket_path(bucket)?;
        for segment in check_key(key)? {
            path.push(segment);
        }
        Ok(path)
    }

    fn uploads_path(&self, bucket: &str) -> PathBuf {
        self.root.join(UPLOADS_DIR).join(bucket)
    }

    fn upload_path(&self, bucket: &str, id: &str) -> BackendResult<Option<PathBuf>> {
        check_bucket_name(bucket)?;
        Ok(valid_upload_id(id).then(|| self.uploads_path(bucket).join(id)))
    }

    /// Run `f` holding the exclusive lock on the whole folder.
    fn locked<T>(&self, f: impl FnOnce() -> BackendResult<T>) -> BackendResult<T> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.root.join(LOCK_FILE))
            .map_err(|e| io_fail("open lock file", &e))?;
        match lock.lock() {
            Ok(()) => {}
            // A filesystem without locks: carry on, as documented.
            Err(e) if e.kind() == ErrorKind::Unsupported => {}
            Err(e) => return Err(io_fail("lock the folder", &e)),
        }
        let out = f();
        drop(lock);
        out
    }

    /// Write `body` to a new temporary file in `dir` (made if missing) and flush it.
    fn stage(&self, dir: &Path, body: &[u8], now_ms: u64) -> BackendResult<PathBuf> {
        let mut file_and_path = self.create_temp(dir)?;
        let written = (|| {
            file_and_path.0.write_all(body)?;
            stamp(&file_and_path.0, now_ms);
            file_and_path.0.sync_all()
        })();
        match written {
            Ok(()) => Ok(file_and_path.1),
            Err(e) => {
                let _ = fs::remove_file(&file_and_path.1);
                Err(io_fail("write", &e))
            }
        }
    }

    fn create_temp(&self, dir: &Path) -> BackendResult<(File, PathBuf)> {
        let mut last = None;
        for _ in 0..RETRIES * 4 {
            fs::create_dir_all(dir).map_err(|e| io_fail("create folder", &e))?;
            let path = dir.join(format!("{TEMP_PREFIX}{}", random_hex()));
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(f) => return Ok((f, path)),
                // The folder was pruned, or the name taken, between the check and the create.
                Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::AlreadyExists) => {
                    last = Some(e);
                }
                Err(e) => return Err(io_fail("create temporary file", &e)),
            }
        }
        Err(last.map_or_else(
            || BackendError::internal("cannot create a temporary file"),
            |e| io_fail("create temporary file", &e),
        ))
    }

    /// Move the finished temporary file onto `target`, under the folder lock, when `guard`
    /// holds; `false` (and the temporary file removed) when it does not.
    fn commit(&self, temp: &Path, target: &Path, guard: Guard<'_>) -> BackendResult<bool> {
        let done = self.locked(|| {
            if fs::metadata(target).is_ok_and(|m| m.is_dir()) {
                return Err(conflict(target));
            }
            let holds = match guard {
                Guard::Any => true,
                Guard::Absent => fs::symlink_metadata(target).is_err(),
                Guard::Match(etag) => {
                    describe(target)?.is_some_and(|current| same_etag(&current.etag, etag))
                }
            };
            if holds {
                fs::rename(temp, target).map_err(|e| io_fail("rename into place", &e))?;
            }
            Ok(holds)
        });
        if !matches!(done, Ok(true)) {
            let _ = fs::remove_file(temp);
        }
        done
    }

    fn write_object(
        &self,
        req: &PutRequest<'_>,
        guard: Guard<'_>,
    ) -> BackendResult<Option<Stored>> {
        let target = self.object_path(req.bucket, req.key)?;
        let dir = target
            .parent()
            .ok_or_else(|| BackendError::internal("key without a folder"))?;
        let temp = self.stage(dir, req.body, req.now_ms)?;
        let etag = etag_of(req.body);
        Ok(self.commit(&temp, &target, guard)?.then_some(Stored {
            etag,
            version_id: None,
            last_modified_ms: req.now_ms,
        }))
    }

    /// Remove `dir` and its parents up to (not including) `stop`, while they are empty.
    fn prune(dir: &Path, stop: &Path) {
        let mut cur = dir;
        while cur != stop && cur.starts_with(stop) {
            if fs::remove_dir(cur).is_err() {
                break;
            }
            match cur.parent() {
                Some(p) => cur = p,
                None => break,
            }
        }
    }

    fn walk(
        dir: &Path,
        rel: &str,
        q: &ListQuery<'_>,
        out: &mut Vec<ListedObject>,
    ) -> BackendResult<()> {
        let read = match fs::read_dir(dir) {
            Ok(r) => r,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(io_fail("list folder", &e)),
        };
        // (key segment, file name, is a folder)
        let mut entries: Vec<(String, String, bool)> = Vec::new();
        for item in read {
            let item = item.map_err(|e| io_fail("list folder", &e))?;
            let Ok(name) = item.file_name().into_string() else {
                continue;
            };
            if name.starts_with(TEMP_PREFIX) {
                continue;
            }
            let Ok(kind) = item.file_type() else { continue };
            // A name this backend would not have written (it is not the escaped form of any
            // key) is not an object: it could never be read back under the key it spells.
            let segment = unescape_segment(&name);
            if escape_segment(&segment) != name {
                continue;
            }
            if kind.is_dir() {
                entries.push((format!("{segment}/"), name, true));
            } else if kind.is_file() {
                entries.push((segment, name, false));
            }
        }
        // A file sorts by its key segment, a folder by `segment/`, which every key inside
        // starts with: walking in this order yields keys in byte order, whatever the file
        // names are.
        entries.sort();
        for (segment, file_name, is_dir) in entries {
            if out.len() >= q.limit {
                return Ok(());
            }
            let key = format!("{rel}{segment}");
            if is_dir {
                let reachable = key.starts_with(q.prefix) || q.prefix.starts_with(&key);
                let past = key.as_str() < q.after && !q.after.starts_with(&key);
                if reachable && !past {
                    Self::walk(&dir.join(&file_name), &key, q, out)?;
                }
            } else if key.starts_with(q.prefix) && key.as_str() > q.after {
                // Gone since the folder was read, or not a regular file any more: skip.
                if let Some(info) = describe(&dir.join(&file_name))? {
                    out.push(ListedObject {
                        key,
                        size: info.size,
                        etag: info.etag,
                        last_modified_ms: info.last_modified_ms,
                    });
                }
            }
        }
        Ok(())
    }

    fn upload_meta(path: &Path) -> BackendResult<Option<(String, u64)>> {
        let text = match fs::read_to_string(path.join("upload.json")) {
            Ok(t) => t,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(io_fail("read upload", &e)),
        };
        let doc = json::parse(&text).map_err(|e| BackendError::internal(e.to_string()))?;
        let key = doc.get("key").and_then(Value::as_str);
        let initiated = doc.get("initiated").and_then(Value::as_u64);
        Ok(key.zip(initiated).map(|(k, i)| (k.to_string(), i)))
    }

    fn parts_of(path: &Path) -> BackendResult<Vec<(PartEntry, PathBuf)>> {
        let read = match fs::read_dir(path) {
            Ok(r) => r,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(io_fail("list parts", &e)),
        };
        let mut parts = Vec::new();
        for item in read {
            let item = item.map_err(|e| io_fail("list parts", &e))?;
            let name = item.file_name().to_string_lossy().into_owned();
            let Some(rest) = name.strip_prefix("part-") else {
                continue;
            };
            let Some((number, etag)) = rest.split_once('-') else {
                continue;
            };
            let Ok(number) = number.parse::<u32>() else {
                continue;
            };
            let Ok(meta) = item.metadata() else { continue };
            parts.push((
                PartEntry {
                    number,
                    size: meta.len(),
                    etag: format!("\"{etag}\""),
                },
                item.path(),
            ));
        }
        parts.sort_by_key(|(p, _)| p.number);
        Ok(parts)
    }
}

/// What must hold of the key, under the lock, for a write to go through.
#[derive(Debug, Clone, Copy)]
enum Guard<'a> {
    Any,
    Absent,
    Match(&'a str),
}

struct ListQuery<'a> {
    prefix: &'a str,
    after: &'a str,
    limit: usize,
}

fn io_fail(context: &str, e: &std::io::Error) -> BackendError {
    match e.kind() {
        ErrorKind::NotADirectory | ErrorKind::IsADirectory | ErrorKind::AlreadyExists => {
            BackendError::new(
                409,
                "InvalidRequest",
                format!("{context}: the key collides with a folder or an object ({e})"),
            )
        }
        ErrorKind::InvalidFilename => {
            BackendError::invalid_key(format!("{context}: not a usable file name ({e})"))
        }
        _ => BackendError::internal(format!("{context}: {e}")),
    }
}

fn conflict(target: &Path) -> BackendError {
    BackendError::new(
        409,
        "InvalidRequest",
        format!("{} is a folder of other keys", target.display()),
    )
}

fn etag_of(data: &[u8]) -> String {
    format!("\"{}\"", hex::encode(&crate::crypto::md5(data)))
}

fn ms_of(time: std::io::Result<std::time::SystemTime>) -> u64 {
    time.ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Give `file` the adapter's clock as its modification time (best effort: it is what listings
/// report as `LastModified`).
fn stamp(file: &File, now_ms: u64) {
    let _ = file.set_modified(UNIX_EPOCH + Duration::from_millis(now_ms));
}

fn random_hex() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    // `RandomState` is seeded from the OS once per process and perturbed per instance, so
    // names differ across processes as well as calls; `create_new` settles any collision.
    let word = |salt: u64| {
        let mut h = RandomState::new().build_hasher();
        h.write_u64(salt);
        h.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
        h.finish()
    };
    format!("{:016x}{:016x}", word(1), word(2))
}

fn valid_upload_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Bucket names become folder names as they are (they are not escaped), so on Windows they
/// must already be storable there.
#[cfg(windows)]
fn bucket_folder_ok(name: &str) -> bool {
    crate::fs::windows_safe_segment(name)
}

#[cfg(not(windows))]
fn bucket_folder_ok(_name: &str) -> bool {
    true
}

fn check_bucket_name(name: &str) -> BackendResult<()> {
    let bad = name.is_empty()
        || name.len() > MAX_SEGMENT_BYTES
        || name.starts_with('.')
        || name.contains(['/', '\\', '\0'])
        || !bucket_folder_ok(name);
    if bad {
        return Err(BackendError::new(
            400,
            "InvalidBucketName",
            format!("`{name}` cannot name a folder"),
        ));
    }
    Ok(())
}

/// The folders and file name `key` maps to (each segment [escaped](escape_segment) where the
/// host filesystem could not hold it), or the error that refuses it.
fn check_key(key: &str) -> BackendResult<Vec<String>> {
    let refuse = |why: &str| Err(BackendError::invalid_key(format!("key `{key}`: {why}")));
    if key.is_empty() || key.len() > MAX_KEY_BYTES {
        return refuse("empty or longer than 1024 bytes");
    }
    if key.contains(['\0', '\\']) {
        return refuse("NUL and backslash are not allowed");
    }
    if key.starts_with('/') {
        return refuse("an absolute path");
    }
    let mut segments = Vec::new();
    for seg in key.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return refuse("empty, `.` and `..` path segments are not allowed");
        }
        if seg.starts_with(TEMP_PREFIX) {
            return refuse("the name is reserved for temporary files");
        }
        let name = escape_segment(seg);
        if name.len() > MAX_SEGMENT_BYTES {
            return refuse("a path segment is longer than 255 bytes (once escaped)");
        }
        segments.push(name);
    }
    Ok(segments)
}

/// What is stored at `path`, hashing its content; `None` when there is no regular file.
fn describe(path: &Path) -> BackendResult<Option<ObjectInfo>> {
    let Some(mut file) = open_regular(path)? else {
        return Ok(None);
    };
    let meta = file.metadata().map_err(|e| io_fail("stat", &e))?;
    let mut hasher = Md5Hasher::new();
    let mut size = 0u64;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).map_err(|e| io_fail("read", &e))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        size += n as u64;
    }
    Ok(Some(ObjectInfo {
        etag: format!("\"{}\"", hex::encode(&hasher.finish())),
        size,
        last_modified_ms: ms_of(meta.modified()),
        attrs: ObjectAttrs::default(),
        version_id: None,
    }))
}

/// `path` opened for reading, when it is a regular file (not a link, not a folder).
fn open_regular(path: &Path) -> BackendResult<Option<File>> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_file() => {}
        Ok(_) => return Ok(None),
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(None);
        }
        Err(e) => return Err(io_fail("stat", &e)),
    }
    match File::open(path) {
        Ok(f) => Ok(Some(f)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_fail("open", &e)),
    }
}

fn same_etag(a: &str, b: &str) -> bool {
    a.trim_matches('"') == b.trim_matches('"')
}

impl ObjectBackend for DirBackend {
    fn list_buckets(&mut self) -> BackendResult<Vec<BucketEntry>> {
        let read = fs::read_dir(&self.root).map_err(|e| io_fail("list buckets", &e))?;
        let mut out = Vec::new();
        for item in read {
            let item = item.map_err(|e| io_fail("list buckets", &e))?;
            let Ok(name) = item.file_name().into_string() else {
                continue;
            };
            let Ok(meta) = item.metadata() else { continue };
            if name.starts_with('.') || !meta.is_dir() {
                continue;
            }
            let created = meta.created().or_else(|_| meta.modified());
            out.push(BucketEntry {
                name,
                created_ms: ms_of(created),
            });
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    fn bucket_exists(&mut self, name: &str) -> BackendResult<bool> {
        Ok(check_bucket_name(name).is_ok()
            && fs::symlink_metadata(self.root.join(name)).is_ok_and(|m| m.is_dir()))
    }

    fn create_bucket(&mut self, name: &str, _now_ms: u64) -> BackendResult<bool> {
        let path = self.bucket_path(name)?;
        match fs::create_dir(&path) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == ErrorKind::AlreadyExists && path.is_dir() => Ok(false),
            Err(e) => Err(io_fail("create bucket", &e)),
        }
    }

    fn delete_bucket(&mut self, name: &str) -> BackendResult<()> {
        let path = self.bucket_path(name)?;
        if !self.list(name, "", "", 1)?.is_empty() {
            return Err(BackendError::new(
                409,
                "BucketNotEmpty",
                "The bucket you tried to delete is not empty",
            ));
        }
        // Only stray temporary files and empty folders are left.
        fs::remove_dir_all(&path).map_err(|e| io_fail("delete bucket", &e))?;
        let _ = fs::remove_dir_all(self.uploads_path(name));
        Ok(())
    }

    fn get(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
    ) -> BackendResult<Found<StoredObject>> {
        let path = self.object_path(bucket, key)?;
        if version.is_some_and(|v| v != "null") {
            return Ok(Found::Missing);
        }
        let Some(mut file) = open_regular(&path)? else {
            return Ok(Found::Missing);
        };
        let meta = file.metadata().map_err(|e| io_fail("stat", &e))?;
        let mut data = Vec::new();
        file.read_to_end(&mut data)
            .map_err(|e| io_fail("read", &e))?;
        Ok(Found::Present(StoredObject {
            info: ObjectInfo {
                etag: etag_of(&data),
                size: data.len() as u64,
                last_modified_ms: ms_of(meta.modified()),
                attrs: ObjectAttrs::default(),
                version_id: None,
            },
            data,
        }))
    }

    fn head(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
    ) -> BackendResult<Found<ObjectInfo>> {
        let path = self.object_path(bucket, key)?;
        if version.is_some_and(|v| v != "null") {
            return Ok(Found::Missing);
        }
        Ok(describe(&path)?.map_or(Found::Missing, Found::Present))
    }

    fn put_atomic(&mut self, req: &PutRequest<'_>) -> BackendResult<Stored> {
        self.write_object(req, Guard::Any)?
            .ok_or_else(|| BackendError::internal("an unconditional write was refused"))
    }

    fn put_if_absent(&mut self, req: &PutRequest<'_>) -> BackendResult<Option<Stored>> {
        let target = self.object_path(req.bucket, req.key)?;
        let dir = target
            .parent()
            .ok_or_else(|| BackendError::internal("key without a folder"))?;
        let temp = self.stage(dir, req.body, req.now_ms)?;
        let stored = Stored {
            etag: etag_of(req.body),
            version_id: None,
            last_modified_ms: req.now_ms,
        };
        // Linking publishes the finished file under the key only if the key is free.
        match fs::hard_link(&temp, &target) {
            Ok(()) => {
                let _ = fs::remove_file(&temp);
                Ok(Some(stored))
            }
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                let _ = fs::remove_file(&temp);
                if fs::metadata(&target).is_ok_and(|m| m.is_dir()) {
                    return Err(conflict(&target));
                }
                Ok(None)
            }
            // No hard links here (FAT, some shares): check and rename under the lock instead.
            Err(_) => Ok(self
                .commit(&temp, &target, Guard::Absent)?
                .then_some(stored)),
        }
    }

    fn put_if_match(&mut self, req: &PutRequest<'_>, etag: &str) -> BackendResult<Option<Stored>> {
        self.write_object(req, Guard::Match(etag))
    }

    fn delete(
        &mut self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
        _now_ms: u64,
    ) -> BackendResult<Deleted> {
        let path = self.object_path(bucket, key)?;
        if let Some(v) = version
            && v != "null"
        {
            return Ok(Deleted {
                version_id: Some(v.to_string()),
                delete_marker: false,
            });
        }
        let meta = fs::symlink_metadata(&path);
        if meta.as_ref().is_ok_and(|m| m.file_type().is_file()) {
            self.locked(|| match fs::remove_file(&path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
                Err(e) => Err(io_fail("delete", &e)),
            })?;
            if let Some(parent) = path.parent() {
                Self::prune(parent, &self.bucket_path(bucket)?);
            }
        }
        Ok(Deleted::default())
    }

    fn list(
        &mut self,
        bucket: &str,
        prefix: &str,
        start_after: &str,
        limit: usize,
    ) -> BackendResult<Vec<ListedObject>> {
        let root = self.bucket_path(bucket)?;
        let mut out = Vec::new();
        let q = ListQuery {
            prefix,
            after: start_after,
            limit,
        };
        Self::walk(&root, "", &q, &mut out)?;
        Ok(out)
    }

    fn create_upload(
        &mut self,
        bucket: &str,
        key: &str,
        _attrs: &ObjectAttrs,
        now_ms: u64,
    ) -> BackendResult<String> {
        check_key(key)?;
        check_bucket_name(bucket)?;
        let id = random_hex();
        let dir = self.uploads_path(bucket).join(&id);
        fs::create_dir_all(&dir).map_err(|e| io_fail("create upload", &e))?;
        let doc = Value::object([
            ("key", Value::String(key.to_string())),
            ("initiated", Value::Number(now_ms.to_string())),
        ])
        .to_json();
        fs::write(dir.join("upload.json"), doc).map_err(|e| io_fail("create upload", &e))?;
        Ok(id)
    }

    fn upload(&mut self, bucket: &str, id: &str) -> BackendResult<Option<UploadEntry>> {
        let Some(path) = self.upload_path(bucket, id)? else {
            return Ok(None);
        };
        Ok(
            Self::upload_meta(&path)?.map(|(key, initiated_ms)| UploadEntry {
                id: id.to_string(),
                key,
                initiated_ms,
            }),
        )
    }

    fn list_uploads(&mut self, bucket: &str, prefix: &str) -> BackendResult<Vec<UploadEntry>> {
        check_bucket_name(bucket)?;
        let read = match fs::read_dir(self.uploads_path(bucket)) {
            Ok(r) => r,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(io_fail("list uploads", &e)),
        };
        let mut out = Vec::new();
        for item in read {
            let item = item.map_err(|e| io_fail("list uploads", &e))?;
            let id = item.file_name().to_string_lossy().into_owned();
            if !valid_upload_id(&id) {
                continue;
            }
            if let Some((key, initiated_ms)) = Self::upload_meta(&item.path())?
                && key.starts_with(prefix)
            {
                out.push(UploadEntry {
                    id,
                    key,
                    initiated_ms,
                });
            }
        }
        out.sort_by(|a, b| (a.initiated_ms, &a.id).cmp(&(b.initiated_ms, &b.id)));
        Ok(out)
    }

    fn put_part(
        &mut self,
        bucket: &str,
        id: &str,
        number: u32,
        data: &[u8],
    ) -> BackendResult<String> {
        let no_upload = || BackendError::new(404, "NoSuchUpload", "no such upload");
        let dir = self.upload_path(bucket, id)?.ok_or_else(no_upload)?;
        if Self::upload_meta(&dir)?.is_none() {
            return Err(no_upload());
        }
        let etag = etag_of(data);
        let temp = self.stage(&dir, data, 0)?;
        let name = format!("part-{number:05}-{}", etag.trim_matches('"'));
        fs::rename(&temp, dir.join(&name)).map_err(|e| {
            let _ = fs::remove_file(&temp);
            io_fail("stage part", &e)
        })?;
        // An earlier upload of the same part number is replaced.
        for (part, path) in Self::parts_of(&dir)? {
            if part.number == number && path.file_name().is_none_or(|n| n != name.as_str()) {
                let _ = fs::remove_file(path);
            }
        }
        Ok(etag)
    }

    fn list_parts(&mut self, bucket: &str, id: &str) -> BackendResult<Vec<PartEntry>> {
        let dir = self
            .upload_path(bucket, id)?
            .ok_or_else(|| BackendError::new(404, "NoSuchUpload", "no such upload"))?;
        Ok(Self::parts_of(&dir)?.into_iter().map(|(p, _)| p).collect())
    }

    fn abort_upload(&mut self, bucket: &str, id: &str) -> BackendResult<bool> {
        let Some(dir) = self.upload_path(bucket, id)? else {
            return Ok(false);
        };
        if Self::upload_meta(&dir)?.is_none() {
            return Ok(false);
        }
        fs::remove_dir_all(&dir).map_err(|e| io_fail("abort upload", &e))?;
        Ok(true)
    }

    fn complete_upload(
        &mut self,
        bucket: &str,
        id: &str,
        numbers: &[u32],
        now_ms: u64,
    ) -> BackendResult<Stored> {
        let no_upload = || BackendError::new(404, "NoSuchUpload", "no such upload");
        let dir = self.upload_path(bucket, id)?.ok_or_else(no_upload)?;
        let (key, _) = Self::upload_meta(&dir)?.ok_or_else(no_upload)?;
        let staged = Self::parts_of(&dir)?;
        let target = self.object_path(bucket, &key)?;
        let folder = target
            .parent()
            .ok_or_else(|| BackendError::internal("key without a folder"))?;
        let (mut out, temp) = self.create_temp(folder)?;
        let joined = (|| {
            let mut hasher = Md5Hasher::new();
            let mut buf = vec![0u8; 64 * 1024];
            for n in numbers {
                let (_, path) = staged
                    .iter()
                    .find(|(p, _)| p.number == *n)
                    .ok_or_else(|| BackendError::new(400, "InvalidPart", "part not staged"))?;
                let mut part = File::open(path).map_err(|e| io_fail("read part", &e))?;
                loop {
                    let read = part.read(&mut buf).map_err(|e| io_fail("read part", &e))?;
                    if read == 0 {
                        break;
                    }
                    hasher.update(&buf[..read]);
                    out.write_all(&buf[..read])
                        .map_err(|e| io_fail("write", &e))?;
                }
            }
            stamp(&out, now_ms);
            out.sync_all().map_err(|e| io_fail("write", &e))?;
            Ok(format!("\"{}\"", hex::encode(&hasher.finish())))
        })();
        let etag = match joined {
            Ok(etag) => etag,
            Err(e) => {
                let _ = fs::remove_file(&temp);
                return Err(e);
            }
        };
        self.commit(&temp, &target, Guard::Any)?;
        let _ = fs::remove_dir_all(&dir);
        Ok(Stored {
            etag,
            version_id: None,
            last_modified_ms: now_ms,
        })
    }
}

#[cfg(test)]
#[path = "dir_testkit_test.rs"]
pub(crate) mod testkit;

#[cfg(test)]
#[path = "dir_test.rs"]
mod tests;
