//! Local trees: scan a directory into [`LocalEntry`]s and apply a [`SyncPlan`] to it.
//!
//! Never follows a symlink: scanning records links as links, and no write goes through a
//! directory that is a symlink. Downloads are written to a temporary file beside the target,
//! flushed, then renamed into place. Symlinks whose target climbs out of the tree are not
//! created.

use std::fs::{self, File, Metadata};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use crate::http::Transport;
use crate::sync::{
    BaseEntry, BaseIndex, ContentHasher, Entry, Hlc, Kind, LocalEntry, LogicalPath, PutOptions,
    RESERVED_ROOT, Replica, StateStore, SyncPlan,
};
use crate::{Error, Result};

/// Prefix of the temporary files downloads write first (scans skip them).
/// How many numbered conflict-copy names to try before giving up.
const MAX_COPY_ATTEMPTS: u32 = 1_000;

pub const TEMP_PREFIX: &str = ".bk-tmp-";

/// A scanned tree.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Scan {
    /// Entries by path.
    pub entries: Vec<LocalEntry>,
    /// Names that are not portable logical paths (not UTF-8, backslashes, ...), left alone.
    pub skipped: Vec<String>,
}

/// What [`apply`] or [`sync_tree`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApplyReport {
    /// Paths written into the replica.
    pub uploaded: usize,
    /// Paths written locally.
    pub downloaded: usize,
    /// Paths deleted locally.
    pub deleted_local: usize,
    /// Paths deleted in the replica.
    pub deleted_remote: usize,
    /// Conflict copies created.
    pub conflict_copies: Vec<LogicalPath>,
    /// Paths that differ only in case.
    pub case_collisions: Vec<Vec<LogicalPath>>,
    /// Paths left alone, with the reason.
    pub skipped: Vec<(LogicalPath, String)>,
    /// Local names that are not portable paths.
    pub unscannable: Vec<String>,
}

impl ApplyReport {
    /// Whether nothing happened and nothing needs attention.
    pub fn is_noop(&self) -> bool {
        *self == Self::default()
    }
}

fn io(context: &str, e: &std::io::Error) -> Error {
    Error::Io(format!("{context}: {e}"))
}

fn mtime_ms(meta: &Metadata) -> u64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(unix)]
fn mode_of(meta: &Metadata) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;
    Some(meta.permissions().mode() & 0o7777)
}

#[cfg(not(unix))]
fn mode_of(_meta: &Metadata) -> Option<u32> {
    None
}

fn hash_file(path: &Path, hasher: &ContentHasher) -> Result<String> {
    let mut f = File::open(path).map_err(|e| io("open", &e))?;
    let mut h = hasher.clone();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf).map_err(|e| io("read", &e))?;
        if n == 0 {
            return Ok(h.finish());
        }
        h.update(&buf[..n]);
    }
}

/// The local entry for `full`, hashing files only when `known_hash` is `None`.
fn entry_of(
    path: LogicalPath,
    full: &Path,
    meta: &Metadata,
    known_hash: Option<String>,
    hasher: &ContentHasher,
) -> Result<Option<LocalEntry>> {
    let ft = meta.file_type();
    let (kind, size, content_hash, target) = if ft.is_symlink() {
        let target = fs::read_link(full).map_err(|e| io("read link", &e))?;
        match target.to_str() {
            Some(t) => (Kind::Symlink, 0, None, Some(t.to_string())),
            None => return Ok(None),
        }
    } else if ft.is_dir() {
        (Kind::Dir, 0, None, None)
    } else if ft.is_file() {
        let hash = match known_hash {
            Some(h) => h,
            None => hash_file(full, hasher)?,
        };
        (Kind::File, meta.len(), Some(hash), None)
    } else {
        return Ok(None);
    };
    Ok(Some(LocalEntry {
        path,
        kind,
        size,
        mtime_ms: mtime_ms(meta),
        mode: if kind == Kind::Symlink {
            None
        } else {
            mode_of(meta)
        },
        content_hash,
        target,
    }))
}

/// Scan `root`, hashing files with `hasher` (the replica's `content_hasher()`). A file's hash
/// is reused from `base` when its size and mtime are unchanged.
pub fn scan(root: &Path, base: &BaseIndex, hasher: &ContentHasher) -> Result<Scan> {
    let mut out = Scan::default();
    let mut stack = vec![(root.to_path_buf(), String::new())];
    while let Some((dir, rel)) = stack.pop() {
        let read = fs::read_dir(&dir).map_err(|e| io("list directory", &e))?;
        for item in read {
            let item = item.map_err(|e| io("list directory", &e))?;
            let name = item.file_name();
            let Some(name) = name.to_str() else {
                out.skipped.push(format!("{rel}{}", name.to_string_lossy()));
                continue;
            };
            if name.starts_with(TEMP_PREFIX) || (rel.is_empty() && name == RESERVED_ROOT) {
                continue;
            }
            let rel_path = format!("{rel}{name}");
            let Ok(path) = LogicalPath::new(&rel_path) else {
                out.skipped.push(rel_path);
                continue;
            };
            let full = item.path();
            let meta = fs::symlink_metadata(&full).map_err(|e| io("stat", &e))?;
            let known = base
                .get(&path)
                .filter(|b| {
                    b.kind == Kind::File
                        && meta.is_file()
                        && b.size == meta.len()
                        && b.mtime_ms == mtime_ms(&meta)
                })
                .and_then(|b| b.content_hash.clone());
            if let Some(e) = entry_of(path, &full, &meta, known, hasher)? {
                if e.kind == Kind::Dir {
                    stack.push((full, format!("{rel_path}/")));
                }
                out.entries.push(e);
            }
        }
    }
    out.entries.sort_by(|a, b| a.path.cmp(&b.path));
    out.skipped.sort();
    Ok(out)
}

/// Whether `seg` is a device name Windows reserves (`CON`, `NUL`, `COM1`, …), with or without
/// an extension and in any case.
pub(crate) fn windows_device_name(seg: &str) -> bool {
    const DEVICES: [&str; 4] = ["con", "prn", "aux", "nul"];
    let stem = seg
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end_matches(' ')
        .to_ascii_lowercase();
    DEVICES.contains(&stem.as_str())
        || ((stem.starts_with("com") || stem.starts_with("lpt"))
            && stem.len() == 4
            && stem.as_bytes()[3].is_ascii_digit())
}

/// Whether Windows can hold a file or directory named `seg`: no reserved characters, no
/// control characters, no trailing dot or space, and not a device name.
#[cfg(any(windows, test))]
pub(crate) fn windows_safe_segment(seg: &str) -> bool {
    !windows_device_name(seg)
        && !seg
            .chars()
            .any(|c| c.is_control() || matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*'))
        && !seg.ends_with('.')
        && !seg.ends_with(' ')
}

#[cfg(windows)]
fn portable_segment(seg: &str) -> bool {
    windows_safe_segment(seg)
}

#[cfg(not(windows))]
fn portable_segment(_seg: &str) -> bool {
    true
}

/// Where `path` lives under `root`, refusing any parent that is a symlink or not a directory.
fn resolve(root: &Path, path: &LogicalPath) -> std::result::Result<PathBuf, String> {
    let segs: Vec<&str> = path.segments().collect();
    let mut cur = root.to_path_buf();
    for (i, seg) in segs.iter().enumerate() {
        if !portable_segment(seg) {
            return Err("the name is not valid on this platform".into());
        }
        if seg.starts_with(TEMP_PREFIX) {
            return Err("the name is reserved for temporary files".into());
        }
        cur.push(seg);
        if i + 1 < segs.len() {
            match fs::symlink_metadata(&cur) {
                Ok(m) if m.file_type().is_symlink() => {
                    return Err("a parent directory is a symlink".into());
                }
                Ok(m) if !m.is_dir() => return Err("a parent is not a directory".into()),
                _ => {}
            }
        }
    }
    Ok(cur)
}

/// Whether a link at `path` pointing at `target` stays inside the tree. `..` may only lead the
/// target: after a name, it could climb back out through a link that name resolves to, so every
/// link created here resolves inside the tree, and so does any chain of them.
fn link_stays_inside(path: &LogicalPath, target: &str) -> bool {
    if target.is_empty() || target.starts_with('/') || target.contains('\\') || target.contains(':')
    {
        return false;
    }
    let mut depth = path.segments().count().saturating_sub(1);
    let mut descended = false;
    for seg in target.split('/') {
        match seg {
            "" | "." => {}
            ".." if descended => return false,
            ".." => match depth.checked_sub(1) {
                Some(d) => depth = d,
                None => return false,
            },
            _ => descended = true,
        }
    }
    true
}

fn temp_name(now_ms: u64) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "{TEMP_PREFIX}{now_ms:x}-{:x}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

#[cfg(unix)]
fn set_mode(f: &File, mode: Option<u32>) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    match mode {
        Some(m) => f.set_permissions(fs::Permissions::from_mode(m & 0o7777)),
        None => Ok(()),
    }
}

#[cfg(not(unix))]
fn set_mode(_f: &File, _mode: Option<u32>) -> std::io::Result<()> {
    Ok(())
}

fn write_atomic(
    full: &Path,
    data: &[u8],
    mtime_ms: u64,
    mode: Option<u32>,
    now_ms: u64,
) -> std::io::Result<()> {
    let dir = full
        .parent()
        .ok_or_else(|| std::io::Error::other("no parent"))?;
    let tmp = dir.join(temp_name(now_ms));
    let written = (|| {
        let mut f = File::create_new(&tmp)?;
        f.write_all(data)?;
        f.set_modified(UNIX_EPOCH + Duration::from_millis(mtime_ms))?;
        set_mode(&f, mode)?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp, full)
    })();
    if written.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    written
}

/// Clear whatever is at `full` so a `kind` can be written there; `Err` holds a skip reason.
fn make_room(full: &Path, kind: Kind) -> std::result::Result<(), String> {
    let Ok(meta) = fs::symlink_metadata(full) else {
        return Ok(());
    };
    let ft = meta.file_type();
    if ft.is_dir() {
        if kind == Kind::Dir {
            return Ok(());
        }
        fs::remove_dir(full).map_err(|_| "a non-empty directory is in the way".to_string())
    } else if kind == Kind::File && !ft.is_symlink() {
        Ok(()) // replaced by the rename
    } else {
        fs::remove_file(full).map_err(|e| format!("cannot replace: {e}"))
    }
}

struct Applier<'a, T: Transport, S: StateStore> {
    root: &'a Path,
    replica: &'a mut Replica<T, S>,
    base: &'a mut BaseIndex,
    report: ApplyReport,
}

impl<T: Transport, S: StateStore> Applier<'_, T, S> {
    fn skip(&mut self, path: &LogicalPath, why: impl Into<String>) -> Result<()> {
        self.report.skipped.push((path.clone(), why.into()));
        Ok(())
    }

    fn record(
        &mut self,
        path: &LogicalPath,
        full: &Path,
        rev: crate::sync::RevId,
        hash: Option<String>,
    ) -> Result<()> {
        let meta = fs::symlink_metadata(full).map_err(|e| io("stat", &e))?;
        let hasher = self.replica.content_hasher();
        if let Some(e) = entry_of(path.clone(), full, &meta, hash, &hasher)? {
            self.base.insert(BaseEntry::of(&e, rev));
        }
        Ok(())
    }

    fn upload(&mut self, path: &LogicalPath) -> Result<()> {
        let full = match resolve(self.root, path) {
            Ok(f) => f,
            Err(why) => return self.skip(path, why),
        };
        let Ok(meta) = fs::symlink_metadata(&full) else {
            return self.skip(path, "it vanished before upload");
        };
        let opts = PutOptions {
            mtime_ms: Some(mtime_ms(&meta)),
            mode: mode_of(&meta),
            meta: Vec::new(),
        };
        let ft = meta.file_type();
        let (rev, hash) = if ft.is_symlink() {
            let target = fs::read_link(&full).map_err(|e| io("read link", &e))?;
            let Some(target) = target.to_str() else {
                return self.skip(path, "the link target is not UTF-8");
            };
            let opts = PutOptions { mode: None, ..opts };
            (self.replica.put_symlink(path.as_str(), target, opts)?, None)
        } else if ft.is_dir() {
            (self.replica.put_dir(path.as_str(), opts)?, None)
        } else if ft.is_file() {
            let data = fs::read(&full).map_err(|e| io("read", &e))?;
            let hash = self.replica.content_hasher().hash(&data);
            (self.replica.put(path.as_str(), &data, opts)?, Some(hash))
        } else {
            return self.skip(path, "not a file, directory or symlink");
        };
        self.record(path, &full, rev, hash)?;
        self.report.uploaded += 1;
        Ok(())
    }

    fn download(&mut self, e: &Entry) -> Result<()> {
        self.download_to(e, &e.path)
    }

    fn download_to(&mut self, e: &Entry, at: &LogicalPath) -> Result<()> {
        let full = match resolve(self.root, at) {
            Ok(f) => f,
            Err(why) => return self.skip(at, why),
        };
        // The plan saw nothing local at a path that is not in the base, so anything there now is
        // a differently-cased sibling on a case-insensitive disk, or was written since the scan.
        if self.base.get(at).is_none() && fs::symlink_metadata(&full).is_ok() {
            return self.skip(at, "another local file already has this name");
        }
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).map_err(|err| io("create directory", &err))?;
        }
        if let Err(why) = make_room(&full, e.kind) {
            return self.skip(at, why);
        }
        let mut hash = None;
        match e.kind {
            Kind::File => {
                let data = self.replica.get_revision(&e.rev)?;
                let now = self.replica.s3().clock().now_ms();
                write_atomic(&full, &data, e.mtime_ms, e.mode, now)
                    .map_err(|err| io("write", &err))?;
                hash = Some(self.replica.content_hasher().hash(&data));
            }
            Kind::Dir => fs::create_dir_all(&full).map_err(|err| io("create directory", &err))?,
            Kind::Symlink => {
                let target = e.target.clone().unwrap_or_default();
                if !link_stays_inside(at, &target) {
                    return self.skip(at, "the link target leaves the tree");
                }
                if let Err(why) = make_link(&target, &full) {
                    return self.skip(at, why);
                }
            }
            Kind::Tombstone => return Ok(()),
        }
        self.record(at, &full, e.rev.clone(), hash)?;
        self.report.downloaded += 1;
        Ok(())
    }

    fn delete_local(&mut self, path: &LogicalPath) -> Result<()> {
        let full = match resolve(self.root, path) {
            Ok(f) => f,
            Err(why) => return self.skip(path, why),
        };
        let gone = match fs::symlink_metadata(&full) {
            Err(_) => Ok(()),
            Ok(m) if m.is_dir() => fs::remove_dir(&full),
            Ok(_) => fs::remove_file(&full),
        };
        match gone {
            Ok(()) => {
                self.base.remove(path);
                self.report.deleted_local += 1;
            }
            Err(err) if err.kind() == ErrorKind::NotFound => self.base.remove(path),
            Err(_) => self.skip(path, "it is not empty")?,
        }
        Ok(())
    }

    fn delete_remote(&mut self, path: &LogicalPath) -> Result<()> {
        match self.replica.delete(path.as_str()) {
            Ok(()) => self.report.deleted_remote += 1,
            Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
        self.base.remove(path);
        Ok(())
    }

    /// A conflict-copy name that neither the disk nor the replica uses yet.
    fn copy_name(&mut self, path: &LogicalPath) -> Result<LogicalPath> {
        let now = Hlc {
            physical_ms: self.replica.s3().clock().now_ms(),
            logical: 0,
        };
        let client = self.replica.client_id().clone();
        for n in 1..=MAX_COPY_ATTEMPTS {
            let name = crate::sync::conflict::copy_name(path, &client, now, n)?;
            let on_disk = resolve(self.root, &name).is_ok_and(|f| fs::symlink_metadata(f).is_ok());
            if !on_disk && self.replica.stat(name.as_str()).is_none() {
                return Ok(name);
            }
        }
        Err(Error::Conflict(format!(
            "no free conflict-copy name for {path}"
        )))
    }

    fn conflict(&mut self, path: &LogicalPath, keep_local_at_path: bool) -> Result<()> {
        let copy = self.copy_name(path)?;
        if keep_local_at_path {
            // A local directory meets a remote file: the file moves aside.
            self.replica.rename(path.as_str(), copy.as_str())?;
            if let Some(moved) = self.replica.stat(copy.as_str()) {
                self.download_to(&moved, &copy)?;
            }
            self.upload(path)?;
        } else {
            let (from, to) = match (resolve(self.root, path), resolve(self.root, &copy)) {
                (Ok(f), Ok(t)) => (f, t),
                (Err(why), _) | (_, Err(why)) => return self.skip(path, why),
            };
            fs::rename(&from, &to).map_err(|e| io("move aside", &e))?;
            self.upload(&copy)?;
            if let Some(remote) = self.replica.stat(path.as_str()) {
                self.download(&remote)?;
            }
        }
        self.report.conflict_copies.push(copy);
        Ok(())
    }

    fn settle(&mut self, path: &LogicalPath, remote: Option<&Entry>) -> Result<()> {
        let Some(e) = remote else {
            self.base.remove(path);
            return Ok(());
        };
        let Ok(full) = resolve(self.root, path) else {
            return Ok(());
        };
        if fs::symlink_metadata(&full).is_ok() {
            self.record(path, &full, e.rev.clone(), None)?;
        }
        Ok(())
    }
}

#[cfg(unix)]
fn make_link(target: &str, full: &Path) -> std::result::Result<(), String> {
    std::os::unix::fs::symlink(target, full).map_err(|e| format!("cannot create link: {e}"))
}

#[cfg(not(unix))]
fn make_link(_target: &str, _full: &Path) -> std::result::Result<(), String> {
    Err("symlinks are not created on this platform".into())
}

/// Apply `plan` to the tree at `root` and to `replica` (staged; call `sync` to push), keeping
/// `base` up to date. Unsafe or blocked paths are skipped and reported, never forced.
pub fn apply<T: Transport, S: StateStore>(
    root: &Path,
    plan: &SyncPlan,
    replica: &mut Replica<T, S>,
    base: &mut BaseIndex,
) -> Result<ApplyReport> {
    let mut a = Applier {
        root,
        replica,
        base,
        report: ApplyReport::default(),
    };
    for p in &plan.local_deletes {
        a.delete_local(p)?;
    }
    for p in &plan.remote_deletes {
        a.delete_remote(p)?;
    }
    for c in &plan.conflicts {
        a.conflict(&c.path, c.keep_local_at_path)?;
    }
    for p in &plan.uploads {
        a.upload(p)?;
    }
    for e in &plan.downloads {
        a.download(e)?;
    }
    for (p, e) in &plan.settled {
        a.settle(p, e.as_ref())?;
    }
    a.report.case_collisions.clone_from(&plan.case_collisions);
    Ok(a.report)
}

/// One full cycle: sync the replica, scan `root`, reconcile, apply, sync again.
pub fn sync_tree<T: Transport, S: StateStore>(
    root: &Path,
    replica: &mut Replica<T, S>,
    base: &mut BaseIndex,
) -> Result<ApplyReport> {
    replica.sync()?;
    let scanned = scan(root, base, &replica.content_hasher())?;
    let plan = replica.reconcile(&scanned.entries, base);
    let mut report = apply(root, &plan, replica, base)?;
    report.unscannable = scanned.skipped;
    replica.sync()?;
    Ok(report)
}

/// What [`remove_file_of_size`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoveOutcome {
    /// The file had the expected size and is deleted.
    Removed,
    /// There was no file at the path.
    Missing,
    /// The file has another size (the one given) and was left alone.
    SizeChanged(u64),
}

/// Delete the regular file at `path`, but only when it is `expected_len` bytes long.
///
/// A missing file is [`RemoveOutcome::Missing`]; a file of another size is left in place and
/// reported. A directory or symlink at `path` is an error, never removed.
pub fn remove_file_of_size(path: &Path, expected_len: u64) -> Result<RemoveOutcome> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(RemoveOutcome::Missing),
        Err(e) => return Err(io("stat", &e)),
    };
    if !meta.is_file() {
        return Err(Error::Io("not a regular file".into()));
    }
    if meta.len() != expected_len {
        return Ok(RemoveOutcome::SizeChanged(meta.len()));
    }
    match fs::remove_file(path) {
        Ok(()) => Ok(RemoveOutcome::Removed),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(RemoveOutcome::Missing),
        Err(e) => Err(io("remove", &e)),
    }
}

/// The bytes of the file at `path`, or `None` when it does not exist. A file longer than
/// `max_bytes` is an error and is not read whole.
pub fn read_file_capped(path: &Path, max_bytes: u64) -> Result<Option<Vec<u8>>> {
    let f = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io("open", &e)),
    };
    let mut out = Vec::new();
    f.take(max_bytes.saturating_add(1))
        .read_to_end(&mut out)
        .map_err(|e| io("read", &e))?;
    if out.len() as u64 > max_bytes {
        return Err(Error::Io(format!("file is larger than {max_bytes} bytes")));
    }
    Ok(Some(out))
}

/// Replace the file at `path` with `data` atomically (temporary file beside it, flushed, then
/// renamed), creating missing parent directories. `now_ms` names the temporary file and
/// stamps the new file's modification time.
pub fn write_file_atomic(path: &Path, data: &[u8], now_ms: u64) -> Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(|e| io("create directory", &e))?;
    }
    write_atomic(path, data, now_ms, None, now_ms).map_err(|e| io("write", &e))
}

#[cfg(test)]
#[path = "fs_test.rs"]
mod tests;
