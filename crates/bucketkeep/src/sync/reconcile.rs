//! Three-way reconciliation of a local tree with a replica: what changed locally, what changed
//! remotely, and what must be uploaded, downloaded, deleted or kept as a conflict copy.
//!
//! Pure: callers scan the tree (see `crate::fs` on native targets) and apply the plan.

use std::collections::{BTreeMap, BTreeSet};

use crate::crypto::{HmacSha256, Sha256, sha256};
use crate::encoding::hex;
use crate::json::{self, Value};
use crate::{Error, Result};

use super::{Entry, Kind, LogicalPath, RevId};

/// Hex SHA-256 of content: the content id of an unencrypted replica.
pub fn hash_hex(data: &[u8]) -> String {
    hex::encode(&sha256(data))
}

/// Names content the way a replica does, so local and remote hashes compare: hex SHA-256, or a
/// keyed hash when the replica is encrypted (get one from `Replica::content_hasher`).
#[derive(Clone)]
pub struct ContentHasher(Hasher);

#[derive(Clone)]
enum Hasher {
    Plain(Sha256),
    Keyed(HmacSha256),
}

impl ContentHasher {
    /// The hasher of an unencrypted replica (hex SHA-256, as [`hash_hex`]).
    pub fn plain() -> Self {
        Self(Hasher::Plain(Sha256::new()))
    }

    pub(crate) fn keyed(h: HmacSha256) -> Self {
        Self(Hasher::Keyed(h))
    }

    /// Feed content.
    pub fn update(&mut self, data: &[u8]) {
        match &mut self.0 {
            Hasher::Plain(h) => h.update(data),
            Hasher::Keyed(h) => h.update(data),
        }
    }

    /// The hex content id of everything fed so far.
    pub fn finish(self) -> String {
        match self.0 {
            Hasher::Plain(h) => hex::encode(&h.finalize()),
            Hasher::Keyed(h) => hex::encode(&h.finalize()),
        }
    }

    /// The content id of `data`.
    pub fn hash(&self, data: &[u8]) -> String {
        let mut h = self.clone();
        h.update(data);
        h.finish()
    }
}

impl std::fmt::Debug for ContentHasher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let keyed = matches!(self.0, Hasher::Keyed(_));
        f.debug_struct("ContentHasher")
            .field("keyed", &keyed)
            .finish()
    }
}

/// One path in the local tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalEntry {
    /// Path relative to the tree root.
    pub path: LogicalPath,
    /// File, directory or symlink.
    pub kind: Kind,
    /// Size in bytes (files).
    pub size: u64,
    /// Modification time.
    pub mtime_ms: u64,
    /// Unix permission bits.
    pub mode: Option<u32>,
    /// The replica's content id of the content (files), from its [`ContentHasher`].
    pub content_hash: Option<String>,
    /// Link target (symlinks).
    pub target: Option<String>,
}

/// What a path looked like the last time both sides agreed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseEntry {
    /// Path.
    pub path: LogicalPath,
    /// The replica revision the local copy matched.
    pub rev: RevId,
    /// Kind.
    pub kind: Kind,
    /// Size.
    pub size: u64,
    /// Local modification time.
    pub mtime_ms: u64,
    /// Unix permission bits.
    pub mode: Option<u32>,
    /// Local content hash.
    pub content_hash: Option<String>,
    /// Link target.
    pub target: Option<String>,
}

impl BaseEntry {
    /// The base record for `local` agreeing with revision `rev`.
    pub fn of(local: &LocalEntry, rev: RevId) -> Self {
        Self {
            path: local.path.clone(),
            rev,
            kind: local.kind,
            size: local.size,
            mtime_ms: local.mtime_ms,
            mode: local.mode,
            content_hash: local.content_hash.clone(),
            target: local.target.clone(),
        }
    }
}

/// The agreed state of every path after the last reconcile (the app persists it).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BaseIndex {
    entries: BTreeMap<LogicalPath, BaseEntry>,
}

fn opt_str(v: Option<&str>) -> Value {
    v.map_or(Value::Null, Value::from)
}

impl BaseIndex {
    /// The record for `path`.
    pub fn get(&self, path: &LogicalPath) -> Option<&BaseEntry> {
        self.entries.get(path)
    }

    /// Record or replace a path.
    pub fn insert(&mut self, e: BaseEntry) {
        self.entries.insert(e.path.clone(), e);
    }

    /// Forget a path.
    pub fn remove(&mut self, path: &LogicalPath) {
        self.entries.remove(path);
    }

    /// Number of paths.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no path is recorded.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Records by path.
    pub fn iter(&self) -> impl Iterator<Item = &BaseEntry> {
        self.entries.values()
    }

    /// JSON for persisting.
    pub fn to_json(&self) -> String {
        let entries = self.entries.values().map(|e| {
            Value::object([
                ("path", Value::from(e.path.as_str())),
                ("rev", Value::from(e.rev.to_string())),
                ("kind", Value::from(e.kind.as_str())),
                ("size", Value::from(e.size)),
                ("mtime_ms", Value::from(e.mtime_ms)),
                ("mode", e.mode.map_or(Value::Null, Value::from)),
                ("hash", opt_str(e.content_hash.as_deref())),
                ("target", opt_str(e.target.as_deref())),
            ])
        });
        Value::object([
            ("v", Value::from(1u64)),
            ("entries", Value::Array(entries.collect())),
        ])
        .to_json()
    }

    /// Parse and validate persisted JSON.
    pub fn from_json(text: &str) -> Result<Self> {
        let bad = |why: &str| Error::parse("base index", why.to_string());
        let v = json::parse(text)?;
        if v.get("v").and_then(Value::as_u64) != Some(1) {
            return Err(bad("unsupported version"));
        }
        let mut out = Self::default();
        for e in v
            .get("entries")
            .and_then(Value::as_array)
            .ok_or_else(|| bad("entries"))?
        {
            let s = |k: &str| e.get(k).and_then(Value::as_str).ok_or_else(|| bad(k));
            let n = |k: &str| e.get(k).and_then(Value::as_u64).ok_or_else(|| bad(k));
            let opt = |k: &str| e.get(k).and_then(Value::as_str).map(str::to_string);
            let mode = match e.get("mode").and_then(Value::as_u64) {
                Some(m) => Some(u32::try_from(m).map_err(|_| bad("mode"))?),
                None => None,
            };
            out.insert(BaseEntry {
                path: LogicalPath::new(s("path")?)?,
                rev: RevId::parse(s("rev")?)?,
                kind: Kind::parse(s("kind")?)?,
                size: n("size")?,
                mtime_ms: n("mtime_ms")?,
                mode,
                content_hash: opt("hash"),
                target: opt("target"),
            });
        }
        Ok(out)
    }
}

/// Both sides changed a path in different ways.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanConflict {
    /// The path.
    pub path: LogicalPath,
    /// `true`: the local version stays at the path and the remote one moves to a conflict copy
    /// (a local directory meeting a remote file). `false`: the local version moves to a
    /// conflict copy and the remote one is downloaded.
    pub keep_local_at_path: bool,
}

/// What to do to bring the local tree and the replica together.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncPlan {
    /// Local paths to write into the replica (parents first).
    pub uploads: Vec<LogicalPath>,
    /// Replica entries to write locally (parents first).
    pub downloads: Vec<Entry>,
    /// Local paths to delete (deepest first).
    pub local_deletes: Vec<LogicalPath>,
    /// Replica paths to delete (deepest first).
    pub remote_deletes: Vec<LogicalPath>,
    /// Paths both sides changed differently.
    pub conflicts: Vec<PlanConflict>,
    /// Groups of paths that differ only in case; downloads that would overwrite a local
    /// sibling on a case-insensitive disk are left out.
    pub case_collisions: Vec<Vec<LogicalPath>>,
    /// Paths where both sides already agree: record the remote entry in the base, or forget
    /// the path (`None`).
    pub settled: Vec<(LogicalPath, Option<Entry>)>,
}

impl SyncPlan {
    /// Whether there is nothing to do.
    pub fn is_empty(&self) -> bool {
        self.uploads.is_empty()
            && self.downloads.is_empty()
            && self.local_deletes.is_empty()
            && self.remote_deletes.is_empty()
            && self.conflicts.is_empty()
            && self.case_collisions.is_empty()
            && self.settled.is_empty()
    }
}

fn local_changed(l: Option<&LocalEntry>, b: Option<&BaseEntry>) -> bool {
    match (l, b) {
        (None, None) => false,
        (Some(l), Some(b)) => {
            l.kind != b.kind
                || match l.kind {
                    Kind::File => {
                        l.size != b.size || l.content_hash != b.content_hash || l.mode != b.mode
                    }
                    Kind::Symlink => l.target != b.target,
                    Kind::Dir | Kind::Tombstone => false,
                }
        }
        _ => true,
    }
}

fn remote_changed(r: Option<&Entry>, b: Option<&BaseEntry>) -> bool {
    match (r, b) {
        (None, None) => false,
        (Some(r), Some(b)) => r.rev != b.rev,
        _ => true,
    }
}

fn same(l: &LocalEntry, r: &Entry) -> bool {
    l.kind == r.kind
        && match l.kind {
            Kind::File => {
                l.size == r.size && l.content_hash.is_some() && l.content_hash == r.content_hash
            }
            Kind::Symlink => l.target == r.target,
            Kind::Dir | Kind::Tombstone => true,
        }
}

/// The plan that reconciles `local` (a fresh scan) with `remote` (the replica's live entries,
/// e.g. `Replica::list("")`) given the `base` both last agreed on.
///
/// An edit always beats a delete; content written on both sides becomes a conflict copy, so
/// nothing is lost. Local hashes must come from the replica's [`ContentHasher`] so identical
/// content settles, encrypted or not.
pub fn plan(local: &[LocalEntry], base: &BaseIndex, remote: &[Entry]) -> SyncPlan {
    let locals: BTreeMap<&LogicalPath, &LocalEntry> = local.iter().map(|e| (&e.path, e)).collect();
    let remotes: BTreeMap<&LogicalPath, &Entry> = remote.iter().map(|e| (&e.path, e)).collect();
    let all: BTreeSet<&LogicalPath> = locals
        .keys()
        .chain(remotes.keys())
        .copied()
        .chain(base.entries.keys())
        .collect();
    let mut out = SyncPlan::default();
    for path in all {
        let (l, b, r) = (
            locals.get(path).copied(),
            base.get(path),
            remotes.get(path).copied(),
        );
        match (local_changed(l, b), remote_changed(r, b)) {
            (false, false) => {}
            (true, false) => match l {
                Some(_) => out.uploads.push(path.clone()),
                None if r.is_some() => out.remote_deletes.push(path.clone()),
                None => out.settled.push((path.clone(), None)),
            },
            (false, true) => match r {
                Some(e) => out.downloads.push(e.clone()),
                None if l.is_some() => out.local_deletes.push(path.clone()),
                None => out.settled.push((path.clone(), None)),
            },
            (true, true) => match (l, r) {
                (None, None) => out.settled.push((path.clone(), None)),
                (None, Some(e)) => out.downloads.push(e.clone()),
                (Some(_), None) => out.uploads.push(path.clone()),
                (Some(l), Some(e)) if same(l, e) => {
                    out.settled.push((path.clone(), Some(e.clone())))
                }
                (Some(l), Some(e)) => out.conflicts.push(PlanConflict {
                    path: path.clone(),
                    keep_local_at_path: l.kind == Kind::Dir && e.kind != Kind::Dir,
                }),
            },
        }
    }
    keep_parents(&mut out, &locals, &remotes);
    drop_case_clashes(&mut out, &locals, &remotes);
    out.local_deletes.sort_by(|a, b| b.cmp(a));
    out.remote_deletes.sort_by(|a, b| b.cmp(a));
    out
}

/// A directory deleted on one side survives if the other side keeps something inside it.
fn keep_parents(
    out: &mut SyncPlan,
    locals: &BTreeMap<&LogicalPath, &LocalEntry>,
    remotes: &BTreeMap<&LogicalPath, &Entry>,
) {
    let remote_deleting: BTreeSet<LogicalPath> = out.remote_deletes.iter().cloned().collect();
    let mut restore = Vec::new();
    out.remote_deletes.retain(|d| {
        let kept = remotes
            .keys()
            .any(|q| q.is_inside(d) && !remote_deleting.contains(*q));
        if kept && let Some(e) = remotes.get(d) {
            restore.push((*e).clone());
        }
        !kept
    });
    out.downloads.extend(restore);
    out.downloads.sort_by(|a, b| a.path.cmp(&b.path));

    let local_deleting: BTreeSet<LogicalPath> = out.local_deletes.iter().cloned().collect();
    let mut recreate = Vec::new();
    out.local_deletes.retain(|d| {
        let kept = locals
            .keys()
            .any(|q| q.is_inside(d) && !local_deleting.contains(*q));
        if kept {
            recreate.push(d.clone());
        }
        !kept
    });
    out.uploads.extend(recreate);
    out.uploads.sort();
}

fn drop_case_clashes(
    out: &mut SyncPlan,
    locals: &BTreeMap<&LogicalPath, &LocalEntry>,
    remotes: &BTreeMap<&LogicalPath, &Entry>,
) {
    let mut groups: BTreeMap<String, BTreeSet<&LogicalPath>> = BTreeMap::new();
    for p in locals.keys().chain(remotes.keys()) {
        groups.entry(p.fold_case()).or_default().insert(*p);
    }
    let mut clashing: BTreeMap<String, Vec<LogicalPath>> = BTreeMap::new();
    for (folded, set) in groups {
        if set.len() > 1 {
            clashing.insert(folded, set.into_iter().cloned().collect());
        }
    }
    out.downloads.retain(|e| {
        let Some(group) = clashing.get(&e.path.fold_case()) else {
            return true;
        };
        // Writing it would replace a differently-cased local sibling.
        !group.iter().any(|p| *p != e.path && locals.contains_key(p))
    });
    out.case_collisions = clashing.into_values().collect();
}

#[cfg(test)]
#[path = "reconcile_test.rs"]
mod tests;
