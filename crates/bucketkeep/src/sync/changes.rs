//! Which paths a sync changed, and the persistent feed that lets an app resume reading them.
//!
//! A [`Change`] says a path's *visible* state moved: it appeared, was edited, disappeared or was
//! renamed. A tracker collects them without comparing whole trees: it remembers what each path
//! showed the first time a revision touched it and, once the batch is folded, compares only
//! those paths, so the work is proportional to the paths that changed.
//!
//! # The feed
//!
//! Every batch (a pull, or one local `put`/`delete`/`rename`/…) is also appended to a feed kept
//! in the local state, in the same atomic save as the folded revisions and journal cursors. A
//! crash therefore loses both or neither: after a restart [`Replica::changes_since`] still holds
//! what the last saved state had folded, and a pull that did not save is simply run again.
//! The feed is local, not derived from the journals, because journals are pruned by compaction,
//! hold no record of which settling writes a replica made, and say nothing about what was visible
//! before. Entries are numbered; a [`Cursor`] is the number of the last entry the app applied.
//! The feed keeps at most [`ReplicaOptions::change_feed_limit`] entries and drops the oldest;
//! a cursor older than what is kept gets [`Error::CursorExpired`] and the app rescans with
//! [`Replica::list`].
//!
//! [`Replica::changes_since`]: super::Replica::changes_since
//! [`Replica::list`]: super::Replica::list
//! [`ReplicaOptions::change_feed_limit`]: super::ReplicaOptions::change_feed_limit

use std::collections::BTreeMap;

use crate::json::Value;
use crate::{Error, Result};

use super::fold::State;
use super::{ClientId, Hlc, Kind, LogicalPath, RevId, Revision};

/// What happened to a path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangeKind {
    /// The path did not exist and now does.
    Added,
    /// The path existed before and after, and shows something different.
    Modified,
    /// The path existed and no longer does.
    Deleted,
    /// The path now shows content renamed from `from`. The delete of `from` is not reported
    /// separately.
    Moved {
        /// The path it was renamed from.
        from: LogicalPath,
    },
}

/// Where a change came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// The app's own call on this replica (`put`, `delete`, `rename`, `restore`, `resolve`, …).
    Local,
    /// Pulling: another client's commits, a snapshot, or the copies and merges settling those
    /// into conflicts. The app's files do not show it yet.
    Remote,
}

/// A path whose visible state changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    /// The path.
    pub path: LogicalPath,
    /// What happened.
    pub kind: ChangeKind,
    /// The revision the path shows now (for a delete, the revision that deleted it).
    pub rev: RevId,
    /// The revision the path showed before, if it existed.
    pub previous: Option<RevId>,
    /// The client that wrote `rev`.
    pub client: ClientId,
    /// When `rev` was written.
    pub hlc: Hlc,
    /// How the change reached this replica.
    pub origin: Origin,
}

/// A position in the change feed. Store it as text ([`Cursor::as_str`]) after applying the
/// changes it follows; it is opaque.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cursor(String);

impl Cursor {
    /// Before every change ever recorded. Reading from here works while the feed still holds its
    /// first entry, which only a replica that has not outgrown the limit does.
    pub fn start() -> Self {
        Self("0".into())
    }

    /// The text to store.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// A cursor from [`Cursor::as_str`].
    pub fn parse(text: &str) -> Result<Self> {
        Self::split(text).map(|_| Self(text.to_string()))
    }

    fn split(text: &str) -> Result<(Option<&str>, u64)> {
        let bad = || Error::invalid("cursor", "not a change feed cursor");
        if text == "0" {
            return Ok((None, 0));
        }
        let (id, seq) = text.split_once('.').ok_or_else(bad)?;
        if id.is_empty() || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(bad());
        }
        Ok((Some(id), seq.parse().map_err(|_| bad())?))
    }
}

impl std::fmt::Display for Cursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// What a path showed: everything an app could see through [`super::Entry`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Visible {
    rev: RevId,
    kind: Kind,
    size: u64,
    content_hash: Option<String>,
    target: Option<String>,
    mode: Option<u32>,
    mtime_ms: u64,
    meta: Vec<(String, String)>,
}

impl Visible {
    pub(super) fn of(r: &Revision) -> Self {
        Self {
            rev: r.rev.clone(),
            kind: r.kind,
            size: r.size,
            content_hash: r.content_hash.clone(),
            target: r.target.clone(),
            mode: r.mode,
            mtime_ms: r.mtime_ms,
            meta: r.meta.clone(),
        }
    }

    /// Whether `other` shows the same thing (a merge revision copied from the winner does).
    fn same_as(&self, other: &Self) -> bool {
        Self {
            rev: other.rev.clone(),
            ..self.clone()
        } == *other
    }
}

/// What `path` shows in `state`: its winning head, unless that is a delete.
pub(super) fn visible_of(state: &State, path: &LogicalPath, prefer_edit: bool) -> Option<Visible> {
    state
        .current_with(path, prefer_edit)
        .filter(|r| r.kind != Kind::Tombstone)
        .map(Visible::of)
}

/// Collects the paths a batch of revisions touches, with what each showed before.
#[derive(Debug, Default)]
pub(super) struct Tracker {
    before: BTreeMap<LogicalPath, Option<Visible>>,
}

impl Tracker {
    /// Remember `path` as it shows now, unless an earlier revision of the batch did already.
    pub(super) fn touch(&mut self, path: &LogicalPath, now: impl FnOnce() -> Option<Visible>) {
        if !self.before.contains_key(path) {
            self.before.insert(path.clone(), now());
        }
    }

    /// The changes the batch made, ordered by clock, then client, revision and path.
    ///
    /// A path that shows what it showed before is left out. A rename (the destination's winning
    /// revision names its source, and the source was deleted in this batch) is one `Moved`
    /// change: the delete of the source is folded into it.
    pub(super) fn finish(self, state: &State, prefer_edit: bool, origin: Origin) -> Vec<Change> {
        let mut changes = Vec::new();
        let mut renamed_from = Vec::new();
        for (path, before) in self.before {
            let (head, after) = match state.current_with(&path, prefer_edit) {
                Some(h) => (h, (h.kind != Kind::Tombstone).then(|| Visible::of(h))),
                // Every head was superseded by a revision at another path: the path is gone,
                // and the revision it showed is the one that vanished.
                None => match before.as_ref().and_then(|b| state.get(&b.rev)) {
                    Some(h) => (h, None),
                    None => continue,
                },
            };
            let kind = match (&before, &after) {
                (None, None) => continue,
                (Some(_), None) => ChangeKind::Deleted,
                (None, Some(_)) => ChangeKind::Added,
                (Some(b), Some(a)) if b.same_as(a) => continue,
                (Some(_), Some(_)) => ChangeKind::Modified,
            };
            renamed_from.push(head.moved_from.clone().filter(|_| after.is_some()));
            changes.push(Change {
                path,
                kind,
                rev: head.rev.clone(),
                previous: before.map(|b| b.rev),
                client: head.client.clone(),
                hlc: head.hlc,
                origin,
            });
        }
        let mut deletes: BTreeMap<LogicalPath, usize> = changes
            .iter()
            .enumerate()
            .filter(|(_, c)| c.kind == ChangeKind::Deleted)
            .map(|(i, c)| (c.path.clone(), i))
            .collect();
        let mut absorbed = vec![false; changes.len()];
        for (change, from) in changes.iter_mut().zip(renamed_from) {
            if let Some(from) = from
                && let Some(i) = deletes.remove(&from)
                && let Some(flag) = absorbed.get_mut(i)
            {
                change.kind = ChangeKind::Moved { from };
                *flag = true;
            }
        }
        let mut flags = absorbed.into_iter();
        changes.retain(|_| !flags.next().unwrap_or(false));
        changes.sort_by(|a, b| {
            (a.hlc, &a.client, &a.rev, &a.path).cmp(&(b.hlc, &b.client, &b.rev, &b.path))
        });
        changes
    }
}

/// The persistent feed: numbered changes, oldest dropped past a limit.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Feed {
    id: String,
    /// Number of the last entry dropped (entries are numbered `base + 1 ..= base + len`).
    base: u64,
    entries: Vec<Change>,
}

impl Feed {
    pub(super) fn id(&self) -> &str {
        &self.id
    }

    /// Set the id from the saved scalars (the scalars carry it into appended records, whose feed operations hold only entries).
    pub(super) fn set_id(&mut self, id: &str) {
        self.id = id.to_string();
    }

    pub(super) fn ensure_id(&mut self, seed: impl FnOnce() -> String) {
        if self.id.is_empty() {
            self.id = seed();
        }
    }

    /// Add `changes` as the newest entries, then drop the oldest beyond `limit`. Returns how
    /// many were dropped, which a replayed record needs ([`Feed::replay`]) because the limit is
    /// an option of the replica that wrote it.
    pub(super) fn append(&mut self, changes: Vec<Change>, limit: usize) -> usize {
        self.entries.extend(changes);
        self.trim(limit)
    }

    fn trim(&mut self, limit: usize) -> usize {
        let excess = self.entries.len().saturating_sub(limit);
        if excess > 0 {
            self.entries.drain(..excess);
            self.base += excess as u64;
        }
        excess
    }

    /// Apply a saved append: add `changes`, then drop the `trimmed` oldest entries.
    pub(super) fn replay(&mut self, changes: Vec<Change>, trimmed: usize) {
        self.entries.extend(changes);
        let n = trimmed.min(self.entries.len());
        self.entries.drain(..n);
        self.base += n as u64;
    }

    fn end(&self) -> u64 {
        self.base + self.entries.len() as u64
    }

    /// The cursor after the newest entry.
    pub(super) fn head(&self) -> Cursor {
        Cursor(format!("{}.{}", self.id, self.end()))
    }

    /// The entries after `cursor`, and the cursor after them.
    pub(super) fn since(&self, cursor: &Cursor) -> Result<(Vec<Change>, Cursor)> {
        let (id, seq) = Cursor::split(&cursor.0)?;
        if id.is_some_and(|id| id != self.id) || seq < self.base || seq > self.end() {
            return Err(Error::CursorExpired);
        }
        let skip = usize::try_from(seq - self.base).map_err(|_| Error::CursorExpired)?;
        Ok((
            self.entries.get(skip..).unwrap_or_default().to_vec(),
            self.head(),
        ))
    }

    pub(super) fn to_value(&self) -> Value {
        Value::object([
            ("id", Value::from(self.id.as_str())),
            ("base", Value::from(self.base)),
            (
                "entries",
                Value::Array(self.entries.iter().map(Change::to_value).collect()),
            ),
        ])
    }

    /// The feed in saved state; state saved before feeds existed has none.
    pub(super) fn from_value(v: Option<&Value>) -> Result<Self> {
        let Some(v) = v.filter(|v| !matches!(v, Value::Null)) else {
            return Ok(Self::default());
        };
        let bad = || Error::State("bad change feed".into());
        Ok(Self {
            id: v.get("id").and_then(Value::as_str).ok_or_else(bad)?.into(),
            base: v.get("base").and_then(Value::as_u64).ok_or_else(bad)?,
            entries: v
                .get("entries")
                .and_then(Value::as_array)
                .ok_or_else(bad)?
                .iter()
                .map(Change::from_value)
                .collect::<Result<_>>()?,
        })
    }
}

impl Change {
    pub(super) fn to_value(&self) -> Value {
        let from = match &self.kind {
            ChangeKind::Moved { from } => Value::from(from.as_str()),
            _ => Value::Null,
        };
        Value::object([
            ("path", Value::from(self.path.as_str())),
            ("kind", Value::from(self.kind.as_str())),
            ("from", from),
            ("rev", Value::from(self.rev.as_str())),
            (
                "previous",
                self.previous
                    .as_ref()
                    .map_or(Value::Null, |p| Value::from(p.as_str())),
            ),
            ("client", Value::from(self.client.as_str())),
            ("hlc", Value::from(self.hlc.encode())),
            ("origin", Value::from(self.origin.as_str())),
        ])
    }

    pub(super) fn from_value(v: &Value) -> Result<Self> {
        let bad = || Error::State("bad change in the feed".into());
        let text = |k: &str| v.get(k).and_then(Value::as_str).ok_or_else(bad);
        let kind = match text("kind")? {
            "added" => ChangeKind::Added,
            "modified" => ChangeKind::Modified,
            "deleted" => ChangeKind::Deleted,
            "moved" => ChangeKind::Moved {
                from: LogicalPath::new(text("from")?)?,
            },
            _ => return Err(bad()),
        };
        let origin = match text("origin")? {
            "local" => Origin::Local,
            "remote" => Origin::Remote,
            _ => return Err(bad()),
        };
        Ok(Self {
            path: LogicalPath::new(text("path")?)?,
            kind,
            rev: RevId::parse(text("rev")?)?,
            previous: v
                .get("previous")
                .and_then(Value::as_str)
                .map(RevId::parse)
                .transpose()?,
            client: ClientId::new(text("client")?)?,
            hlc: Hlc::decode(text("hlc")?)?,
            origin,
        })
    }
}

impl ChangeKind {
    /// `added`, `modified`, `deleted` or `moved`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::Modified => "modified",
            Self::Deleted => "deleted",
            Self::Moved { .. } => "moved",
        }
    }
}

impl Origin {
    /// `local` or `remote`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Remote => "remote",
        }
    }
}

#[cfg(test)]
#[path = "changes_test.rs"]
mod tests;
