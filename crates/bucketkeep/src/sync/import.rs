//! Importing existing history: [`Replica::import`] writes revisions that carry the clocks and
//! clients of an older system, so the bucket shows who changed what and when.
//!
//! How it works:
//!
//! - **Revisions keep their origin.** Each [`ImportEntry`] becomes a revision whose `client` and
//!   `hlc` are the entry's, so last-writer-wins order and [`Replica::history`] follow the old
//!   history. The revisions are written in *this* replica's journal (nobody may write another
//!   client's), in commits marked `"imported":true`, which is what lets a commit hold
//!   revisions of other clients. A pulled commit folds like any other.
//! - **Revision ids are derived, not counted.** The number in a revision id comes from the
//!   entry (client, clock, path and content), so importing the same entry twice, from any
//!   replica, names the same revision and the second is skipped.
//! - **Batched.** The iterator is read one entry at a time. Staged revisions are saved once per
//!   commit and pushed as one commit per [`MAX_REVISIONS_PER_COMMIT`] entries (fewer when the
//!   inline content is large), so progress survives a crash.
//! - **Once.** `.bucketkeep/imports/<id>.json` records the import. The first replica to create
//!   it (`If-None-Match`, or a read-back where the store has no conditional writes) does the
//!   work under a lease of ten minutes that it renews as it goes; the marker then turns
//!   `done`. A replica that finds it done returns at once; one that finds it in progress gets
//!   [`ImportOutcome::InProgress`] and can retry later. If the owner crashed, its lease lapses
//!   and the next replica to call `import` takes over, skipping what is already present.
//!   Compaction and garbage collection never touch `imports/`.

use std::cmp::Ordering;

use crate::crypto::sha256;
use crate::http::Transport;
use crate::json::{self, Value};
use crate::s3::{GetObject, PutObject};
use crate::{Error, Result};

use super::batch::BatchState;
use super::changes::Origin;
use super::fold::{equivalent, lww_order};
use super::ids::IMPORTED_REV_BASE;
use super::{
    ClientId, Hlc, Kind, LogicalPath, MAX_FUTURE_MS, MAX_REVISIONS_PER_COMMIT, Replica, RevId,
    Revision, StateStore,
};

/// How long an importer holds the marker before another replica may take the import over.
/// It renews well inside this time while it works.
const IMPORT_LEASE_MS: u64 = 10 * 60 * 1000;
/// Commit early once this much inline content is staged, however few revisions that is.
const FLUSH_INLINE_BYTES: usize = 16 << 20;
const MARKER_FORMAT: u64 = 1;
const MAX_ID_LEN: usize = 128;

/// What an imported path becomes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportContent {
    /// A file with this content.
    File(Vec<u8>),
    /// A directory.
    Dir,
    /// A symbolic link to this target.
    Symlink(String),
    /// The path was deleted.
    Tombstone,
}

/// One revision of the old history.
///
/// Feed each path's entries oldest first (by `hlc_ms`, then client): an entry then supersedes
/// the earlier ones and the path ends with a single head. An entry older than what the path
/// already holds still lands in its history and loses last-writer-wins as it should, but it
/// stays a separate head, which a manual conflict policy reports as a conflict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportEntry {
    /// The path (see [`LogicalPath`]).
    pub path: String,
    /// What the path became.
    pub content: ImportContent,
    /// Who wrote it in the old history. It need not be a replica of this bucket.
    pub original_client: ClientId,
    /// When it was written, ms since the epoch. A clock more than [`MAX_FUTURE_MS`] ahead of the
    /// server's time when the import started is capped there. Entries of one path with the same
    /// clock and client (second-resolution sources, or clocks capped to the same time) chain in
    /// the order they are fed, the later one winning.
    pub hlc_ms: u64,
    /// Modification time.
    pub mtime_ms: u64,
    /// App metadata.
    pub meta: Vec<(String, String)>,
}

impl ImportEntry {
    fn new(path: &str, content: ImportContent, client: ClientId, hlc_ms: u64) -> Self {
        Self {
            path: path.to_string(),
            content,
            original_client: client,
            hlc_ms,
            mtime_ms: hlc_ms,
            meta: Vec::new(),
        }
    }

    /// A file written at `hlc_ms` (its modification time defaults to the same).
    pub fn file(path: &str, data: Vec<u8>, client: ClientId, hlc_ms: u64) -> Self {
        Self::new(path, ImportContent::File(data), client, hlc_ms)
    }

    /// A directory.
    pub fn dir(path: &str, client: ClientId, hlc_ms: u64) -> Self {
        Self::new(path, ImportContent::Dir, client, hlc_ms)
    }

    /// A symbolic link.
    pub fn symlink(path: &str, target: &str, client: ClientId, hlc_ms: u64) -> Self {
        Self::new(
            path,
            ImportContent::Symlink(target.to_string()),
            client,
            hlc_ms,
        )
    }

    /// A deletion.
    pub fn tombstone(path: &str, client: ClientId, hlc_ms: u64) -> Self {
        Self::new(path, ImportContent::Tombstone, client, hlc_ms)
    }
}

/// How an [`Replica::import`] call ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportOutcome {
    /// This replica ran the import to the end.
    Imported,
    /// An import with this id had already finished (here or on another replica); nothing was
    /// read or written.
    AlreadyDone,
    /// Another replica is running it. Retry later: once it finishes this call returns
    /// [`ImportOutcome::AlreadyDone`], and if it died, its lease lapses at `expires_ms` (server
    /// time) and a retry takes the import over.
    InProgress {
        /// The replica doing the import.
        owner: String,
        /// When its lease lapses, ms since the epoch.
        expires_ms: u64,
    },
}

/// What [`Replica::import`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportReport {
    /// How the call ended.
    pub outcome: ImportOutcome,
    /// Revisions written.
    pub imported: usize,
    /// Entries skipped because the bucket already had them.
    pub skipped: usize,
    /// Commits written to this replica's journal.
    pub commits: usize,
}

/// What the marker of an import says ([`Replica::import_status`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportStatus {
    /// No replica has started it.
    NotStarted,
    /// A replica started it and has not finished. It may have died: see `expires_ms`.
    InProgress {
        /// The replica that holds the marker.
        owner: String,
        /// When its lease lapses (server time).
        expires_ms: u64,
    },
    /// It finished.
    Done {
        /// The replica that ran it.
        owner: String,
        /// When it finished (server time).
        finished_ms: u64,
        /// Revisions it wrote.
        imported: u64,
        /// Entries it skipped as already present.
        skipped: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    InProgress,
    Done,
}

/// The import marker.
#[derive(Debug, Clone)]
struct Marker {
    phase: Phase,
    owner: String,
    /// Proof of this particular claim.
    claim: String,
    /// Server time the import first started; it fixes the clock cap across takeovers.
    started_ms: u64,
    expires_ms: u64,
    finished_ms: u64,
    imported: u64,
    skipped: u64,
}

impl Marker {
    fn encode(&self) -> String {
        let phase = match self.phase {
            Phase::InProgress => "in_progress",
            Phase::Done => "done",
        };
        Value::object([
            ("v", Value::from(MARKER_FORMAT)),
            ("state", Value::from(phase)),
            ("owner", Value::from(self.owner.as_str())),
            ("claim", Value::from(self.claim.as_str())),
            ("started_ms", Value::from(self.started_ms)),
            ("expires_ms", Value::from(self.expires_ms)),
            ("finished_ms", Value::from(self.finished_ms)),
            ("imported", Value::from(self.imported)),
            ("skipped", Value::from(self.skipped)),
        ])
        .to_json()
    }

    fn decode(text: &str) -> Result<Self> {
        let bad = |why: &str| Error::parse("import marker", why.to_string());
        let v = json::parse(text)?;
        if v.get("v").and_then(Value::as_u64) != Some(MARKER_FORMAT) {
            return Err(bad("unsupported format version"));
        }
        let s = |k: &str| {
            v.get(k)
                .and_then(Value::as_str)
                .map(str::to_string)
                .ok_or_else(|| bad(k))
        };
        let n = |k: &str| v.get(k).and_then(Value::as_u64).ok_or_else(|| bad(k));
        let phase = match s("state")?.as_str() {
            "in_progress" => Phase::InProgress,
            "done" => Phase::Done,
            _ => return Err(bad("state")),
        };
        Ok(Self {
            phase,
            owner: s("owner")?,
            claim: s("claim")?,
            started_ms: n("started_ms")?,
            expires_ms: n("expires_ms")?,
            finished_ms: n("finished_ms")?,
            imported: n("imported")?,
            skipped: n("skipped")?,
        })
    }
}

/// What claiming the marker found.
enum Claim {
    /// This replica owns the import.
    Held(Marker),
    /// It has finished.
    Done,
    /// Another replica owns it and its lease has not lapsed.
    Busy(Marker),
}

/// How a marker write is guarded.
enum Guard {
    /// Create it, failing if it exists.
    Create,
    /// Replace the version with this ETag.
    Replace(String),
}

/// The progress of one run, carried across flushes.
#[derive(Default)]
struct Run {
    imported: usize,
    skipped: usize,
    commits: usize,
    /// Revisions staged since the last flush.
    staged: usize,
    /// Inline bytes staged since the last flush.
    inline_bytes: usize,
    max_hlc: Hlc,
    /// Some revision references chunks (a staged marker was written).
    chunked: bool,
    last_renewed_ms: u64,
}

/// What staging one entry added.
struct Staged {
    hlc: Hlc,
    inline_bytes: usize,
    chunked: bool,
}

fn valid_import_id(id: &str) -> bool {
    (1..=MAX_ID_LEN).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// The number of an imported revision's id: 52 bits of a hash of what the entry says, above
/// [`IMPORTED_REV_BASE`] so it never meets a replica's own counter.
fn import_number(
    path: &LogicalPath,
    kind: Kind,
    subject: Option<&str>,
    hlc_ms: u64,
    client: &ClientId,
    attrs: (u64, &[(String, String)]),
) -> u64 {
    let (mtime_ms, meta) = attrs;
    let mut meta = meta.to_vec();
    meta.sort();
    let mut text = format!(
        "bucketkeep import\0{client}\0{hlc_ms}\0{path}\0{}\0{}\0{mtime_ms}",
        kind.as_str(),
        subject.unwrap_or_default()
    );
    for (k, v) in &meta {
        text.push_str(&format!("\0{}:{k}={v}", k.len()));
    }
    let bits = sha256(text.as_bytes())
        .first_chunk::<8>()
        .map_or(0, |b| u64::from_be_bytes(*b) >> 12);
    IMPORTED_REV_BASE + bits
}

impl<T: Transport, S: StateStore> Replica<T, S> {
    fn import_key(&self, id: &str) -> Result<String> {
        if !valid_import_id(id) {
            return Err(Error::invalid(
                "import id",
                format!("`{id}`: use 1-{MAX_ID_LEN} of A-Z a-z 0-9 _ -"),
            ));
        }
        Ok(self.key(&format!("imports/{id}.json")))
    }

    fn read_marker(&mut self, key: &str) -> Result<Option<(Marker, String)>> {
        let out = match self.s3.get_object(GetObject::new(key)) {
            Ok(o) => o,
            Err(Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let body = self.open_body(key, out.body)?;
        let text =
            String::from_utf8(body).map_err(|_| Error::parse("import marker", "not UTF-8"))?;
        Ok(Some((Marker::decode(&text)?, out.etag)))
    }

    fn write_marker(&mut self, key: &str, marker: &Marker, guard: Guard) -> Result<()> {
        let mut put = PutObject::new(key, self.seal_body(key, marker.encode().as_bytes())?);
        put.content_type = Some("application/json".into());
        if self.conditional() {
            match guard {
                Guard::Create => put.if_none_match = Some("*".into()),
                Guard::Replace(etag) => put.if_match = Some(etag),
            }
        }
        self.s3.put_object(put).map(|_| ())
    }

    /// Take the marker: create it, or take it over when it is ours or its lease lapsed.
    fn claim_import(&mut self, key: &str) -> Result<Claim> {
        let me = self.client.to_string();
        for _ in 0..3 {
            let now = self.now_ms();
            let (started_ms, guard) = match self.read_marker(key)? {
                Some((m, _)) if m.phase == Phase::Done => return Ok(Claim::Done),
                Some((m, _)) if m.owner != me && m.expires_ms >= now => {
                    return Ok(Claim::Busy(m));
                }
                // The first start fixes the clock cap, so a takeover caps entries the same way.
                Some((m, etag)) => (m.started_ms, Guard::Replace(etag)),
                None => (now, Guard::Create),
            };
            let mine = Marker {
                phase: Phase::InProgress,
                owner: me.clone(),
                claim: format!("{me}-{now}"),
                started_ms,
                expires_ms: now.saturating_add(IMPORT_LEASE_MS),
                finished_ms: 0,
                imported: 0,
                skipped: 0,
            };
            match self.write_marker(key, &mine, guard) {
                Ok(()) => {}
                Err(Error::Precondition) => continue,
                Err(e) => return Err(e),
            }
            if !self.conditional() {
                // No conditional writes: the last writer won, so read back who that was.
                match self.read_marker(key)? {
                    Some((m, _)) if m.claim == mine.claim => {}
                    _ => continue,
                }
            }
            return Ok(Claim::Held(mine));
        }
        match self.read_marker(key)? {
            Some((m, _)) if m.phase == Phase::Done => Ok(Claim::Done),
            Some((m, _)) => Ok(Claim::Busy(m)),
            None => Err(Error::Conflict(format!("import marker {key} is contended"))),
        }
    }

    /// Change the marker if it is still ours (same claim, not done).
    fn update_marker(
        &mut self,
        key: &str,
        claim: &str,
        change: impl FnOnce(&mut Marker),
    ) -> Result<()> {
        let lost = || Error::Conflict(format!("import marker {key} is no longer ours"));
        let Some((mut m, etag)) = self.read_marker(key)? else {
            return Err(lost());
        };
        if m.claim != claim || m.phase != Phase::InProgress {
            return Err(lost());
        }
        change(&mut m);
        match self.write_marker(key, &m, Guard::Replace(etag)) {
            Err(Error::Precondition) => Err(lost()),
            other => other,
        }
    }

    fn renew_import(&mut self, key: &str, marker: &Marker, run: &mut Run) -> Result<()> {
        let now = self.now_ms();
        self.update_marker(key, &marker.claim, |m| {
            m.expires_ms = now.saturating_add(IMPORT_LEASE_MS);
        })?;
        run.last_renewed_ms = now;
        Ok(())
    }

    /// What the marker of import `id` says. Reads one object.
    pub fn import_status(&mut self, id: &str) -> Result<ImportStatus> {
        self.operation("import_status", id, crate::Phase::Request, |r| {
            r.import_status_inner(id)
        })
    }

    fn import_status_inner(&mut self, id: &str) -> Result<ImportStatus> {
        let key = self.import_key(id)?;
        Ok(match self.read_marker(&key)? {
            None => ImportStatus::NotStarted,
            Some((m, _)) if m.phase == Phase::Done => ImportStatus::Done {
                owner: m.owner,
                finished_ms: m.finished_ms,
                imported: m.imported,
                skipped: m.skipped,
            },
            Some((m, _)) => ImportStatus::InProgress {
                owner: m.owner,
                expires_ms: m.expires_ms,
            },
        })
    }

    /// Import existing history once, keeping each entry's original clock and client.
    ///
    /// `id` names the import (1-128 of `A-Z a-z 0-9 _ -`, chosen by the caller and the same on
    /// every device that might run it). The first replica to call this takes the marker
    /// `.bucketkeep/imports/<id>.json` and imports `entries`; every other call returns
    /// [`ImportOutcome::AlreadyDone`] without reading `entries`, or
    /// [`ImportOutcome::InProgress`] while the first is still running. Call [`Replica::sync`]
    /// afterwards to see what another replica imported.
    ///
    /// Entries are read lazily. Each becomes a revision with the entry's client and clock (a
    /// clock more than [`MAX_FUTURE_MS`] past the server's time at the start is capped), the
    /// path's older heads as parents, and a revision id derived from the entry, so an entry
    /// already in the bucket (same id, or the same client, clock and content) is skipped. The
    /// revisions are staged in batches and pushed as commits of up to
    /// [`MAX_REVISIONS_PER_COMMIT`] in this replica's journal. When it finishes, this replica's
    /// clock is past the largest imported one.
    ///
    /// If an entry is invalid, or a request fails, the call returns the error after saving and
    /// pushing what it already staged and giving the marker up, so a retry (here or on another
    /// replica) continues where it stopped. The import is not transactional: the entries
    /// before the failure stay imported. See [`ImportEntry`] for the order to feed entries in.
    ///
    /// The report and the finished marker count the run that finished: after a takeover, what
    /// the earlier owner imported shows as skipped. On a store without conditional writes the
    /// marker is best effort, as for leases: two replicas may both import, which costs work
    /// but not correctness, since an entry has the same revision id whoever imports it.
    pub fn import(
        &mut self,
        id: &str,
        entries: impl Iterator<Item = ImportEntry>,
    ) -> Result<ImportReport> {
        self.operation("import", id, crate::Phase::PushCommit, |r| {
            r.import_inner(id, entries)
        })
    }

    fn import_inner(
        &mut self,
        id: &str,
        entries: impl Iterator<Item = ImportEntry>,
    ) -> Result<ImportReport> {
        let key = self.import_key(id)?;
        let report = |outcome| ImportReport {
            outcome,
            imported: 0,
            skipped: 0,
            commits: 0,
        };
        let marker = match self.claim_import(&key)? {
            Claim::Done => return Ok(report(ImportOutcome::AlreadyDone)),
            Claim::Busy(m) => {
                return Ok(report(ImportOutcome::InProgress {
                    owner: m.owner,
                    expires_ms: m.expires_ms,
                }));
            }
            Claim::Held(m) => m,
        };
        let out = self.run_import(&key, &marker, entries);
        if out.is_err() {
            // Let the next caller take over now rather than after the lease lapses.
            let _ =
                self.uncancellable(|r| r.update_marker(&key, &marker.claim, |m| m.expires_ms = 0));
        }
        out
    }

    fn run_import(
        &mut self,
        key: &str,
        marker: &Marker,
        entries: impl Iterator<Item = ImportEntry>,
    ) -> Result<ImportReport> {
        // See what an earlier, interrupted attempt already pushed, and push our own changes
        // first so the import's commits hold imported revisions only.
        self.push_inner()?;
        let cap_ms = marker.started_ms.saturating_add(MAX_FUTURE_MS);
        let mut run = Run {
            last_renewed_ms: self.now_ms(),
            ..Run::default()
        };
        // The claim may be old by now: push and pull can take a while.
        self.renew_import(key, marker, &mut run)?;
        self.start_import_batch();
        let looped = self.import_loop(key, marker, cap_ms, entries, &mut run);
        // Whatever the loop did is saved and pushed, so a failure loses no work.
        let flushed = self.flush_import(&mut run);
        if flushed.is_ok() && run.chunked {
            let staged = self.staged_key(&self.client.clone());
            let removed = self.s3.delete_object(&staged, None);
            if looped.is_ok() {
                removed?;
            }
        }
        looped?;
        flushed?;
        // Best effort, as after any push: the commits are durable already.
        let _ = self.publish_client(run.commits > 0);
        let now = self.now_ms();
        let (imported, skipped) = (run.imported as u64, run.skipped as u64);
        self.update_marker(key, &marker.claim, |m| {
            m.phase = Phase::Done;
            m.expires_ms = now;
            m.finished_ms = now;
            m.imported = imported;
            m.skipped = skipped;
        })?;
        Ok(ImportReport {
            outcome: ImportOutcome::Imported,
            imported: run.imported,
            skipped: run.skipped,
            commits: run.commits,
        })
    }

    fn import_loop(
        &mut self,
        key: &str,
        marker: &Marker,
        cap_ms: u64,
        entries: impl Iterator<Item = ImportEntry>,
        run: &mut Run,
    ) -> Result<()> {
        for entry in entries {
            match self.import_one(entry, cap_ms)? {
                None => run.skipped += 1,
                Some(s) => {
                    run.imported += 1;
                    run.staged += 1;
                    run.inline_bytes += s.inline_bytes;
                    run.max_hlc = run.max_hlc.max(s.hlc);
                    run.chunked |= s.chunked;
                }
            }
            if run.staged >= MAX_REVISIONS_PER_COMMIT || run.inline_bytes >= FLUSH_INLINE_BYTES {
                self.flush_import(run)?;
                self.start_import_batch();
                self.renew_import(key, marker, run)?;
            } else if self.now_ms().saturating_sub(run.last_renewed_ms) >= IMPORT_LEASE_MS / 4 {
                self.renew_import(key, marker, run)?;
            }
        }
        Ok(())
    }

    /// Defer saves and collect the feed changes of the entries staged from now on.
    fn start_import_batch(&mut self) {
        self.batch = Some(BatchState::default());
        self.begin_batch();
    }

    /// Save what is staged and push it as commits, ending the batch the loop runs in.
    fn flush_import(&mut self, run: &mut Run) -> Result<()> {
        if run.max_hlc > Hlc::ZERO {
            let now = self.now_ms();
            self.local.hlc = self.local.hlc.observe(run.max_hlc, now);
        }
        // One feed append for the commit's worth of entries, saved with the rest of the state.
        self.end_batch(true, Origin::Local);
        self.flush_batch()?;
        run.commits += self.write_pending()?;
        run.staged = 0;
        run.inline_bytes = 0;
        Ok(())
    }

    /// Stage one entry as a revision, or return `None` if the bucket already has it.
    fn import_one(&mut self, entry: ImportEntry, cap_ms: u64) -> Result<Option<Staged>> {
        let path = LogicalPath::new(&entry.path)?;
        let hlc = Hlc {
            physical_ms: entry.hlc_ms.min(cap_ms),
            logical: 0,
        };
        let (kind, target, data) = match entry.content {
            ImportContent::File(data) => (Kind::File, None, Some(data)),
            ImportContent::Dir => (Kind::Dir, None, None),
            ImportContent::Symlink(target) => {
                if target.is_empty() || target.contains('\0') || target.len() > 4096 {
                    return Err(Error::invalid(
                        "symlink target",
                        "must be 1-4096 bytes without NUL",
                    ));
                }
                (Kind::Symlink, Some(target), None)
            }
            ImportContent::Tombstone => (Kind::Tombstone, None, None),
        };
        let content_hash = data.as_deref().map(|d| self.content_id(d));
        let number = import_number(
            &path,
            kind,
            content_hash.as_deref().or(target.as_deref()),
            hlc.physical_ms,
            &entry.original_client,
            (entry.mtime_ms, &entry.meta),
        );
        let mut r = Revision {
            rev: RevId::new(hlc, &entry.original_client, number),
            path: path.clone(),
            parents: Vec::new(),
            kind,
            size: 0,
            chunks: Vec::new(),
            inline: None,
            content_hash,
            mtime_ms: entry.mtime_ms,
            mode: None,
            target,
            meta: entry.meta,
            moved_from: None,
            client: entry.original_client,
            hlc,
        };
        let present = self.state.get(&r.rev).is_some()
            || self
                .state
                .history(&path)
                .iter()
                .any(|h| h.client == r.client && h.hlc == r.hlc && equivalent(h, &r));
        if present {
            return Ok(None);
        }
        // Supersede what the path held before this entry; a later head is left alone.
        r.parents = self
            .state
            .heads(&path)
            .into_iter()
            .filter(|h| lww_order(h, &r) != Ordering::Greater)
            .map(|h| h.rev.clone())
            .collect();
        if let Some(data) = &data {
            self.attach_content(&mut r, data)?;
        }
        let staged = Staged {
            hlc,
            inline_bytes: r.inline.as_ref().map_or(0, Vec::len) + r.chunks.len() * 70,
            chunked: !r.chunks.is_empty(),
        };
        self.stage(vec![r])?;
        Ok(Some(staged))
    }
}

#[cfg(test)]
#[path = "import_suites_test.rs"]
mod tests;
