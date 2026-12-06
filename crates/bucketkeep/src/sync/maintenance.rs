//! Compaction, garbage collection, the operation log and mirror mode.

use std::collections::{BTreeMap, BTreeSet};

use crate::http::Transport;
use crate::json;
use crate::s3::PutObject;
use crate::{Error, Phase, Result, TransportKind};

use super::lease::Lease;
use super::record::is_hash;
use super::replica::Replica;
use super::snapshot::{Retention, Snapshot, retain};
use super::{ClientId, Commit, Hlc, Kind, LogicalPath, Revision, StateStore};

/// How long maintenance holds its lease.
const LEASE_TTL_MS: u64 = 10 * 60 * 1000;
/// The shortest garbage-collection grace period: twice the age at which a reused blob is
/// rewritten, so a writer always has hours to commit a reference to a blob it found in place.
pub const MIN_GC_GRACE_MS: u64 = 12 * 60 * 60 * 1000;
/// How many snapshots compaction keeps.
const KEEP_SNAPSHOTS: usize = 2;

/// What [`Replica::compact`] does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactOptions {
    /// Which old revisions to keep (heads are always kept).
    pub retention: Retention,
}

/// What a compaction did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactReport {
    /// The snapshot written.
    pub snapshot_key: String,
    /// Revisions in it.
    pub revisions_kept: usize,
    /// Journal entries deleted (those the previous snapshot already covered).
    pub journal_deleted: usize,
    /// Older snapshots deleted.
    pub snapshots_deleted: usize,
}

/// What a garbage collection did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcReport {
    /// Blobs looked at.
    pub scanned: usize,
    /// Blobs still referenced.
    pub referenced: usize,
    /// Unreferenced blobs deleted (older than the grace period).
    pub deleted: usize,
}

fn valid_lease_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn chunks_of<'a>(revisions: impl Iterator<Item = &'a Revision>, into: &mut BTreeSet<String>) {
    for r in revisions {
        into.extend(r.chunks.iter().cloned());
    }
}

impl<T: Transport, S: StateStore> Replica<T, S> {
    /// Take the advisory lease `name` (lowercase letters, digits and `-`) for `ttl_ms`.
    /// Fails with [`Error::Conflict`] while another replica holds it.
    pub fn acquire_lease(&mut self, name: &str, ttl_ms: u64) -> Result<Lease> {
        self.operation("acquire_lease", name, Phase::Request, |r| {
            r.acquire_lease_inner(name, ttl_ms)
        })
    }

    fn acquire_lease_inner(&mut self, name: &str, ttl_ms: u64) -> Result<Lease> {
        if !valid_lease_name(name) {
            return Err(Error::invalid("lease name", "use 1-64 of a-z, 0-9 and -"));
        }
        let key = self.key(&format!("leases/{name}.json"));
        let holder = self.client.to_string();
        let conditional = self.conditional();
        Lease::acquire(&mut self.s3, &key, &holder, ttl_ms, conditional)
    }

    /// Give a lease back.
    pub fn release_lease(&mut self, lease: Lease) -> Result<()> {
        self.operation("release_lease", "", Phase::Request, |r| {
            lease.release(&mut r.s3)
        })
    }

    fn with_lease<R>(&mut self, f: impl FnOnce(&mut Self, &mut Lease) -> Result<R>) -> Result<R> {
        let mut lease = self.acquire_lease_inner("compact", LEASE_TTL_MS)?;
        let out = f(self, &mut lease);
        // Whatever happened, give the lease back: a cancelled run must not hold others off.
        let released = self.uncancellable(|r| lease.release(&mut r.s3));
        let value = out?;
        released?;
        Ok(value)
    }

    /// Snapshot keys, oldest first. A name whose clock is unreadable or too far ahead of the
    /// server sorts as oldest, so it is never taken as the newest and is pruned first.
    fn snapshot_keys(&mut self) -> Result<Vec<String>> {
        let prefix = self.key("snapshots/");
        let server = self.now_ms();
        let mut keys: Vec<(bool, String)> = self
            .s3
            .list_all(&prefix, None)?
            .into_iter()
            .map(|o| o.key)
            .filter(|k| k.ends_with(".json"))
            .map(|k| {
                let sane = k
                    .rsplit('/')
                    .next()
                    .and_then(|name| name.get(..19))
                    .and_then(|h| Hlc::decode(h).ok())
                    .is_some_and(|h| !h.is_too_far_ahead_of(server));
                (sane, k)
            })
            .collect();
        keys.sort();
        Ok(keys.into_iter().map(|(_, k)| k).collect())
    }

    fn read_snapshot(&mut self, key: &str) -> Result<Option<Snapshot>> {
        self.say("pull", key, Phase::PullJournal, 0, None);
        let body = match self.get_body(key) {
            Ok(Some(b)) => {
                let n = b.len() as u64;
                self.say("pull", key, Phase::PullJournal, n, Some(n));
                b
            }
            Ok(None) | Err(Error::Crypto(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        Ok(String::from_utf8(body)
            .ok()
            .and_then(|t| Snapshot::from_json(&t).ok()))
    }

    /// The newest readable snapshot, if any.
    pub(super) fn newest_snapshot(&mut self) -> Result<Option<Snapshot>> {
        for key in self.snapshot_keys()?.iter().rev() {
            if let Some(s) = self.read_snapshot(key)? {
                return Ok(Some(s));
            }
        }
        Ok(None)
    }

    /// Sync, write a snapshot of the state (old revisions dropped per `opts.retention`), delete
    /// the journal entries the previous snapshot covered (each client's newest entry stays) and
    /// all but the newest two snapshots. Runs under the `compact` lease.
    pub fn compact(&mut self, opts: &CompactOptions) -> Result<CompactReport> {
        self.operation("compact", "", Phase::Compact, |r| {
            r.with_lease(|r, lease| r.compact_held(opts, lease))
        })
    }

    fn compact_held(&mut self, opts: &CompactOptions, lease: &mut Lease) -> Result<CompactReport> {
        let synced = self.sync_inner()?;
        if !synced.gaps.is_empty() || self.pending() > 0 {
            return Err(Error::Conflict(
                "the journal has gaps or unpushed changes; not compacting".into(),
            ));
        }
        let previous_keys = self.snapshot_keys()?;
        // The retained state is only adopted (and the local state rewritten in full) once its
        // snapshot is in the bucket: a failed upload leaves the replica exactly as it was, so
        // retrying a compaction that keeps failing costs the upload and nothing else.
        let retained = retain(&self.state, &opts.retention);
        self.local.hlc = self.local.hlc.tick(self.now_ms());
        let hlc = self.local.hlc;
        let snap = Snapshot::of(
            &retained,
            self.local.cursors.clone(),
            hlc,
            self.client.clone(),
        );
        let snapshot_key = self.key(&format!("snapshots/{}-{}.json", hlc.encode(), self.client));
        let text = snap.to_json();
        let revisions_kept = snap.revisions.len();
        drop(snap);
        let size = text.len() as u64;
        self.say("compact", &snapshot_key, Phase::Compact, 0, Some(size));
        self.check_packing();
        self.put_packed(&snapshot_key, text.as_bytes(), "application/json")?;
        self.say("compact", &snapshot_key, Phase::Compact, size, Some(size));
        drop(text);
        self.state = retained;
        // The state was replaced, not extended: the appended changes cannot describe it.
        self.persist.force_full = true;
        self.save()?;
        // Only the cursors of the snapshot before this one are needed, to prune what it covered;
        // it is read now that the new one is written, not on every attempt.
        let mut previous = None;
        for key in previous_keys.iter().rev() {
            if let Some(s) = self.read_snapshot(key)? {
                previous = Some(s.cursors);
                break;
            }
        }

        // Deleting is only safe while the lease is still ours.
        lease.renew(&mut self.s3, LEASE_TTL_MS)?;
        let mut journal_deleted = 0;
        if let Some(cursors) = previous {
            for (c, &upto) in &cursors {
                journal_deleted += self.prune_journal(c, upto)?;
            }
        }
        // Oldest first, as `snapshot_keys` orders them; the one just written is the newest.
        let mut all = previous_keys;
        all.retain(|k| *k != snapshot_key);
        all.push(snapshot_key.clone());
        let doomed: Vec<String> = all[..all.len().saturating_sub(KEEP_SNAPSHOTS)].to_vec();
        let snapshots_deleted = self.delete_keys(&doomed)?;
        Ok(CompactReport {
            snapshot_key,
            revisions_kept,
            journal_deleted,
            snapshots_deleted,
        })
    }

    fn prune_journal(&mut self, c: &ClientId, upto: u64) -> Result<usize> {
        let keys: Vec<String> = self
            .s3
            .list_all(&self.key(&format!("journal/{c}/")), None)?
            .into_iter()
            .map(|o| o.key)
            .collect();
        let newest = keys.iter().filter_map(|k| seq_of(k)).max().unwrap_or(0);
        let doomed: Vec<String> = keys
            .into_iter()
            .filter(|k| seq_of(k).is_some_and(|s| s <= upto && s < newest))
            .collect();
        self.delete_keys(&doomed)
    }

    fn delete_keys(&mut self, keys: &[String]) -> Result<usize> {
        if keys.is_empty() {
            return Ok(0);
        }
        let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
        let out = self.s3.delete_objects(&refs)?;
        if let Some(f) = out.errors.first() {
            return Err(Error::transport(
                TransportKind::Other,
                format!("could not delete {}: {}", f.key, f.code),
            ));
        }
        Ok(keys.len())
    }

    /// Delete blobs that nothing references and that are older than `grace_ms` (at least
    /// [`MIN_GC_GRACE_MS`]). References come from the newest snapshot, every journal entry still
    /// in the bucket, every replica's
    /// `staged/` marker (chunks uploaded but not yet pushed) and this replica's own state. Runs under the `compact` lease and refuses to
    /// run while any journal entry is missing or unreadable.
    pub fn gc(&mut self, grace_ms: u64) -> Result<GcReport> {
        if grace_ms < MIN_GC_GRACE_MS {
            return Err(Error::invalid("gc grace", "must be at least 12 hours"));
        }
        self.operation("gc", "", Phase::Gc, |r| {
            r.with_lease(|r, lease| r.gc_held(grace_ms, lease))
        })
    }

    fn gc_held(&mut self, grace_ms: u64, lease: &mut Lease) -> Result<GcReport> {
        let pulled = self.pull_inner()?;
        if !pulled.gaps.is_empty() {
            return Err(Error::Conflict(
                "the journal has gaps; not collecting".into(),
            ));
        }
        let mut live = BTreeSet::new();
        chunks_of(self.state.revisions(), &mut live);
        if let Some(s) = self.newest_snapshot()? {
            chunks_of(s.revisions.iter(), &mut live);
        }
        for c in self.journal_clients()? {
            let keys = self
                .s3
                .list_all(&self.key(&format!("journal/{c}/")), None)?;
            for key in keys.into_iter().map(|o| o.key) {
                let commit = self
                    .read_journal(&key)?
                    .and_then(|body| Commit::from_json(&body).ok());
                let Some(commit) = commit else {
                    // An entry this replica stepped over was never applied, so nothing live uses
                    // it; any other unreadable entry could still be referenced.
                    if super::replica::seq_of(&key)
                        .is_some_and(|seq| self.local.skipped.contains(&(c.clone(), seq)))
                    {
                        continue;
                    }
                    return Err(Error::Conflict(format!(
                        "{key} is unreadable; not collecting"
                    )));
                };
                chunks_of(commit.revisions.iter(), &mut live);
            }
        }
        for o in self.s3.list_all(&self.key("staged/"), None)? {
            let Some(body) = self.get_body(&o.key)? else {
                continue;
            };
            let chunks = String::from_utf8(body)
                .ok()
                .and_then(|text| json::parse(&text).ok())
                .and_then(|doc| {
                    doc.get("chunks")?
                        .as_array()?
                        .iter()
                        .map(|c| c.as_str().filter(|c| is_hash(c)).map(str::to_string))
                        .collect::<Option<Vec<String>>>()
                })
                .ok_or_else(|| {
                    Error::Conflict(format!("{} is unreadable; not collecting", o.key))
                })?;
            live.extend(chunks);
        }
        let now = self.now_ms();
        let blobs = self.s3.list_all(&self.key("blobs/"), None)?;
        let scanned = blobs.len();
        let mut referenced = 0;
        let mut doomed = Vec::new();
        let mut doomed_bytes = 0u64;
        for o in blobs {
            let id = o.key.rsplit('/').next().unwrap_or_default();
            if live.contains(id) {
                referenced += 1;
            } else if o
                .last_modified
                .is_some_and(|t| now.saturating_sub(t.as_ms()) > grace_ms)
            {
                doomed_bytes += o.size;
                doomed.push(o.key);
            }
        }
        lease.renew(&mut self.s3, LEASE_TTL_MS)?;
        self.say("gc", "", Phase::Gc, 0, Some(doomed_bytes));
        let deleted = self.delete_keys(&doomed)?;
        self.say("gc", "", Phase::Gc, doomed_bytes, Some(doomed_bytes));
        Ok(GcReport {
            scanned,
            referenced,
            deleted,
        })
    }

    fn mirror_key(&self, path: &LogicalPath) -> String {
        if self.opts.prefix.is_empty() {
            path.to_string()
        } else {
            format!("{}/{path}", self.opts.prefix)
        }
    }

    /// Mirror mode: keep each live file's content as a plain object at its path.
    pub(super) fn mirror(&mut self) -> Result<()> {
        if !self.opts.mirror {
            return Ok(());
        }
        let live: BTreeMap<LogicalPath, Revision> = self
            .state
            .paths()
            .filter_map(|p| self.live(p))
            .filter(|r| r.kind == Kind::File)
            .map(|r| (r.path.clone(), r.clone()))
            .collect();
        for (path, r) in &live {
            if self.local.mirrored.get(path) == Some(&r.rev) {
                continue;
            }
            let data = self.content_of_as("mirror", r)?;
            let key = self.mirror_key(path);
            self.s3.put_object(PutObject::new(key, data))?;
            self.local.mirrored.insert(path.clone(), r.rev.clone());
            self.persist.note_mirror_set(path.clone(), r.rev.clone());
            self.save()?;
        }
        let gone: Vec<LogicalPath> = self
            .local
            .mirrored
            .keys()
            .filter(|p| !live.contains_key(*p))
            .cloned()
            .collect();
        for path in gone {
            let key = self.mirror_key(&path);
            self.s3.delete_object(&key, None)?;
            self.local.mirrored.remove(&path);
            self.persist.note_mirror_del(path.clone());
            self.save()?;
        }
        Ok(())
    }

    /// Write what the operation log recorded since the last flush as one segment.
    pub(super) fn flush_log(&mut self) -> Result<()> {
        let Some(segment) = self.log.as_ref().and_then(|l| l.drain_segment()) else {
            return Ok(());
        };
        self.log_seq += 1;
        let key = self.key(&format!(
            "logs/{}/{}/{:08}.jsonl",
            self.client, self.session, self.log_seq
        ));
        // The record of what was done (a cancelled sync included) is written regardless.
        self.uncancellable(|r| r.put_body(&key, segment.as_bytes(), "application/x-ndjson"))
    }
}

fn seq_of(key: &str) -> Option<u64> {
    let name = key.rsplit('/').next()?.strip_suffix(".json")?;
    (name.len() == 16 && name.bytes().all(|b| b.is_ascii_digit()))
        .then(|| name.parse().ok())
        .flatten()
}

#[cfg(test)]
#[path = "maintenance_suites_test.rs"]
mod tests;
