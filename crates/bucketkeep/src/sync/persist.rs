//! How a replica's local state reaches its [`StateStore`]: whole, or as appended changes.
//!
//! A *whole* save writes the folded state (every revision) as one blob and starts a new
//! generation. An *incremental* save appends one small record holding what changed since the
//! last save: the small fields in full (clock, counters, cursors, outbox, flags) and an ordered
//! list of changes to the large collections (revisions folded in, revisions staged, staged
//! revisions frozen into a commit, skipped entries, mirror entries, change feed entries). Opening replays the
//! records over the blob. A record carries the generation of the blob it follows, so records
//! left behind by a crash between a whole save and the store's cleanup are ignored.
//!
//! The log is folded back into a whole save once it would be longer than the blob (so the
//! cost of a save stays proportional to the change, amortised) and whenever the state was
//! replaced rather than extended (compaction).

use crate::json::{self, Value};
use crate::{Error, Result};

use super::changes::Change;
use super::replica::Local;
use super::{ClientId, LogicalPath, RevId, Revision, State, StateStore};

/// The log may grow to at least this many bytes before it is folded into the blob, however
/// small the blob is.
const MIN_LOG_BUDGET: usize = 1 << 20;
const DELTA_FORMAT: u64 = 1;

/// One change to a large collection, in the order it happened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Op {
    /// Revisions folded into the state (pulled, or adopted from a snapshot).
    Insert(Vec<RevId>),
    /// Revisions folded into the state and queued for the next push.
    Stage(Vec<RevId>),
    /// The first `n` queued revisions were frozen into a commit.
    Drain(usize),
    /// A journal entry was stepped over.
    Skip(ClientId, u64),
    /// A path was mirrored at a revision.
    MirrorSet(LogicalPath, RevId),
    /// A path's mirror was removed.
    MirrorDel(LogicalPath),
    /// Changes appended to the change feed, then the `usize` oldest entries dropped.
    Feed(Vec<Change>, usize),
}

/// Bookkeeping for saving a replica's local state.
#[derive(Debug)]
pub(super) struct Persist {
    /// Generation of the blob in the store; bumped by every whole save.
    generation: u64,
    /// Whether the store holds a blob to append to.
    base_saved: bool,
    /// False once the store declined an append: changes are then not tracked at all.
    incremental: bool,
    /// Make the next save a whole one (an append failed, or the state was replaced).
    pub(super) force_full: bool,
    snapshot_bytes: usize,
    log_bytes: usize,
    ops: Vec<Op>,
    /// The small fields as last saved, to tell whether anything changed.
    scalars: Option<String>,
}

impl Persist {
    fn fresh() -> Self {
        Self {
            generation: 0,
            base_saved: false,
            incremental: true,
            force_full: false,
            snapshot_bytes: 0,
            log_bytes: 0,
            ops: Vec::new(),
            scalars: None,
        }
    }

    pub(super) fn note_insert(&mut self, id: RevId) {
        if !self.incremental {
            return;
        }
        if let Some(Op::Insert(ids)) = self.ops.last_mut() {
            ids.push(id);
        } else {
            self.ops.push(Op::Insert(vec![id]));
        }
    }

    pub(super) fn note_stage(&mut self, mut staged: Vec<RevId>) {
        if !self.incremental {
            return;
        }
        if let Some(Op::Stage(ids)) = self.ops.last_mut() {
            ids.append(&mut staged);
        } else {
            self.ops.push(Op::Stage(staged));
        }
    }

    pub(super) fn note_drain(&mut self, n: usize) {
        if self.incremental {
            self.ops.push(Op::Drain(n));
        }
    }

    pub(super) fn note_skip(&mut self, client: ClientId, seq: u64) {
        if self.incremental {
            self.ops.push(Op::Skip(client, seq));
        }
    }

    pub(super) fn note_mirror_set(&mut self, path: LogicalPath, rev: RevId) {
        if self.incremental {
            self.ops.push(Op::MirrorSet(path, rev));
        }
    }

    pub(super) fn note_mirror_del(&mut self, path: LogicalPath) {
        if self.incremental {
            self.ops.push(Op::MirrorDel(path));
        }
    }

    pub(super) fn note_feed(&mut self, changes: Vec<Change>, trimmed: usize) {
        if self.incremental && !changes.is_empty() {
            self.ops.push(Op::Feed(changes, trimmed));
        }
    }

    /// Forget the changes made so far (they are about to be saved some other way).
    fn saved(&mut self, scalars: String) {
        self.ops.clear();
        self.ops.shrink_to_fit();
        self.scalars = Some(scalars);
    }
}

impl Local {
    fn scalars_json(&self) -> String {
        Value::object(self.scalar_pairs()).to_json()
    }
}

/// Load the saved local state: the blob, then the records appended after it.
pub(super) fn restore<S: StateStore>(
    store: &mut S,
    client: &ClientId,
    prefix: &str,
) -> Result<(Local, State, Persist)> {
    let Some(bytes) = store.load()? else {
        return Ok((Local::default(), State::default(), Persist::fresh()));
    };
    let snapshot_bytes = bytes.len();
    let text = String::from_utf8(bytes).map_err(|_| Error::State("state is not UTF-8".into()))?;
    let doc = json::parse(&text)?;
    drop(text);
    let (mut local, mut state, generation) = Local::from_value(&doc, client, prefix)?;
    drop(doc);
    let mut persist = Persist {
        generation,
        base_saved: true,
        snapshot_bytes,
        ..Persist::fresh()
    };
    for record in store.load_appended()? {
        let text = std::str::from_utf8(&record)
            .map_err(|_| Error::State("state log is not UTF-8".into()))?;
        if apply_delta(&mut local, &mut state, generation, text)? {
            persist.log_bytes += record.len();
        }
    }
    persist.scalars = Some(local.scalars_json());
    Ok((local, state, persist))
}

fn bad(what: &str) -> Error {
    Error::State(format!("state log: {what}"))
}

/// Replay one record. Returns `false` (changing nothing) for a record of another generation.
fn apply_delta(local: &mut Local, state: &mut State, generation: u64, text: &str) -> Result<bool> {
    let v = json::parse(text)?;
    if v.get("v").and_then(Value::as_u64) != Some(DELTA_FORMAT) {
        return Err(bad("unsupported record format"));
    }
    if v.get("gen").and_then(Value::as_u64) != Some(generation) {
        return Ok(false);
    }
    local.set_scalars(v.get("scalars").ok_or_else(|| bad("no scalars"))?)?;
    let revs = |op: &Value| -> Result<Vec<Revision>> {
        op.get("revs")
            .and_then(Value::as_array)
            .ok_or_else(|| bad("revisions"))?
            .iter()
            .map(Revision::from_value)
            .collect()
    };
    for op in v
        .get("ops")
        .and_then(Value::as_array)
        .ok_or_else(|| bad("no ops"))?
    {
        match op.get("op").and_then(Value::as_str) {
            Some("insert") => {
                for r in revs(op)? {
                    state.insert(r);
                }
            }
            Some("stage") => {
                for r in revs(op)? {
                    state.insert(r.clone());
                    local.pending.push(r);
                }
            }
            Some("drain") => {
                let n = op
                    .get("n")
                    .and_then(Value::as_u64)
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| bad("drain"))?;
                local.pending.drain(..n.min(local.pending.len()));
            }
            Some("skip") => {
                let c = op.get("client").and_then(Value::as_str);
                let s = op.get("seq").and_then(Value::as_u64);
                let (Some(c), Some(s)) = (c, s) else {
                    return Err(bad("skip"));
                };
                local.skipped.insert((ClientId::new(c)?, s));
            }
            Some("mirror_set") => {
                let p = op.get("path").and_then(Value::as_str);
                let r = op.get("rev").and_then(Value::as_str);
                let (Some(p), Some(r)) = (p, r) else {
                    return Err(bad("mirror_set"));
                };
                local
                    .mirrored
                    .insert(LogicalPath::new(p)?, RevId::parse(r)?);
            }
            Some("mirror_del") => {
                let p = op
                    .get("path")
                    .and_then(Value::as_str)
                    .ok_or_else(|| bad("mirror_del"))?;
                local.mirrored.remove(&LogicalPath::new(p)?);
            }
            Some("feed") => {
                let changes = op
                    .get("changes")
                    .and_then(Value::as_array)
                    .ok_or_else(|| bad("feed"))?
                    .iter()
                    .map(Change::from_value)
                    .collect::<Result<Vec<_>>>()?;
                let trimmed = op
                    .get("trimmed")
                    .and_then(Value::as_u64)
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| bad("feed"))?;
                local.feed.replay(changes, trimmed);
            }
            _ => return Err(bad("unknown operation")),
        }
    }
    Ok(true)
}

impl<T: crate::http::Transport, S: StateStore> super::Replica<T, S> {
    /// Write the revisions `ids` (found in the state) as the `revs` of an operation.
    fn revs_json(&self, out: &mut String, name: &str, ids: &[RevId]) -> Result<()> {
        out.push_str(&format!("{{\"op\":\"{name}\",\"revs\":["));
        for (i, id) in ids.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let r = self
                .state
                .get(id)
                .ok_or_else(|| Error::State(format!("revision {id} is not in the state")))?;
            out.push_str(&r.to_value().to_json());
        }
        out.push_str("]}");
        Ok(())
    }

    /// The record describing what changed since the last save.
    fn delta_json(&self, scalars: &str) -> Result<String> {
        let mut out = format!(
            "{{\"v\":{DELTA_FORMAT},\"gen\":{},\"scalars\":{scalars},\"ops\":[",
            self.persist.generation
        );
        for (i, op) in self.persist.ops.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            match op {
                Op::Insert(ids) => self.revs_json(&mut out, "insert", ids)?,
                Op::Stage(ids) => self.revs_json(&mut out, "stage", ids)?,
                Op::Drain(n) => out.push_str(&format!("{{\"op\":\"drain\",\"n\":{n}}}")),
                Op::Skip(c, s) => out.push_str(
                    &Value::object([
                        ("op", Value::from("skip")),
                        ("client", Value::from(c.as_str())),
                        ("seq", Value::from(*s)),
                    ])
                    .to_json(),
                ),
                Op::MirrorSet(p, r) => out.push_str(
                    &Value::object([
                        ("op", Value::from("mirror_set")),
                        ("path", Value::from(p.as_str())),
                        ("rev", Value::from(r.as_str())),
                    ])
                    .to_json(),
                ),
                Op::Feed(changes, trimmed) => out.push_str(
                    &Value::object([
                        ("op", Value::from("feed")),
                        (
                            "changes",
                            Value::Array(changes.iter().map(Change::to_value).collect()),
                        ),
                        ("trimmed", Value::from(*trimmed as u64)),
                    ])
                    .to_json(),
                ),
                Op::MirrorDel(p) => out.push_str(
                    &Value::object([
                        ("op", Value::from("mirror_del")),
                        ("path", Value::from(p.as_str())),
                    ])
                    .to_json(),
                ),
            }
        }
        out.push_str("]}");
        Ok(out)
    }

    /// Save the local state: append what changed, or write it whole when the store keeps no
    /// log, nothing was saved yet, or the log has grown past the blob.
    pub(super) fn save(&mut self) -> Result<()> {
        if self.persist.base_saved && self.persist.incremental && !self.persist.force_full {
            let scalars = self.local.scalars_json();
            if self.persist.ops.is_empty() && self.persist.scalars.as_deref() == Some(&scalars) {
                return Ok(());
            }
            let record = self.delta_json(&scalars)?;
            let budget = self.persist.snapshot_bytes.max(MIN_LOG_BUDGET);
            if self.persist.log_bytes.saturating_add(record.len()) <= budget {
                match self.store.append(record.as_bytes()) {
                    Ok(true) => {
                        self.persist.log_bytes += record.len();
                        self.persist.saved(scalars);
                        return Ok(());
                    }
                    Ok(false) => self.persist.incremental = false,
                    Err(e) => {
                        // A failed append may have left a torn tail: start over from a blob.
                        self.persist.force_full = true;
                        return Err(e);
                    }
                }
            }
        }
        self.save_whole()
    }

    fn save_whole(&mut self) -> Result<()> {
        let generation = self.persist.generation + 1;
        let text = self
            .local
            .to_json(&self.client, &self.opts.prefix, &self.state, generation);
        // Claim the generation first: a store that wrote the blob but reported an error must
        // not see later records tagged with the old one.
        self.persist.generation = generation;
        self.persist.force_full = true;
        self.store.save(text.as_bytes())?;
        self.persist.base_saved = true;
        self.persist.force_full = false;
        self.persist.snapshot_bytes = text.len();
        self.persist.log_bytes = 0;
        let scalars = self.local.scalars_json();
        self.persist.saved(scalars);
        Ok(())
    }
}

#[cfg(test)]
#[path = "persist_suites_test.rs"]
mod tests;
