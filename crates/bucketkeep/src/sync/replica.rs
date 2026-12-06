//! A replica: a local view of the bucket's revisions that reads, writes and syncs.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};

use crate::crypto::sha256;
use crate::encoding::{hex, zlib};
use crate::http::Transport;
use crate::json::{self, Value};
use crate::s3::{GetObject, ListObjectsV2, PutObject, S3Client, UploadOptions};
use crate::{CallOptions, Error, Phase, Result};

use super::changes::{Change, Cursor, Feed, Origin, Tracker, visible_of};
use super::clients::ClientInfo;
use super::conflict::{self, Policy, Resolution};
use super::envelope::{EncryptionKey, Keys};
use super::fold::{Conflict, State, equivalent, winner};
use super::ids::IMPORTED_REV_BASE;
use super::oplog::OpLog;
use super::record::is_hash;
use super::resolver::{ConflictContext, ConflictResolver, Decision, ExtraWrite, Settled};
use super::snapshot::Snapshot;
use super::{
    ChunkParams, ClientId, Commit, Hlc, Kind, LogicalPath, MAX_REVISIONS_PER_COMMIT, RevId,
    Revision, StateStore,
};

/// Layout version this engine writes and reads.
pub const LAYOUT_FORMAT: u64 = 1;
const STATE_FORMAT: u64 = 1;
/// Changes the feed keeps unless [`ReplicaOptions::change_feed_limit`] says otherwise.
pub const DEFAULT_CHANGE_FEED_LIMIT: usize = 10_000;
/// A reused blob older than this is rewritten (half of the shortest GC grace period).
const BLOB_REFRESH_MS: u64 = super::maintenance::MIN_GC_GRACE_MS / 2;
/// The most a read reserves up front for content of a size its record claims.
const MAX_PREALLOC: u64 = 64 * 1024 * 1024;
/// Default [`ReplicaOptions::part_size`]: 8 MiB.
pub const DEFAULT_PART_SIZE: usize = 8 * 1024 * 1024;
/// The first bytes of a document the engine compressed (inside any encryption). No JSON or NDJSON
/// document starts with them, so plain documents are told apart without a flag.
const PACKED: &[u8; 4] = b"BKZ1";
/// The most a compressed document may expand to (a damaged stream could grow without bound).
const MAX_DOC_BYTES: usize = 1 << 30;

/// How a replica behaves.
pub struct ReplicaOptions {
    /// Namespace inside the bucket (`""` for the bucket root).
    pub prefix: String,
    /// How conflicts are settled when no `resolver` is installed.
    pub policy: Policy,
    /// Whether an edit beats a concurrent delete. With a `resolver`, this only decides what a
    /// path shows while a conflict stays open, and whether a decision that agrees with it needs
    /// no write (see [`super::resolver`]).
    pub prefer_edit: bool,
    /// The app's own conflict resolution. When set, a pull asks it about every conflict and
    /// `policy` is not used; `None` settles conflicts by `policy` and `prefer_edit` alone.
    /// Build one with [`Resolvers`](super::Resolvers) and the built-in resolvers in
    /// [`super::resolver`]. A resolver must be deterministic (see that module), and each replica
    /// owns its own: options holding one cannot be cloned.
    pub resolver: Option<Box<dyn ConflictResolver>>,
    /// Content up to this many bytes is stored in the journal record itself.
    pub inline_max: usize,
    /// Chunk sizes for larger content.
    pub chunk_params: ChunkParams,
    /// Documents the engine writes (snapshots, journal entries, logs) larger than this many bytes
    /// go up as a multipart upload in parts of this size, so no single request carries more.
    /// Proxies in front of a bucket often cap request bodies (Cloudflare at 100 MB), and a large
    /// single PUT is also the request most likely to outlast a read timeout. Real S3 needs at
    /// least 5 MiB for every part but the last.
    pub part_size: usize,
    /// Compress snapshots and journal entries (zlib) before they are sealed and written. JSON
    /// state shrinks several times over. Every replica reads compressed and plain documents alike,
    /// whatever this says. Engines before this option existed cannot read compressed ones, so
    /// documents stay plain until every other client's record (see
    /// [`ReplicaOptions::client_info`]) says it reads them; clients that publish no record are not
    /// counted. Off by default.
    pub compress: bool,
    /// Encrypt everything written (journal, snapshots, blobs, logs).
    pub encryption: Option<EncryptionKey>,
    /// Write an operation log under `.bucketkeep/logs/`.
    pub oplog: bool,
    /// Also keep every head as a plain object at its path (not with encryption).
    pub mirror: bool,
    /// Step over a journal entry that is present but permanently unreadable (corrupt JSON, a
    /// failed decryption, the wrong client or sequence number) instead of waiting on it forever.
    /// The entry is recorded as skipped in the local state and reported once in
    /// [`SyncReport::skipped`]; its commit is never applied. A *missing* entry is still waited
    /// for. Off by default: skipping loses that commit's changes.
    pub skip_damaged: bool,
    /// Publish this replica's name, platform and app version for other clients to list
    /// ([`Replica::clients`]). Written to `.bucketkeep/clients/<client>.json` (sealed when
    /// encrypted) on the first sync after open, whenever it changes, and on every push that
    /// pushed something, stamped with the server time. A failed write never fails the sync; the
    /// next push retries it. `None` writes nothing.
    pub client_info: Option<ClientInfo>,
    /// How many changes the persistent change feed ([`Replica::changes_since`]) keeps; the
    /// oldest are dropped past it, and a cursor older than what is kept is refused with
    /// [`Error::CursorExpired`]. `0` keeps nothing.
    pub change_feed_limit: usize,
    /// Where the replica reports progress and what stops it. Both do nothing by default.
    ///
    /// Every operation of the replica that works on the bucket or stages a change reports at
    /// least one [`ProgressEvent`](crate::ProgressEvent) (the methods that only read local state
    /// do no I/O and report nothing):
    /// each file reports per chunk and at its end, and journal entries, commits and snapshots
    /// report as they move. The requests the replica sends are not reported separately (they
    /// would repeat the same bytes); give the [`S3Client`] its own receiver to see those.
    ///
    /// Raising the token stops every operation with [`Error::Cancelled`]: before each request,
    /// between chunks, inside the transport while bytes move and during retry back-off. The
    /// replica also installs it in its S3 client, next to the client's own token: either stops it.
    /// Staged changes and the outbox are left as they were, so the next call carries on.
    pub call: CallOptions,
}

impl std::fmt::Debug for ReplicaOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicaOptions")
            .field("prefix", &self.prefix)
            .field("policy", &self.policy)
            .field("prefer_edit", &self.prefer_edit)
            .field("resolver", &self.resolver.is_some())
            .field("inline_max", &self.inline_max)
            .field("chunk_params", &self.chunk_params)
            .field("part_size", &self.part_size)
            .field("compress", &self.compress)
            .field("encryption", &self.encryption.is_some())
            .field("oplog", &self.oplog)
            .field("mirror", &self.mirror)
            .field("skip_damaged", &self.skip_damaged)
            .field("client_info", &self.client_info)
            .field("change_feed_limit", &self.change_feed_limit)
            .finish()
    }
}

impl Default for ReplicaOptions {
    fn default() -> Self {
        Self {
            prefix: String::new(),
            policy: Policy::LastWriterWins,
            prefer_edit: true,
            resolver: None,
            inline_max: 4096,
            chunk_params: ChunkParams::default(),
            part_size: DEFAULT_PART_SIZE,
            compress: false,
            encryption: None,
            oplog: false,
            mirror: false,
            skip_damaged: false,
            client_info: None,
            change_feed_limit: DEFAULT_CHANGE_FEED_LIMIT,
            call: CallOptions::default(),
        }
    }
}

impl ReplicaOptions {
    /// Builder: report progress to `progress`.
    #[must_use]
    pub fn with_progress(mut self, progress: std::sync::Arc<dyn crate::Progress>) -> Self {
        self.call.progress = progress;
        self
    }

    /// Builder: stop when `cancel` is raised.
    #[must_use]
    pub fn with_cancel(mut self, cancel: crate::CancelToken) -> Self {
        self.call.cancel = cancel;
        self
    }
}

/// Attributes stored with a write.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PutOptions {
    /// Modification time (defaults to the write's clock).
    pub mtime_ms: Option<u64>,
    /// Unix permission bits.
    pub mode: Option<u32>,
    /// App metadata.
    pub meta: Vec<(String, String)>,
}

/// How [`Replica::resolve`] settles a conflict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Choice {
    /// Keep this head's content.
    Keep(RevId),
    /// Replace with new content.
    Write(Vec<u8>),
    /// Keep the last writer at the path and the others as conflict copies.
    KeepBoth,
}

/// A path as it currently shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// Path.
    pub path: LogicalPath,
    /// File, directory or symlink.
    pub kind: Kind,
    /// Size in bytes.
    pub size: u64,
    /// Modification time.
    pub mtime_ms: u64,
    /// Unix permission bits.
    pub mode: Option<u32>,
    /// Symlink target.
    pub target: Option<String>,
    /// App metadata.
    pub meta: Vec<(String, String)>,
    /// The revision showing.
    pub rev: RevId,
    /// Content hash.
    pub content_hash: Option<String>,
    /// Where it was renamed from.
    pub moved_from: Option<LogicalPath>,
    /// Whether the path has an open conflict.
    pub conflicted: bool,
}

/// What a pull, push or sync did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncReport {
    /// Commits read.
    pub pulled: usize,
    /// Commits written.
    pub pushed: usize,
    /// Conflicts settled by the policy or the resolver.
    pub conflicts_resolved: usize,
    /// Conflicts left for the app.
    pub conflicts_open: usize,
    /// What the installed resolver decided in this pull, once per conflict (a conflict it
    /// settled without writing is not reported again while its heads stay the same). Empty
    /// without a resolver and for [`Decision::Defer`].
    pub settled: Vec<Settled>,
    /// Clients whose clocks are more than a day ahead of the server (not followed).
    pub skewed: Vec<ClientId>,
    /// `(client, seq)` journal entries that were missing or unreadable (retried next pull).
    pub gaps: Vec<(ClientId, u64)>,
    /// `(client, seq)` journal entries that were present but unreadable and were stepped over
    /// (only with [`ReplicaOptions::skip_damaged`]). Each is reported once, by the pull that
    /// skipped it.
    pub skipped: Vec<(ClientId, u64)>,
    /// Every path whose visible state this pull changed (remote commits, snapshot adoption and
    /// the settlement of conflicts), ordered by clock, then client, revision and path. A path
    /// appears once, however many revisions touched it. A path that ends up showing what it
    /// showed before is not listed. The same changes are appended to the persistent feed
    /// ([`Replica::changes_since`]).
    pub changes: Vec<Change>,
}

/// What reading one journal entry found.
enum Journal {
    /// No such object.
    Missing,
    /// The object exists but cannot be opened or is not UTF-8.
    Damaged,
    /// The decrypted text.
    Body(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Outbox {
    pub(super) seq: u64,
    pub(super) body: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Local {
    pub(super) hlc: Hlc,
    pub(super) next_seq: u64,
    pub(super) next_rev: u64,
    pub(super) cursors: BTreeMap<ClientId, u64>,
    pub(super) pending: Vec<Revision>,
    pub(super) outbox: Option<Outbox>,
    pub(super) conditional: Option<bool>,
    pub(super) adopted: bool,
    pub(super) mirrored: BTreeMap<LogicalPath, RevId>,
    /// The namespace this state belongs to (`None` for state saved before ids existed).
    namespace: Option<String>,
    /// The endpoint and bucket the state last ran against (`None` for older state).
    origin: Option<String>,
    /// The prefix the state was saved for, when it differs from the one now opened (not saved).
    rehomed_from: Option<String>,
    /// Journal entries stepped over because they were unreadable (see
    /// [`ReplicaOptions::skip_damaged`]).
    pub(super) skipped: BTreeSet<(ClientId, u64)>,
    /// The persistent change feed (see [`super::changes`]).
    pub(super) feed: Feed,
}

impl Default for Local {
    fn default() -> Self {
        Self {
            hlc: Hlc::ZERO,
            next_seq: 1,
            next_rev: 1,
            cursors: BTreeMap::new(),
            pending: Vec::new(),
            outbox: None,
            conditional: None,
            adopted: false,
            mirrored: BTreeMap::new(),
            namespace: None,
            origin: None,
            rehomed_from: None,
            skipped: BTreeSet::new(),
            feed: Feed::default(),
        }
    }
}

/// A replica of one namespace in one bucket.
pub struct Replica<T: Transport, S: StateStore> {
    pub(super) s3: S3Client<T>,
    pub(super) store: S,
    pub(super) opts: ReplicaOptions,
    pub(super) client: ClientId,
    pub(super) root: String,
    pub(super) local: Local,
    pub(super) state: State,
    pub(super) keys: Option<Keys>,
    pub(super) log: Option<OpLog>,
    pub(super) session: String,
    pub(super) log_seq: u64,
    /// How the local state reaches the store (whole, or as appended changes).
    pub(super) persist: super::persist::Persist,
    /// Set while [`Replica::batch`] runs: staging then defers its save and marker.
    pub(super) batch: Option<super::batch::BatchState>,
    /// The client info last written to the bucket by this session.
    pub(super) client_written: Option<ClientInfo>,
    /// Whether every other client's record said it reads compressed documents, the last time
    /// they were checked ([`Replica::check_packing`]).
    pub(super) peers_read_packed: bool,
    /// The batch of revisions being folded, while one is (see [`Replica::begin_batch`]).
    tracker: Option<Tracker>,
    /// Conflicts the resolver settled, by the heads it settled. A conflict settled without a
    /// write stays a fork in the fold, and this is what keeps it from being decided and
    /// reported again. Kept in memory: after a restart it is decided once more.
    settled_heads: BTreeMap<LogicalPath, Vec<RevId>>,
    /// The cancel token the S3 client came with; the client runs on this or the replica's.
    pub(super) client_cancel: crate::CancelToken,
    /// Bytes of content, journal entries and snapshots moved so far, for the totals progress
    /// events report at the end of an operation.
    pub(super) moved: u64,
}

impl<T: Transport, S: StateStore> std::fmt::Debug for Replica<T, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Replica")
            .field("client", &self.client)
            .field("root", &self.root)
            .field("revisions", &self.state.len())
            .finish_non_exhaustive()
    }
}

fn sha_hex(data: &[u8]) -> String {
    hex::encode(&sha256(data))
}

fn validate_prefix(prefix: &str) -> Result<()> {
    if prefix.is_empty() {
        return Ok(());
    }
    LogicalPath::new(prefix).map(|_| ())
}

fn get_u64(v: &Value, k: &str) -> Result<u64> {
    v.get(k)
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::State(format!("state field `{k}` is missing")))
}

impl Local {
    /// The whole local state as JSON. The revisions are written one at a time, never as a
    /// second in-memory tree of the whole folded state.
    pub(super) fn to_json(
        &self,
        client: &ClientId,
        prefix: &str,
        state: &State,
        generation: u64,
    ) -> String {
        let mut pairs = vec![
            ("v", Value::from(STATE_FORMAT)),
            ("client", Value::from(client.as_str())),
            ("prefix", Value::from(prefix)),
            ("gen", Value::from(generation)),
        ];
        pairs.extend(self.scalar_pairs());
        pairs.push((
            "pending",
            Value::Array(self.pending.iter().map(Revision::to_value).collect()),
        ));
        pairs.push((
            "mirrored",
            Value::object(
                self.mirrored
                    .iter()
                    .map(|(p, r)| (p.to_string(), Value::from(r.as_str()))),
            ),
        ));
        pairs.push((
            "skipped",
            Value::Array(
                self.skipped
                    .iter()
                    .map(|(c, s)| Value::Array(vec![Value::from(c.as_str()), Value::from(*s)]))
                    .collect(),
            ),
        ));
        pairs.push(("feed", self.feed.to_value()));
        let mut out = Value::object(pairs).to_json();
        out.pop(); // the closing brace
        out.push_str(",\"revisions\":[");
        for (i, r) in state.revisions().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&r.to_value().to_json());
        }
        out.push_str("]}");
        out
    }

    /// Rebuild the local state from [`Local::to_json`]'s document (older ones have no `gen`).
    pub(super) fn from_value(
        v: &Value,
        client: &ClientId,
        prefix: &str,
    ) -> Result<(Self, State, u64)> {
        if v.get("v").and_then(Value::as_u64) != Some(STATE_FORMAT) {
            return Err(Error::State("unsupported state format".into()));
        }
        let saved_prefix = v.get("prefix").and_then(Value::as_str);
        // A state with a namespace id may be re-homed to another prefix (the id is checked
        // against the bucket on open); one without cannot be told apart from a stranger's.
        let has_namespace = v.get("namespace").and_then(Value::as_str).is_some();
        let rehomed_from = match saved_prefix {
            Some(p) if p == prefix => None,
            Some(p) if has_namespace => Some(p.to_string()),
            _ => {
                return Err(Error::State(
                    "the state belongs to another client or namespace".into(),
                ));
            }
        };
        if v.get("client").and_then(Value::as_str) != Some(client.as_str()) {
            return Err(Error::State(
                "the state belongs to another client or namespace".into(),
            ));
        }
        let revs = |k: &str| -> Result<&[Value]> {
            v.get(k)
                .and_then(Value::as_array)
                .ok_or_else(|| Error::State(format!("state field `{k}` is missing")))
        };
        let mut state = State::default();
        for r in revs("revisions")? {
            state.insert(Revision::from_value(r)?);
        }
        let mut skipped = BTreeSet::new();
        for e in v.get("skipped").and_then(Value::as_array).unwrap_or(&[]) {
            let bad = || Error::State("bad skipped entry".into());
            let pair = e.as_array().ok_or_else(bad)?;
            let (Some(c), Some(s)) = (
                pair.first().and_then(Value::as_str),
                pair.get(1).and_then(Value::as_u64),
            ) else {
                return Err(bad());
            };
            skipped.insert((ClientId::new(c)?, s));
        }
        let mut local = Self {
            pending: revs("pending")?
                .iter()
                .map(Revision::from_value)
                .collect::<Result<_>>()?,
            mirrored: v
                .get("mirrored")
                .and_then(Value::as_object)
                .unwrap_or(&[])
                .iter()
                .map(|(p, r)| {
                    let rev = r
                        .as_str()
                        .ok_or_else(|| Error::State("bad mirror entry".into()))?;
                    Ok((LogicalPath::new(p)?, RevId::parse(rev)?))
                })
                .collect::<Result<_>>()?,
            skipped,
            rehomed_from,
            feed: Feed::from_value(v.get("feed"))?,
            ..Self::default()
        };
        local.set_scalars(v)?;
        let generation = v.get("gen").and_then(Value::as_u64).unwrap_or(0);
        Ok((local, state, generation))
    }

    /// The small fields every saved record carries whole: clock, counters, cursors, outbox and
    /// flags (the large collections are saved whole or as changes).
    pub(super) fn scalar_pairs(&self) -> Vec<(&'static str, Value)> {
        vec![
            (
                "namespace",
                self.namespace.as_deref().map_or(Value::Null, Value::from),
            ),
            (
                "origin",
                self.origin.as_deref().map_or(Value::Null, Value::from),
            ),
            ("hlc", Value::from(self.hlc.encode())),
            ("next_seq", Value::from(self.next_seq)),
            ("next_rev", Value::from(self.next_rev)),
            (
                "cursors",
                Value::object(
                    self.cursors
                        .iter()
                        .map(|(c, s)| (c.to_string(), Value::from(*s))),
                ),
            ),
            (
                "outbox",
                self.outbox.as_ref().map_or(Value::Null, |o| {
                    Value::object([
                        ("seq", Value::from(o.seq)),
                        ("body", Value::from(o.body.as_str())),
                    ])
                }),
            ),
            (
                "conditional",
                self.conditional.map_or(Value::Null, Value::from),
            ),
            ("adopted", Value::from(self.adopted)),
            ("feed_id", Value::from(self.feed.id())),
        ]
    }

    /// Set the fields [`Local::scalar_pairs`] writes from `v`.
    pub(super) fn set_scalars(&mut self, v: &Value) -> Result<()> {
        let mut cursors = BTreeMap::new();
        for (c, s) in v.get("cursors").and_then(Value::as_object).unwrap_or(&[]) {
            let seq = s
                .as_u64()
                .ok_or_else(|| Error::State("bad cursor".into()))?;
            cursors.insert(ClientId::new(c)?, seq);
        }
        self.outbox = match v.get("outbox") {
            None | Some(Value::Null) => None,
            Some(o) => Some(Outbox {
                seq: get_u64(o, "seq")?,
                body: o
                    .get("body")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::State("bad outbox".into()))?
                    .to_string(),
            }),
        };
        self.namespace = v
            .get("namespace")
            .and_then(Value::as_str)
            .map(str::to_string);
        self.origin = v.get("origin").and_then(Value::as_str).map(str::to_string);
        self.hlc = Hlc::decode(v.get("hlc").and_then(Value::as_str).unwrap_or(""))?;
        self.next_seq = get_u64(v, "next_seq")?;
        self.next_rev = get_u64(v, "next_rev")?;
        self.cursors = cursors;
        self.conditional = v.get("conditional").and_then(Value::as_bool);
        self.adopted = v.get("adopted").and_then(Value::as_bool).unwrap_or(false);
        self.feed
            .set_id(v.get("feed_id").and_then(Value::as_str).unwrap_or_default());
        Ok(())
    }
}

fn parse_format(body: &[u8]) -> Result<Value> {
    std::str::from_utf8(body)
        .ok()
        .and_then(|t| json::parse(t).ok())
        .ok_or_else(|| Error::Unsupported("format.json is unreadable".into()))
}

fn namespace_id_of(doc: &Value) -> Option<String> {
    doc.get("namespace_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

const KEY_CHECK: &[u8] = b"bucketkeep key check";

fn format_doc(keys: Option<&Keys>, key: &str, namespace_id: &str) -> Result<String> {
    let mut pairs = vec![
        ("format", Value::from(LAYOUT_FORMAT)),
        ("engine", Value::from("bucketkeep")),
        ("namespace_id", Value::from(namespace_id)),
        ("encrypted", Value::from(keys.is_some())),
    ];
    if let Some(k) = keys {
        let check = k.seal(key, "key-check", KEY_CHECK)?;
        pairs.push((
            "key_check",
            Value::from(crate::encoding::base64::encode(&check)),
        ));
    }
    Ok(Value::object(pairs).to_json())
}

pub(super) fn seq_of(key: &str) -> Option<u64> {
    let name = key.rsplit('/').next()?.strip_suffix(".json")?;
    if name.len() == 16 && name.bytes().all(|b| b.is_ascii_digit()) {
        name.parse().ok()
    } else {
        None
    }
}

impl<T: Transport, S: StateStore> Replica<T, S> {
    /// Open a replica: load local state, check the bucket layout, probe store capabilities.
    pub fn open(mut s3: S3Client<T>, opts: ReplicaOptions, mut store: S) -> Result<Self> {
        opts.call.cancel.check()?;
        opts.call.report("open", "", Phase::Request, 0, None);
        let client_cancel = s3.call_options().cancel.clone();
        s3.set_cancel(client_cancel.or(&opts.call.cancel));
        validate_prefix(&opts.prefix)?;
        if opts.mirror && opts.encryption.is_some() {
            return Err(Error::invalid(
                "options",
                "mirror mode would store plaintext; it cannot be combined with encryption",
            ));
        }
        let client = ClientId::new(s3.config().client_id())?;
        let root = if opts.prefix.is_empty() {
            ".bucketkeep/".to_string()
        } else {
            format!("{}/.bucketkeep/", opts.prefix)
        };
        let (local, state, persist) = super::persist::restore(&mut store, &client, &opts.prefix)?;
        let keys = opts.encryption.as_ref().map(Keys::derive);
        let log = opts.oplog.then(|| {
            let log = OpLog::new();
            log.set_skip_prefix(&format!("{root}logs/"));
            let sink = log.clone();
            s3.set_observer(Some(Box::new(move |e| sink.record_s3(e))));
            log
        });
        let session = Hlc {
            physical_ms: s3.clock().now_ms(),
            logical: 0,
        }
        .encode();
        let mut r = Self {
            s3,
            store,
            opts,
            client,
            root,
            local,
            state,
            keys,
            log,
            session,
            log_seq: 0,
            persist,
            batch: None,
            client_written: None,
            peers_read_packed: false,
            tracker: None,
            settled_heads: BTreeMap::new(),
            client_cancel,
            moved: 0,
        };
        let found = r.check_format()?;
        r.bind_namespace(found)?;
        let origin = format!("{}\n{}", r.s3.config().endpoint(), r.s3.config().bucket());
        if r.local.origin.as_deref().is_some_and(|o| o != origin) {
            // Another store may not honour conditional writes: probe it again.
            r.local.conditional = None;
        }
        r.local.origin = Some(origin);
        if r.local.conditional.is_none() {
            r.local.conditional = Some(r.probe_conditional()?);
        }
        if !r.local.adopted {
            // Continue our own journal before writing anything: a replica whose state was lost
            // must not reuse sequence numbers or revision ids.
            let own = r.client.clone();
            let mut snap = None;
            let owned = r.begin_batch();
            let adopted = r.pull_client_or_snapshot(&own, &mut SyncReport::default(), &mut snap);
            r.end_batch(owned, Origin::Remote);
            adopted?;
            r.local.adopted = true;
        }
        r.local.feed.ensure_id(|| {
            let seed = format!(
                "bucketkeep feed\n{}\n{}\n{}",
                r.client,
                r.local.namespace.as_deref().unwrap_or_default(),
                r.s3.clock().now_ms()
            );
            sha_hex(seed.as_bytes())[..16].to_string()
        });
        r.save()?;
        r.say("open", "", Phase::Request, 0, Some(0));
        Ok(r)
    }

    /// This replica's client id.
    pub fn client_id(&self) -> &ClientId {
        &self.client
    }

    /// The id of the namespace this replica belongs to: it lives in `format.json`, survives
    /// copying the namespace to another prefix or bucket, and is what local state is bound to.
    pub fn namespace_id(&self) -> &str {
        self.local.namespace.as_deref().unwrap_or_default()
    }

    /// The options.
    pub fn options(&self) -> &ReplicaOptions {
        &self.opts
    }

    /// The S3 client.
    pub fn s3(&mut self) -> &mut S3Client<T> {
        &mut self.s3
    }

    /// The folded state.
    pub fn state(&self) -> &State {
        &self.state
    }

    pub(crate) fn key(&self, rest: &str) -> String {
        format!("{}{rest}", self.root)
    }

    fn journal_key(&self, client: &ClientId, seq: u64) -> String {
        self.key(&format!("journal/{client}/{seq:016}.json"))
    }

    pub(super) fn blob_key(&self, hash: &str) -> String {
        self.key(&format!("blobs/{}/{hash}", &hash[..2]))
    }

    pub(super) fn conditional(&self) -> bool {
        self.local.conditional.unwrap_or(false)
    }

    /// Content id: SHA-256, or a keyed hash when encrypted.
    /// Hashes content the way this replica names it; [`crate::fs::scan`] and any other local
    /// scanner must use it so local and remote hashes compare.
    pub fn content_hasher(&self) -> super::ContentHasher {
        match &self.keys {
            Some(k) => super::ContentHasher::keyed(k.content_hasher()),
            None => super::ContentHasher::plain(),
        }
    }

    pub(super) fn content_id(&self, data: &[u8]) -> String {
        match &self.keys {
            Some(k) => k.content_id(data),
            None => sha_hex(data),
        }
    }

    /// The bytes to store at `key` for `plaintext` (sealed when encrypted).
    pub(super) fn seal_body(&self, key: &str, plaintext: &[u8]) -> Result<Vec<u8>> {
        match &self.keys {
            Some(k) => k.seal(key, &k.write_id(plaintext), plaintext),
            None => Ok(plaintext.to_vec()),
        }
    }

    /// The plaintext of bytes read from `key`.
    pub(super) fn open_body(&self, key: &str, data: Vec<u8>) -> Result<Vec<u8>> {
        match &self.keys {
            Some(k) => k.open(key, &data),
            None => Ok(data),
        }
    }

    /// The text of a document read from `key`: opened, then decompressed if it was written
    /// compressed. Never for blobs, whose bytes are the user's and may start with anything.
    pub(super) fn open_doc(&self, key: &str, data: Vec<u8>) -> Result<Vec<u8>> {
        let plain = self.open_body(key, data)?;
        match plain.strip_prefix(PACKED.as_slice()) {
            Some(stream) => zlib::decompress(stream, MAX_DOC_BYTES),
            None => Ok(plain),
        }
    }

    /// A document as it is written: compressed when [`ReplicaOptions::compress`] is on and every
    /// other client reads compressed documents ([`Replica::check_packing`]).
    pub(super) fn pack_doc(&self, plain: &[u8]) -> Vec<u8> {
        if !(self.opts.compress && self.peers_read_packed) {
            return plain.to_vec();
        }
        let mut out = PACKED.to_vec();
        out.extend_from_slice(&zlib::compress(plain));
        out
    }

    /// Read and open the document at `key`; `None` if it does not exist.
    pub(super) fn get_body(&mut self, key: &str) -> Result<Option<Vec<u8>>> {
        match self.s3.get_object(GetObject::new(key)) {
            Ok(o) => {
                self.moved += o.body.len() as u64;
                self.open_doc(key, o.body).map(Some)
            }
            Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Seal and write the document `key` as it is (never compressed: logs and markers are read
    /// by tools that expect plain text).
    pub(super) fn put_body(
        &mut self,
        key: &str,
        plaintext: &[u8],
        content_type: &str,
    ) -> Result<()> {
        let sealed = self.seal_body(key, plaintext)?;
        self.write_doc(key, &sealed, content_type, None)?;
        self.moved += plaintext.len() as u64;
        Ok(())
    }

    /// Compress (when on), seal and write the document `key`.
    pub(super) fn put_packed(
        &mut self,
        key: &str,
        plaintext: &[u8],
        content_type: &str,
    ) -> Result<()> {
        let sealed = self.seal_body(key, &self.pack_doc(plaintext))?;
        self.write_doc(key, &sealed, content_type, None)?;
        self.moved += plaintext.len() as u64;
        Ok(())
    }

    /// Write already sealed bytes at `key`: one PUT up to [`ReplicaOptions::part_size`],
    /// a multipart upload in parts of that size above it.
    fn write_doc(
        &mut self,
        key: &str,
        sealed: &[u8],
        content_type: &str,
        if_none_match: Option<&str>,
    ) -> Result<()> {
        let opts = UploadOptions {
            part_size: self.opts.part_size,
            content_type: Some(content_type.into()),
            metadata: Vec::new(),
            if_none_match: if_none_match.map(str::to_string),
        };
        self.s3.upload(key, sealed, &opts).map(|_| ())
    }

    pub(super) fn log_engine(&self, op: &str, path: &str) {
        if let Some(log) = &self.log {
            log.record_engine(self.now_ms(), op, path);
        }
    }

    /// Check `format.json` (creating it in a new namespace) and return the namespace id.
    fn check_format(&mut self) -> Result<Option<String>> {
        let key = self.key("format.json");
        let (body, etag) = match self.s3.get_object(GetObject::new(key.as_str())) {
            Ok(out) => (out.body, Some(out.etag)),
            Err(Error::NotFound(_)) if self.local.namespace.is_some() => {
                // Never start a new namespace for state that belongs to an existing one.
                return Err(Error::State(format!(
                    "there is no namespace at `{}` for the local state to continue",
                    self.opts.prefix
                )));
            }
            Err(Error::NotFound(_)) => {
                let id = self.new_namespace_id();
                let doc = format_doc(self.keys.as_ref(), &key, &id)?;
                let mut put = PutObject::new(key.as_str(), doc.into_bytes());
                put.if_none_match = Some("*".into());
                put.content_type = Some("application/json".into());
                match self.s3.put_object(put) {
                    Ok(_) => return Ok(Some(id)),
                    // Someone else created it first: check theirs.
                    Err(Error::Precondition) => {
                        let out = self.s3.get_object(GetObject::new(key.as_str()))?;
                        (out.body, Some(out.etag))
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        };
        let doc = parse_format(&body)?;
        match doc.get("format").and_then(Value::as_u64) {
            Some(LAYOUT_FORMAT) => self.check_key(&doc, &key)?,
            Some(n) => {
                return Err(Error::Unsupported(format!(
                    "bucket layout {n} is newer than this engine ({LAYOUT_FORMAT})"
                )));
            }
            None => return Err(Error::Unsupported("format.json has no format".into())),
        }
        match namespace_id_of(&doc) {
            Some(id) => Ok(Some(id)),
            None => self.assign_namespace_id(&key, &doc, etag),
        }
    }

    /// A namespace created before ids existed gets one on first open: the `format.json` it
    /// has is rewritten with `If-Match` on the ETag just read, so of several replicas opening
    /// it at once one write lands and the rest adopt the winner's id (read back below). If the
    /// store refuses the write (read-only credentials) the replica still opens, without an id.
    fn assign_namespace_id(
        &mut self,
        key: &str,
        doc: &Value,
        etag: Option<String>,
    ) -> Result<Option<String>> {
        let mine = self.new_namespace_id();
        let mut pairs: Vec<(String, Value)> = doc.as_object().unwrap_or_default().to_vec();
        pairs.push(("namespace_id".into(), Value::from(mine.as_str())));
        let mut put = PutObject::new(key, Value::object(pairs).to_json().into_bytes());
        put.if_match = etag.filter(|e| !e.is_empty());
        put.content_type = Some("application/json".into());
        match self.s3.put_object(put) {
            Ok(_) | Err(Error::Precondition) => {}
            Err(Error::Service(_)) => return Ok(None),
            Err(e) => return Err(e),
        }
        let out = self.s3.get_object(GetObject::new(key))?;
        // Whatever is there now is the id; never one that was not written.
        Ok(namespace_id_of(&parse_format(&out.body)?))
    }

    /// An id unique to this creation: no randomness is available everywhere the library runs,
    /// so it hashes who is creating what and when.
    fn new_namespace_id(&self) -> String {
        let seed = format!(
            "bucketkeep namespace\n{}\n{}\n{}\n{}\n{}",
            self.s3.config().endpoint(),
            self.s3.config().bucket(),
            self.opts.prefix,
            self.client,
            self.s3.clock().now_ms(),
        );
        sha_hex(seed.as_bytes())[..32].to_string()
    }

    /// Tie the local state to the namespace found in the bucket: adopt it when the state has
    /// none yet, refuse a different one, and check a re-homed namespace has not fallen behind.
    fn bind_namespace(&mut self, found: Option<String>) -> Result<()> {
        match (self.local.namespace.clone(), found) {
            (Some(expected), Some(found)) if expected != found => {
                return Err(Error::NamespaceMismatch { expected, found });
            }
            (Some(_), Some(_)) | (None, None) => {}
            (None, Some(found)) => self.local.namespace = Some(found),
            (Some(_), None) if self.local.rehomed_from.is_some() => {
                return Err(Error::State(
                    "the namespace has no id yet, so the local state cannot be matched to it"
                        .into(),
                ));
            }
            (Some(_), None) => {}
        }
        if let Some(from) = self.local.rehomed_from.take() {
            self.check_not_behind(&from)?;
            // The saved blob still names the old prefix: rewrite it whole.
            self.persist.force_full = true;
        }
        Ok(())
    }

    /// After re-homing, every journal the local cursors point at must exist here (or be
    /// covered by a snapshot): otherwise the copy is older than what this replica has seen and
    /// would hand out sequence numbers that were already used.
    fn check_not_behind(&mut self, from: &str) -> Result<()> {
        let cursors: Vec<(ClientId, u64)> = self
            .local
            .cursors
            .iter()
            .filter(|(_, s)| **s > 0)
            .map(|(c, s)| (c.clone(), *s))
            .collect();
        let mut snap = None;
        for (c, seq) in cursors {
            let key = self.journal_key(&c, seq);
            if !self.s3.list_all(&key, None)?.is_empty() {
                continue;
            }
            let snapshot = match &snap {
                Some(s) => s,
                None => snap.insert(self.newest_snapshot()?),
            };
            let covered = snapshot
                .as_ref()
                .is_some_and(|s| s.cursors.get(&c).copied().unwrap_or(0) >= seq);
            if !covered {
                return Err(Error::State(format!(
                    "the namespace at `{}` is behind the local state saved for `{from}`: \
                     the journal of `{c}` ends before entry {seq}",
                    self.opts.prefix
                )));
            }
        }
        Ok(())
    }

    fn check_key(&self, doc: &Value, key: &str) -> Result<()> {
        let encrypted = doc
            .get("encrypted")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        match (&self.keys, encrypted) {
            (None, false) => Ok(()),
            (None, true) => Err(Error::Unsupported(
                "the bucket is encrypted; an encryption key is required".into(),
            )),
            (Some(_), false) => Err(Error::Unsupported(
                "the bucket is not encrypted; open it without a key".into(),
            )),
            (Some(k), true) => {
                let check = doc
                    .get("key_check")
                    .and_then(Value::as_str)
                    .and_then(|c| crate::encoding::base64::decode(c).ok())
                    .ok_or_else(|| Error::Unsupported("format.json has no key check".into()))?;
                match k.open(key, &check) {
                    Ok(pt) if pt == KEY_CHECK => Ok(()),
                    _ => Err(Error::Crypto("wrong encryption key")),
                }
            }
        }
    }

    /// Whether the store honours `If-None-Match: *` (a second conditional create must fail).
    fn probe_conditional(&mut self) -> Result<bool> {
        let key = self.key(&format!("probe/{}", self.client));
        for _ in 0..2 {
            let mut put = PutObject::new(key.as_str(), b"probe".to_vec());
            put.if_none_match = Some("*".into());
            match self.s3.put_object(put) {
                Ok(_) => {}
                Err(Error::Precondition) => return Ok(true),
                Err(e) => return Err(e),
            }
        }
        Ok(false)
    }

    /// The time new revisions carry: the server's clock (kept current with the local clock's
    /// elapsed time) once a response has shown it, so a local clock that runs fast or slow
    /// cannot decide last-writer-wins; the local clock until then.
    pub(super) fn now_ms(&self) -> u64 {
        self.s3
            .server_time_ms()
            .unwrap_or_else(|| self.s3.clock().now_ms())
    }

    fn next_rev(&mut self) -> (RevId, Hlc) {
        self.local.hlc = self.local.hlc.tick(self.now_ms());
        let id = RevId::new(self.local.hlc, &self.client, self.local.next_rev);
        self.local.next_rev += 1;
        (id, self.local.hlc)
    }

    fn head_ids(&self, path: &LogicalPath) -> Vec<RevId> {
        self.state
            .heads(path)
            .iter()
            .map(|r| r.rev.clone())
            .collect()
    }

    /// A new revision at `path` carrying `template`'s content and attributes.
    fn derive(&mut self, path: &LogicalPath, template: &Revision, parents: Vec<RevId>) -> Revision {
        let (rev, hlc) = self.next_rev();
        Revision {
            rev,
            path: path.clone(),
            parents,
            kind: template.kind,
            size: template.size,
            chunks: template.chunks.clone(),
            inline: template.inline.clone(),
            content_hash: template.content_hash.clone(),
            mtime_ms: template.mtime_ms,
            mode: template.mode,
            target: template.target.clone(),
            meta: template.meta.clone(),
            moved_from: None,
            client: self.client.clone(),
            hlc,
        }
    }

    fn blank(&mut self, path: &LogicalPath, kind: Kind, opts: &PutOptions) -> Revision {
        let (rev, hlc) = self.next_rev();
        Revision {
            rev,
            path: path.clone(),
            parents: self.head_ids(path),
            kind,
            size: 0,
            chunks: Vec::new(),
            inline: None,
            content_hash: None,
            mtime_ms: opts.mtime_ms.unwrap_or(hlc.physical_ms),
            mode: opts.mode,
            target: None,
            meta: opts.meta.clone(),
            moved_from: None,
            client: self.client.clone(),
            hlc,
        }
    }

    /// Where a replica lists the chunks its unpushed revisions reference, so garbage
    /// collection keeps them however long the push takes.
    pub(super) fn staged_key(&self, client: &ClientId) -> String {
        self.key(&format!("staged/{client}.json"))
    }

    /// Chunks referenced by revisions that are staged or waiting in the outbox.
    fn staged_chunks(&self) -> BTreeSet<String> {
        let mut chunks: BTreeSet<String> = self
            .local
            .pending
            .iter()
            .flat_map(|r| r.chunks.iter().cloned())
            .collect();
        if let Some(c) = self
            .local
            .outbox
            .as_ref()
            .and_then(|ob| Commit::from_json(&ob.body).ok())
        {
            chunks.extend(c.revisions.into_iter().flat_map(|r| r.chunks));
        }
        chunks
    }

    /// List the chunks of every unpushed revision, and of `extra`, in the staged marker.
    pub(super) fn write_staged_marker(&mut self, extra: &[Revision]) -> Result<()> {
        let mut chunks = self.staged_chunks();
        chunks.extend(extra.iter().flat_map(|r| r.chunks.iter().cloned()));
        let doc = Value::object([
            ("v", Value::from(1u64)),
            ("client", Value::from(self.client.as_str())),
            (
                "chunks",
                Value::Array(chunks.into_iter().map(Value::from).collect()),
            ),
        ]);
        let key = self.staged_key(&self.client.clone());
        self.put_body(&key, doc.to_json().as_bytes(), "application/json")
    }

    /// Fold `revisions` into the state and queue them for the next push, saving once.
    ///
    /// The revisions may carry any client and clock; the engine does not check that they are
    /// this replica's own. That keeps it usable by anything that builds revisions itself (a
    /// history import, say) without a save per revision. Inside [`Replica::batch`] the save
    /// and the staged marker wait for the end of the batch.
    pub(super) fn stage(&mut self, revisions: Vec<Revision>) -> Result<()> {
        let chunked = revisions.iter().any(|r| !r.chunks.is_empty());
        if let Some(b) = &mut self.batch {
            b.chunks_dirty |= chunked;
        } else if chunked {
            self.write_staged_marker(&revisions)?;
        }
        let owned = self.begin_batch();
        let mut ids = Vec::with_capacity(revisions.len());
        for r in revisions {
            ids.push(r.rev.clone());
            self.track(&r);
            self.state.insert(r.clone());
            self.local.pending.push(r);
        }
        self.persist.note_stage(ids);
        self.end_batch(owned, Origin::Local);
        // Inside a batch, the batch saves once at its end; inside a pull, the pull saves once
        // its changes have reached the feed, so a saved state never holds folded revisions
        // whose changes are missing from the feed.
        if owned && self.batch.is_none() {
            self.save()
        } else {
            Ok(())
        }
    }

    /// Fold a pulled commit into the state.
    fn fold_commit(&mut self, commit: &Commit) {
        for r in &commit.revisions {
            self.fold(r.clone());
        }
    }

    fn upload_blob(&mut self, hash: &str, data: &[u8]) -> Result<()> {
        let key = self.blob_key(hash);
        let mut refresh = false;
        if let Some(head) = self.s3.head_object(&key)? {
            // A blob found in place may be unreferenced and close to garbage collection; rewrite
            // an old one so its age restarts before a commit references it again.
            let age = head
                .last_modified
                .map_or(u64::MAX, |t| self.now_ms().saturating_sub(t.as_ms()));
            if age < BLOB_REFRESH_MS {
                return Ok(());
            }
            refresh = true;
        }
        let mut put = PutObject::new(key.as_str(), self.seal_body(&key, data)?);
        if self.conditional() && !refresh {
            put.if_none_match = Some("*".into());
        }
        match self.s3.put_object(put) {
            Ok(_) | Err(Error::Precondition) => {
                self.moved += data.len() as u64;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Store content (inline or as blobs) on `r`.
    pub(super) fn attach_content(&mut self, r: &mut Revision, data: &[u8]) -> Result<()> {
        let path = r.path.clone();
        self.attach_stream("put", &path, r, &mut &data[..], data.len() as u64)
    }

    /// Store the next `len` bytes of `reader` (inline or as blobs) on `r`, reading a chunk at a
    /// time so memory stays bounded by the chunk size, and reporting each chunk as `op` on `path`.
    fn attach_stream(
        &mut self,
        op: &'static str,
        path: &LogicalPath,
        r: &mut Revision,
        reader: &mut dyn Read,
        len: u64,
    ) -> Result<()> {
        let name = path.as_str();
        r.size = len;
        self.say(op, name, Phase::Upload, 0, Some(len));
        let mut whole = self.content_hasher();
        if len <= self.opts.inline_max as u64 {
            let mut data = Vec::new();
            Read::take(&mut *reader, len)
                .read_to_end(&mut data)
                .map_err(|e| Error::Io(format!("reading content: {e}")))?;
            if data.len() as u64 != len {
                return Err(Error::invalid(
                    "reader",
                    "ended before the length it was given",
                ));
            }
            whole.update(&data);
            r.content_hash = Some(whole.finish());
            r.inline = Some(data);
            self.say(op, name, Phase::Upload, len, Some(len));
            return Ok(());
        }
        let mut chunks = Vec::new();
        let mut done = 0u64;
        super::chunker::for_each_chunk(reader, len, self.opts.chunk_params, |chunk| {
            self.cancel_check()?;
            whole.update(chunk);
            let hash = self.content_id(chunk);
            self.upload_blob(&hash, chunk)?;
            chunks.push(hash);
            done += chunk.len() as u64;
            self.say(op, name, Phase::Upload, done, Some(len));
            Ok(())
        })?;
        r.chunks = chunks;
        r.content_hash = Some(whole.finish());
        Ok(())
    }

    /// The content of `r`, read as `op`.
    pub(super) fn content_of_as(&mut self, op: &'static str, r: &Revision) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(usize::try_from(r.size.min(MAX_PREALLOC)).unwrap_or(0));
        self.content_to(op, r, &mut out)?;
        Ok(out)
    }

    /// Write the content of `r` to `out` one chunk at a time, each chunk checked against its
    /// hash before it is written, and report each chunk as `op`. Returns the bytes written.
    ///
    /// The content as a whole is checked at the end (its length and hash), after the chunks were
    /// written: a failure then means `out` holds content that must be discarded.
    pub(super) fn content_to(
        &mut self,
        op: &'static str,
        r: &Revision,
        out: &mut dyn Write,
    ) -> Result<u64> {
        self.cancel_check()?;
        let path = r.path.to_string();
        let total = r.size;
        self.say(op, &path, Phase::Download, 0, Some(total));
        let mut whole = self.content_hasher();
        let mut done = 0u64;
        let write = |out: &mut dyn Write, data: &[u8]| {
            out.write_all(data)
                .map_err(|e| Error::Io(format!("writing content: {e}")))
        };
        if let Some(data) = &r.inline {
            whole.update(data);
            done = data.len() as u64;
            self.check_content(r, done, whole)?;
            write(out, data)?;
            self.moved += done;
            self.say(op, &path, Phase::Download, done, Some(total));
            return Ok(done);
        }
        for hash in &r.chunks {
            self.cancel_check()?;
            if !is_hash(hash) {
                return Err(Error::Integrity(format!("bad chunk id `{hash}`")));
            }
            let key = self.blob_key(hash);
            let body = match self.s3.get_object(GetObject::new(key.as_str())) {
                Ok(o) => self
                    .open_body(&key, o.body)
                    .map_err(|_| Error::Integrity(format!("chunk {hash} cannot be decrypted")))?,
                Err(Error::NotFound(_)) => {
                    return Err(Error::Integrity(format!("chunk {hash} is missing")));
                }
                Err(e) => return Err(e),
            };
            if self.content_id(&body) != *hash {
                return Err(Error::Integrity(format!(
                    "chunk {hash} does not match its hash"
                )));
            }
            whole.update(&body);
            write(out, &body)?;
            done += body.len() as u64;
            self.moved += body.len() as u64;
            self.say(op, &path, Phase::Download, done, Some(total));
        }
        self.check_content(r, done, whole)?;
        Ok(done)
    }

    /// Whether `len` bytes hashing to `whole` are what `r` records.
    fn check_content(&self, r: &Revision, len: u64, whole: super::ContentHasher) -> Result<()> {
        if len != r.size
            || r.content_hash
                .as_ref()
                .is_some_and(|h| *h != whole.finish())
        {
            return Err(Error::Integrity(format!(
                "content of {} does not match its record",
                r.path
            )));
        }
        Ok(())
    }

    pub(super) fn live(&self, path: &LogicalPath) -> Option<&Revision> {
        self.state
            .current_with(path, self.opts.prefer_edit)
            .filter(|r| r.kind != Kind::Tombstone)
    }

    /// Write a file. See [`Replica::put_reader`] to write one without holding it in memory.
    pub fn put(&mut self, path: &str, data: &[u8], opts: PutOptions) -> Result<RevId> {
        self.put_stream("put", path, &mut &data[..], data.len() as u64, opts)
    }

    /// Write a file from the next `len` bytes of `reader`, holding no more than one chunk
    /// ([`ChunkParams::max`]) of it in memory at a time. Each chunk is reported as it is
    /// uploaded. Fails with [`Error::InvalidInput`] if the reader ends early; bytes beyond `len`
    /// are left unread. Cancelling leaves nothing staged: the chunks already uploaded are found
    /// in place when the write is repeated.
    pub fn put_reader(
        &mut self,
        path: &str,
        reader: &mut dyn Read,
        len: u64,
        opts: PutOptions,
    ) -> Result<RevId> {
        self.put_stream("put_reader", path, reader, len, opts)
    }

    fn put_stream(
        &mut self,
        op: &'static str,
        path: &str,
        reader: &mut dyn Read,
        len: u64,
        opts: PutOptions,
    ) -> Result<RevId> {
        self.cancel_check()?;
        let path = LogicalPath::new(path)?;
        let mut r = self.blank(&path, Kind::File, &opts);
        self.attach_stream(op, &path, &mut r, reader, len)?;
        let id = r.rev.clone();
        self.stage(vec![r])?;
        self.log_engine("put", path.as_str());
        Ok(id)
    }

    /// Record a directory.
    pub fn put_dir(&mut self, path: &str, opts: PutOptions) -> Result<RevId> {
        self.operation("put_dir", path, Phase::Stage, |r| {
            r.put_dir_inner(path, opts)
        })
    }

    fn put_dir_inner(&mut self, path: &str, opts: PutOptions) -> Result<RevId> {
        let path = LogicalPath::new(path)?;
        let r = self.blank(&path, Kind::Dir, &opts);
        let id = r.rev.clone();
        self.stage(vec![r])?;
        self.log_engine("put_dir", path.as_str());
        Ok(id)
    }

    /// Record a symbolic link.
    pub fn put_symlink(&mut self, path: &str, target: &str, opts: PutOptions) -> Result<RevId> {
        self.operation("put_symlink", path, Phase::Stage, |r| {
            r.put_symlink_inner(path, target, opts)
        })
    }

    fn put_symlink_inner(&mut self, path: &str, target: &str, opts: PutOptions) -> Result<RevId> {
        let path = LogicalPath::new(path)?;
        if target.is_empty() || target.contains('\0') || target.len() > 4096 {
            return Err(Error::invalid(
                "symlink target",
                "must be 1-4096 bytes without NUL",
            ));
        }
        let mut r = self.blank(&path, Kind::Symlink, &opts);
        r.target = Some(target.to_string());
        let id = r.rev.clone();
        self.stage(vec![r])?;
        self.log_engine("put_symlink", path.as_str());
        Ok(id)
    }

    /// The live file at `path`.
    fn live_file(&self, path: &str) -> Result<Revision> {
        let path = LogicalPath::new(path)?;
        let r = self
            .live(&path)
            .cloned()
            .ok_or_else(|| Error::NotFound(path.to_string()))?;
        if r.kind != Kind::File {
            return Err(Error::invalid("path", format!("`{path}` is not a file")));
        }
        Ok(r)
    }

    fn revision(&self, rev: &RevId) -> Result<Revision> {
        self.state
            .get(rev)
            .cloned()
            .ok_or_else(|| Error::NotFound(rev.to_string()))
    }

    /// A file's content. See [`Replica::get_to`] to read one without holding it in memory.
    pub fn get(&mut self, path: &str) -> Result<Vec<u8>> {
        self.cancel_check()?;
        let r = self.live_file(path)?;
        self.content_of_as("get", &r)
    }

    /// Write a file's content to `out` one chunk at a time, each chunk checked against its hash
    /// before it is written, so memory is bounded by the chunk size. Returns the bytes written.
    /// Each chunk is reported as it arrives. The whole is checked at the end; if that check
    /// fails (an `Err`), what `out` received must be discarded.
    pub fn get_to(&mut self, path: &str, out: &mut dyn Write) -> Result<u64> {
        self.cancel_check()?;
        let r = self.live_file(path)?;
        self.content_to("get_to", &r, out)
    }

    /// The content of any revision.
    pub fn get_revision(&mut self, rev: &RevId) -> Result<Vec<u8>> {
        self.cancel_check()?;
        let r = self.revision(rev)?;
        self.content_of_as("get_revision", &r)
    }

    /// Write the content of any revision to `out`, as [`Replica::get_to`] does.
    pub fn get_revision_to(&mut self, rev: &RevId, out: &mut dyn Write) -> Result<u64> {
        self.cancel_check()?;
        let r = self.revision(rev)?;
        self.content_to("get_revision_to", &r, out)
    }

    fn entry(&self, r: &Revision, conflicted: &BTreeSet<LogicalPath>) -> Entry {
        Entry {
            path: r.path.clone(),
            kind: r.kind,
            size: r.size,
            mtime_ms: r.mtime_ms,
            mode: r.mode,
            target: r.target.clone(),
            meta: r.meta.clone(),
            rev: r.rev.clone(),
            content_hash: r.content_hash.clone(),
            moved_from: r.moved_from.clone(),
            conflicted: conflicted.contains(&r.path),
        }
    }

    fn conflicted_paths(&self) -> BTreeSet<LogicalPath> {
        self.conflicts().into_iter().map(|c| c.path).collect()
    }

    /// A path's current entry, if it exists.
    pub fn stat(&self, path: &str) -> Option<Entry> {
        let path = LogicalPath::new(path).ok()?;
        let r = self.live(&path)?;
        Some(self.entry(r, &self.conflicted_paths()))
    }

    /// Entries at or under `prefix` (`""` for all), by path.
    pub fn list(&self, prefix: &str) -> Vec<Entry> {
        let dir = if prefix.is_empty() {
            None
        } else {
            match LogicalPath::new(prefix) {
                Ok(p) => Some(p),
                Err(_) => return Vec::new(),
            }
        };
        let conflicted = self.conflicted_paths();
        self.state
            .paths()
            .filter(|p| dir.as_ref().is_none_or(|d| *p == d || p.is_inside(d)))
            .filter_map(|p| self.live(p))
            .map(|r| self.entry(r, &conflicted))
            .collect()
    }

    fn live_under(&self, path: &LogicalPath) -> Vec<Revision> {
        self.state
            .paths_within(path)
            .filter_map(|p| self.live(p).cloned())
            .collect()
    }

    /// Delete a path (and, for a directory, everything under it).
    pub fn delete(&mut self, path: &str) -> Result<()> {
        self.operation("delete", path, Phase::Stage, |r| r.delete_inner(path))
    }

    fn delete_inner(&mut self, path: &str) -> Result<()> {
        let path = LogicalPath::new(path)?;
        let doomed = self.live_under(&path);
        if doomed.is_empty() {
            return Err(Error::NotFound(path.to_string()));
        }
        let mut out = Vec::new();
        for r in doomed {
            out.push(self.blank(&r.path, Kind::Tombstone, &PutOptions::default()));
        }
        self.stage(out)?;
        self.log_engine("delete", path.as_str());
        Ok(())
    }

    /// Rename a path (and everything under it), reusing the stored content.
    pub fn rename(&mut self, from: &str, to: &str) -> Result<()> {
        self.operation("rename", from, Phase::Stage, |r| r.rename_inner(from, to))
    }

    fn rename_inner(&mut self, from: &str, to: &str) -> Result<()> {
        let from = LogicalPath::new(from)?;
        let to = LogicalPath::new(to)?;
        if to == from || to.is_inside(&from) {
            return Err(Error::invalid("rename", "cannot move a path into itself"));
        }
        let moving = self.live_under(&from);
        if moving.is_empty() {
            return Err(Error::NotFound(from.to_string()));
        }
        let mut out = Vec::new();
        for r in moving {
            let rest = &r.path.as_str()[from.as_str().len()..];
            let dest = LogicalPath::new(&format!("{to}{rest}"))?;
            let parents = self.head_ids(&dest);
            let mut moved = self.derive(&dest, &r, parents);
            moved.moved_from = Some(r.path.clone());
            out.push(moved);
            out.push(self.blank(&r.path, Kind::Tombstone, &PutOptions::default()));
        }
        self.stage(out)?;
        self.log_engine("rename", &format!("{from} -> {to}"));
        Ok(())
    }

    /// Every revision of a path, newest first.
    pub fn history(&self, path: &str) -> Result<Vec<Revision>> {
        let path = LogicalPath::new(path)?;
        Ok(self.state.history(&path).into_iter().cloned().collect())
    }

    /// Write `rev`'s content back at `path` as a new revision.
    pub fn restore(&mut self, path: &str, rev: &RevId) -> Result<RevId> {
        self.operation("restore", path, Phase::Stage, |r| {
            r.restore_inner(path, rev)
        })
    }

    fn restore_inner(&mut self, path: &str, rev: &RevId) -> Result<RevId> {
        let path = LogicalPath::new(path)?;
        let old = self
            .state
            .get(rev)
            .cloned()
            .ok_or_else(|| Error::NotFound(rev.to_string()))?;
        if old.kind == Kind::Tombstone {
            return Err(Error::invalid("restore", "that revision is a delete"));
        }
        let parents = self.head_ids(&path);
        let r = self.derive(&path, &old, parents);
        let id = r.rev.clone();
        self.stage(vec![r])?;
        self.log_engine("restore", path.as_str());
        Ok(id)
    }

    /// Open conflicts. Always empty under last-writer-wins, which settles them on read; with a
    /// resolver, the ones it deferred (see [`Decision::Defer`]).
    pub fn conflicts(&self) -> Vec<Conflict> {
        if self.opts.resolver.is_some() {
            return self
                .state
                .conflicts()
                .into_iter()
                .filter(|c| self.settled_heads.get(&c.path) != Some(&c.heads))
                .collect();
        }
        match self.opts.policy {
            Policy::LastWriterWins => Vec::new(),
            _ => self.state.conflicts(),
        }
    }

    /// Stage the writes that settle one conflict (a merge revision, conflict copies). Every
    /// settlement goes through here and then through `stage`, so its effect on what paths show
    /// reaches the change tracker once: as part of the pull's batch when a pull settles it
    /// (`Origin::Remote`), or as its own `Origin::Local` batch when the app resolves it.
    fn apply_resolution(&mut self, res: &Resolution) -> Result<()> {
        let out = self.resolution_revisions(res)?;
        self.stage(out)
    }

    /// The revisions that settle `res`: a copy per loser, then the merge.
    fn resolution_revisions(&mut self, res: &Resolution) -> Result<Vec<Revision>> {
        let mut out = Vec::new();
        for (loser, copy_path) in &res.copies {
            let Some(template) = self.state.get(loser).cloned() else {
                continue;
            };
            let parents = self.head_ids(copy_path);
            out.push(self.derive(copy_path, &template, parents));
        }
        if res.write_merge {
            let winner = self
                .state
                .get(&res.winner)
                .cloned()
                .ok_or_else(|| Error::NotFound(res.winner.to_string()))?;
            out.push(self.derive(&res.path, &winner, res.parents.clone()));
        }
        Ok(out)
    }

    /// Settle the conflict at `path`.
    pub fn resolve(&mut self, path: &str, choice: Choice) -> Result<()> {
        self.operation("resolve", path, Phase::Stage, |r| {
            r.resolve_inner(path, choice)
        })
    }

    fn resolve_inner(&mut self, path: &str, choice: Choice) -> Result<()> {
        let path = LogicalPath::new(path)?;
        let conflict = self
            .state
            .conflicts()
            .into_iter()
            .find(|c| c.path == path)
            .ok_or_else(|| Error::invalid("resolve", format!("`{path}` has no conflict")))?;
        self.log_engine("resolve", path.as_str());
        match choice {
            Choice::Keep(rev) => {
                if !conflict.heads.contains(&rev) {
                    return Err(Error::invalid(
                        "resolve",
                        "that revision is not a head of the path",
                    ));
                }
                let res = Resolution {
                    path,
                    winner: rev,
                    parents: conflict.heads,
                    copies: Vec::new(),
                    write_merge: true,
                };
                self.apply_resolution(&res)
            }
            Choice::Write(data) => {
                let mut r = self.blank(&path, Kind::File, &PutOptions::default());
                let len = data.len() as u64;
                self.attach_stream("resolve", &path, &mut r, &mut &data[..], len)?;
                self.stage(vec![r])
            }
            Choice::KeepBoth => match conflict::plan(
                &conflict,
                &self.state,
                Policy::KeepBoth,
                self.opts.prefer_edit,
            ) {
                Some(res) => self.apply_resolution(&res),
                None => Ok(()),
            },
        }
    }

    pub(super) fn journal_clients(&mut self) -> Result<BTreeSet<ClientId>> {
        let prefix = self.key("journal/");
        let mut req = ListObjectsV2 {
            prefix: prefix.clone(),
            delimiter: Some("/".into()),
            ..ListObjectsV2::default()
        };
        let mut out = BTreeSet::new();
        out.insert(self.client.clone());
        loop {
            let page = self.s3.list_objects_v2(&req)?;
            for p in page.common_prefixes {
                if let Some(id) = p.strip_prefix(&prefix).and_then(|r| r.strip_suffix('/'))
                    && let Ok(c) = ClientId::new(id)
                {
                    out.insert(c);
                }
            }
            match page.next_continuation_token {
                Some(t) if page.is_truncated => req.continuation_token = Some(t),
                _ => return Ok(out),
            }
        }
    }

    fn fetch_journal(&mut self, key: &str) -> Result<Journal> {
        self.say("pull", key, Phase::PullJournal, 0, None);
        match self.s3.get_object(GetObject::new(key)) {
            Ok(o) => {
                let n = o.body.len() as u64;
                self.moved += n;
                self.say("pull", key, Phase::PullJournal, n, Some(n));
                Ok(self
                    .open_doc(key, o.body)
                    .ok()
                    .and_then(|b| String::from_utf8(b).ok())
                    .map_or(Journal::Damaged, Journal::Body))
            }
            Err(Error::NotFound(_)) => Ok(Journal::Missing),
            Err(e) => Err(e),
        }
    }

    /// The journal entry's text; `None` if it is missing or unreadable.
    pub(super) fn read_journal(&mut self, key: &str) -> Result<Option<String>> {
        Ok(match self.fetch_journal(key)? {
            Journal::Body(b) => Some(b),
            Journal::Missing | Journal::Damaged => None,
        })
    }

    /// Record `(c, seq)` as damaged. Returns whether the pull may step over it (the option is on);
    /// otherwise it is reported as a gap and retried.
    fn give_up_on(&mut self, c: &ClientId, seq: u64, report: &mut SyncReport) -> bool {
        if !self.opts.skip_damaged {
            report.gaps.push((c.clone(), seq));
            return false;
        }
        // Reported on every pass that steps over it; once the cursor is saved past it, never again.
        self.local.skipped.insert((c.clone(), seq));
        self.persist.note_skip(c.clone(), seq);
        report.skipped.push((c.clone(), seq));
        if *c == self.client {
            self.local.next_seq = self.local.next_seq.max(seq.saturating_add(1));
        }
        true
    }

    fn pull_client(&mut self, c: &ClientId, report: &mut SyncReport) -> Result<()> {
        let mut cursor = self.local.cursors.get(c).copied().unwrap_or(0);
        let start = (cursor > 0).then(|| self.journal_key(c, cursor));
        let keys = self
            .s3
            .list_all(&self.key(&format!("journal/{c}/")), start.as_deref())?;
        let own = *c == self.client;
        for key in keys.into_iter().map(|o| o.key) {
            let Some(seq) = seq_of(&key) else { continue };
            if seq <= cursor {
                continue;
            }
            if seq != cursor.saturating_add(1) {
                report.gaps.push((c.clone(), cursor.saturating_add(1)));
                break;
            }
            let fetched = match self.fetch_journal(&key) {
                Ok(j) => j,
                Err(e) => {
                    // What was folded so far stays folded: keep the cursor with it, so a
                    // cancelled or failed pull carries on from here instead of reading it again.
                    self.local.cursors.insert(c.clone(), cursor);
                    return Err(e);
                }
            };
            let body = match fetched {
                Journal::Body(b) => b,
                Journal::Missing => {
                    report.gaps.push((c.clone(), seq));
                    break;
                }
                Journal::Damaged => {
                    // Our own unsent entry is rewritten by the outbox, never given up on.
                    let ours_pending =
                        own && self.local.outbox.as_ref().is_some_and(|o| o.seq == seq);
                    if own && self.local.adopted && seq >= self.local.next_seq {
                        return Err(Error::ClientIdClash(format!(
                            "{key} was written by another machine"
                        )));
                    }
                    if ours_pending {
                        report.gaps.push((c.clone(), seq));
                        break;
                    }
                    if self.give_up_on(c, seq, report) {
                        cursor = seq;
                        continue;
                    }
                    break;
                }
            };
            if own {
                if let Some(ob) = &self.local.outbox
                    && ob.seq == seq
                {
                    if ob.body != body {
                        return Err(Error::ClientIdClash(format!(
                            "{key} was written by another machine"
                        )));
                    }
                    self.local.outbox = None;
                    self.local.next_seq = seq.saturating_add(1);
                    cursor = seq;
                    continue;
                }
                if self.local.adopted && seq >= self.local.next_seq {
                    return Err(Error::ClientIdClash(format!(
                        "{key} was written by another machine"
                    )));
                }
            }
            let commit = match Commit::from_json(&body) {
                Ok(cm) if cm.client == *c && cm.seq == seq => cm,
                _ => {
                    if self.give_up_on(c, seq, report) {
                        cursor = seq;
                        continue;
                    }
                    break;
                }
            };
            self.observe(&commit, report);
            if own {
                self.local.next_seq = self.local.next_seq.max(seq.saturating_add(1));
                for r in commit.revisions.iter().filter(|r| r.client == self.client) {
                    if let Ok((_, _, n)) = r.rev.parts()
                        && n < IMPORTED_REV_BASE
                    {
                        self.local.next_rev = self.local.next_rev.max(n.saturating_add(1));
                    }
                }
            }
            self.fold_commit(&commit);
            cursor = seq;
            report.pulled += 1;
        }
        self.local.cursors.insert(c.clone(), cursor);
        Ok(())
    }

    /// Pull `c`; if its journal was pruned past our cursor, adopt the newest snapshot that covers
    /// the gap and continue from there. `snap` caches the snapshot across clients.
    pub(super) fn pull_client_or_snapshot(
        &mut self,
        c: &ClientId,
        report: &mut SyncReport,
        snap: &mut Option<Option<Snapshot>>,
    ) -> Result<()> {
        let before = report.gaps.len();
        self.pull_client(c, report)?;
        let Some(&(_, missing)) = report.gaps.get(before) else {
            return Ok(());
        };
        if snap.is_none() {
            *snap = Some(self.newest_snapshot()?);
        }
        let covering = snap
            .as_ref()
            .and_then(Option::as_ref)
            .filter(|s| s.cursors.get(c).copied().unwrap_or(0) >= missing)
            .cloned();
        let Some(s) = covering else {
            return Ok(());
        };
        report.gaps.truncate(before);
        self.adopt_snapshot(&s);
        self.pull_client(c, report)
    }

    /// Merge a snapshot's revisions and cursors into the local state.
    pub(super) fn adopt_snapshot(&mut self, s: &Snapshot) {
        let now = self.now_ms();
        let server = self.s3.server_time_ms().unwrap_or(now);
        if !s.hlc.is_too_far_ahead_of(server) {
            self.local.hlc = self.local.hlc.observe(s.hlc, now);
        }
        for r in &s.revisions {
            if r.client == self.client
                && let Ok((_, _, n)) = r.rev.parts()
                && n < IMPORTED_REV_BASE
            {
                self.local.next_rev = self.local.next_rev.max(n.saturating_add(1));
            }
            self.fold(r.clone());
        }
        for (c, &seq) in &s.cursors {
            let cur = self.local.cursors.entry(c.clone()).or_insert(0);
            *cur = (*cur).max(seq);
            if *c == self.client {
                self.local.next_seq = self.local.next_seq.max(seq.saturating_add(1));
            }
        }
    }

    fn observe(&mut self, commit: &Commit, report: &mut SyncReport) {
        let now = self.now_ms();
        let server = self.s3.server_time_ms().unwrap_or(now);
        if commit.hlc.is_too_far_ahead_of(server) {
            if !report.skewed.contains(&commit.client) {
                report.skewed.push(commit.client.clone());
            }
        } else {
            self.local.hlc = self.local.hlc.observe(commit.hlc, now);
        }
    }

    /// Ask the installed resolver about every conflict it has not settled yet, and stage what
    /// its decisions write. The resolver is out of the options while it runs, and back in them
    /// however it ends.
    fn settle_with(
        &mut self,
        resolver: &mut dyn ConflictResolver,
        report: &mut SyncReport,
    ) -> Result<()> {
        let conflicts = self.state.conflicts();
        self.settled_heads
            .retain(|p, heads| conflicts.iter().any(|c| c.path == *p && c.heads == *heads));
        for conflict in conflicts {
            if self.settled_heads.get(&conflict.path) == Some(&conflict.heads) {
                continue;
            }
            // An earlier decision's extra write may have landed on this path since the
            // conflicts were listed: decide on the heads as they are now.
            let heads: Vec<Revision> = self
                .state
                .heads(&conflict.path)
                .into_iter()
                .cloned()
                .collect();
            let head_ids: Vec<RevId> = heads.iter().map(|h| h.rev.clone()).collect();
            if head_ids != conflict.heads
                && !self
                    .state
                    .conflicts()
                    .iter()
                    .any(|c| c.path == conflict.path)
            {
                continue;
            }
            let conflict = Conflict {
                path: conflict.path,
                heads: head_ids,
            };
            let base = self.state.common_ancestor(&conflict.heads).cloned();
            let decision = {
                let mut read = |id: &RevId| self.read_head(id);
                let ctx = ConflictContext::new(&conflict.path, &heads, base.as_ref(), &mut read)?;
                resolver.resolve(&ctx)?
            };
            self.log_engine("settle", conflict.path.as_str());
            match self.carry_out(&conflict.path, &heads, decision)? {
                Some(settled) => {
                    self.settled_heads
                        .insert(conflict.path.clone(), conflict.heads.clone());
                    report.conflicts_resolved += 1;
                    report.settled.push(settled);
                }
                None => report.conflicts_open += 1,
            }
        }
        Ok(())
    }

    /// A file head's content, for a resolver.
    fn read_head(&mut self, id: &RevId) -> Result<Vec<u8>> {
        let rev = self
            .state
            .get(id)
            .cloned()
            .ok_or_else(|| Error::NotFound(id.to_string()))?;
        if rev.kind != Kind::File {
            return Err(Error::invalid("content", "that revision is not a file"));
        }
        self.content_of_as("settle", &rev)
    }

    /// Stage the writes of one decision on the conflict at `path` (whose heads are `heads`) in
    /// one go, and say what was settled; `None` when the decision leaves the conflict open.
    fn carry_out(
        &mut self,
        path: &LogicalPath,
        heads: &[Revision],
        decision: Decision,
    ) -> Result<Option<Settled>> {
        let (core, extras) = decision.clone().split();
        let mut out = self.extra_revisions(path, extras)?;
        let refs: Vec<&Revision> = heads.iter().collect();
        let local = winner(&refs, self.opts.prefer_edit)
            .ok_or_else(|| Error::invalid("resolve", "a conflict has heads"))?;
        let winner_id = match core {
            Decision::Defer => {
                self.stage(out)?;
                return Ok(None);
            }
            Decision::Keep(rev) => {
                let kept = heads
                    .iter()
                    .find(|h| h.rev == rev)
                    .ok_or_else(|| Error::invalid("resolve", "that revision is not a head"))?;
                if !equivalent(kept, local) {
                    out.push(self.derive(
                        path,
                        kept,
                        heads.iter().map(|h| h.rev.clone()).collect(),
                    ));
                }
                rev
            }
            Decision::Delete => {
                if local.kind == Kind::Tombstone {
                    local.rev.clone()
                } else {
                    let r = self.blank(path, Kind::Tombstone, &PutOptions::default());
                    let id = r.rev.clone();
                    out.push(r);
                    id
                }
            }
            Decision::Write(data) => {
                // The merge keeps the attributes of the head a reader would see.
                let model = winner(&refs, true).unwrap_or(local);
                let opts = PutOptions {
                    mtime_ms: Some(model.mtime_ms),
                    mode: model.mode,
                    meta: model.meta.clone(),
                };
                let mut r = self.blank(path, Kind::File, &opts);
                self.attach_content(&mut r, &data)?;
                let id = r.rev.clone();
                out.push(r);
                id
            }
            Decision::KeepBoth => {
                let conflict = Conflict {
                    path: path.clone(),
                    heads: heads.iter().map(|h| h.rev.clone()).collect(),
                };
                let res = conflict::plan(
                    &conflict,
                    &self.state,
                    Policy::KeepBoth,
                    self.opts.prefer_edit,
                )
                .ok_or_else(|| Error::invalid("resolve", "a conflict has heads"))?;
                out.extend(self.resolution_revisions(&res)?);
                res.winner
            }
            Decision::With(..) => return Err(Error::invalid("resolve", "nested decision")),
        };
        self.stage(out)?;
        Ok(Some(Settled {
            path: path.clone(),
            decision,
            losers: heads
                .iter()
                .map(|h| h.rev.clone())
                .filter(|r| *r != winner_id)
                .collect(),
            winner: winner_id,
        }))
    }

    /// The revisions for a decision's extra writes, leaving out any whose path already shows
    /// that content.
    fn extra_revisions(
        &mut self,
        conflicted: &LogicalPath,
        extras: Vec<ExtraWrite>,
    ) -> Result<Vec<Revision>> {
        let mut seen = BTreeSet::new();
        for e in &extras {
            if e.path == *conflicted {
                return Err(Error::invalid(
                    "resolve",
                    "an extra write cannot target the conflicted path",
                ));
            }
            if !seen.insert(e.path.clone()) {
                return Err(Error::invalid("resolve", "two extra writes at one path"));
            }
        }
        let mut out = Vec::new();
        for e in extras {
            let id = self.content_id(&e.data);
            let shown = self
                .live(&e.path)
                .is_some_and(|r| r.kind == Kind::File && r.content_hash.as_deref() == Some(&id));
            if shown {
                continue;
            }
            let mut r = self.blank(&e.path, Kind::File, &PutOptions::default());
            self.attach_content(&mut r, &e.data)?;
            out.push(r);
        }
        Ok(out)
    }

    fn settle(&mut self, report: &mut SyncReport) -> Result<()> {
        if let Some(mut resolver) = self.opts.resolver.take() {
            let result = self.settle_with(resolver.as_mut(), report);
            self.opts.resolver = Some(resolver);
            return result;
        }
        let conflicts = self.state.conflicts();
        match self.opts.policy {
            Policy::Manual => report.conflicts_open = conflicts.len(),
            Policy::LastWriterWins => report.conflicts_resolved = conflicts.len(),
            Policy::KeepBoth => {
                for c in conflicts {
                    if let Some(res) =
                        conflict::plan(&c, &self.state, Policy::KeepBoth, self.opts.prefer_edit)
                    {
                        self.apply_resolution(&res)?;
                        report.conflicts_resolved += 1;
                    } else {
                        report.conflicts_open += 1;
                    }
                }
            }
        }
        Ok(())
    }

    /// Read every client's new journal entries, then settle conflicts per the policy (settling
    /// writes are staged for the next push).
    pub fn pull(&mut self) -> Result<SyncReport> {
        self.operation("pull", "", Phase::PullJournal, Self::pull_inner)
    }

    pub(super) fn pull_inner(&mut self) -> Result<SyncReport> {
        let mut report = SyncReport::default();
        let owned = self.begin_batch();
        let pulled = self.pull_all(&mut report);
        // Whatever was folded before a failure is in memory and will be saved by the next save,
        // so its changes go to the feed now.
        report.changes = self.end_batch(owned, Origin::Remote);
        if let Err(e) = pulled {
            if e.is_cancelled() {
                // Stopped on request: keep what was read, so the next pull starts after it.
                let _ = self.save();
            }
            return Err(e);
        }
        self.save()?;
        Ok(report)
    }

    fn pull_all(&mut self, report: &mut SyncReport) -> Result<()> {
        let mut snap = None;
        for c in self.journal_clients()? {
            self.pull_client_or_snapshot(&c, report, &mut snap)?;
        }
        self.local.adopted = true;
        self.settle(report)
    }

    /// Start collecting the visible changes of the revisions folded from now on. Returns whether
    /// this call started the batch (and so must end it); a nested call joins the open one, which
    /// is how a pull's settling writes are reported with the pull.
    pub(super) fn begin_batch(&mut self) -> bool {
        let start = self.tracker.is_none();
        if start {
            self.tracker = Some(Tracker::default());
        }
        start
    }

    /// End the batch `owned` started: the changes it made go to the feed and are returned.
    pub(super) fn end_batch(&mut self, owned: bool, origin: Origin) -> Vec<Change> {
        let Some(tracker) = self.tracker.take_if(|_| owned) else {
            return Vec::new();
        };
        let changes = tracker.finish(&self.state, self.opts.prefer_edit, origin);
        let trimmed = self
            .local
            .feed
            .append(changes.clone(), self.opts.change_feed_limit);
        self.persist.note_feed(changes.clone(), trimmed);
        changes
    }

    /// Note for the open batch what the paths `r` touches show before it is folded in.
    fn track(&mut self, r: &Revision) {
        if let Some(tracker) = self.tracker.as_mut() {
            let (state, prefer_edit) = (&self.state, self.opts.prefer_edit);
            // A parent normally sits at the same path; if not, removing its head changes that
            // path too.
            let parents = r
                .parents
                .iter()
                .filter_map(|p| state.get(p))
                .map(|p| &p.path);
            for path in std::iter::once(&r.path).chain(parents) {
                tracker.touch(path, || visible_of(state, path, prefer_edit));
            }
        }
    }

    /// Fold one revision into the state, noting for the open batch what its path showed before
    /// and for the next incremental save that it arrived.
    fn fold(&mut self, r: Revision) {
        if self.state.get(&r.rev).is_some() {
            return;
        }
        self.track(&r);
        self.persist.note_insert(r.rev.clone());
        self.state.insert(r);
    }

    /// Changes recorded after `cursor`, oldest first, and the cursor to store once they are
    /// applied. The feed is saved with the rest of the local state, so a crash between a sync
    /// and applying its changes loses none: ask again from the stored cursor. Reading from the
    /// cursor just returned gives nothing until the replica changes again.
    ///
    /// Fails with [`Error::CursorExpired`] when the feed no longer reaches back to `cursor`
    /// (it was trimmed to [`ReplicaOptions::change_feed_limit`], or belongs to other state):
    /// rescan with [`Replica::list`] and continue from [`Replica::change_cursor`] taken before
    /// the scan.
    pub fn changes_since(&self, cursor: &Cursor) -> Result<(Vec<Change>, Cursor)> {
        self.local.feed.since(cursor)
    }

    /// The cursor after every change recorded so far: what to store when starting from a full
    /// listing.
    pub fn change_cursor(&self) -> Cursor {
        self.local.feed.head()
    }

    fn freeze(&mut self) -> Result<()> {
        let take = self.local.pending.len().min(MAX_REVISIONS_PER_COMMIT);
        let revisions: Vec<Revision> = self.local.pending.drain(..take).collect();
        self.persist.note_drain(take);
        let hlc = revisions
            .iter()
            .map(|r| r.hlc)
            .max()
            .unwrap_or(self.local.hlc);
        let commit = Commit {
            client: self.client.clone(),
            seq: self.local.next_seq,
            hlc,
            revisions,
        };
        self.local.outbox = Some(Outbox {
            seq: commit.seq,
            body: commit.to_json(),
        });
        self.save()
    }

    fn write_outbox(&mut self) -> Result<()> {
        let Some(ob) = self.local.outbox.clone() else {
            return Ok(());
        };
        self.check_packing();
        let key = self.journal_key(&self.client.clone(), ob.seq);
        let size = ob.body.len() as u64;
        self.say("push", &key, Phase::PushCommit, 0, Some(size));
        let exists_with = |r: &mut Self| -> Result<Option<String>> { r.read_journal(&key) };
        let mut written = false;
        if !self.conditional()
            && let Some(existing) = exists_with(self)?
        {
            if existing != ob.body {
                return Err(Error::ClientIdClash(format!(
                    "{key} was written by another machine"
                )));
            }
            written = true;
        }
        if !written {
            let sealed = self.seal_body(&key, &self.pack_doc(ob.body.as_bytes()))?;
            let if_none_match = self.conditional().then_some("*");
            match self.write_doc(&key, &sealed, "application/json", if_none_match) {
                Ok(_) => {}
                Err(Error::Precondition) => {
                    if exists_with(self)?.as_deref() != Some(ob.body.as_str()) {
                        return Err(Error::ClientIdClash(format!(
                            "{key} was written by another machine"
                        )));
                    }
                }
                Err(e) => return Err(e),
            }
        }
        self.moved += size;
        self.local.outbox = None;
        self.local.next_seq = ob.seq.saturating_add(1);
        self.local.cursors.insert(self.client.clone(), ob.seq);
        let saved = self.save();
        self.say("push", &key, Phase::PushCommit, size, Some(size));
        saved
    }

    /// Write every staged change as journal commits, without pulling first. Returns how many
    /// commits were written.
    pub(super) fn write_pending(&mut self) -> Result<usize> {
        let mut written = 0;
        while self.local.outbox.is_some() || !self.local.pending.is_empty() {
            if self.local.outbox.is_none() {
                self.freeze()?;
            }
            self.write_outbox()?;
            written += 1;
        }
        Ok(written)
    }

    /// Pull, then write staged changes as journal commits.
    pub fn push(&mut self) -> Result<SyncReport> {
        self.operation("push", "", Phase::PushCommit, Self::push_inner)
    }

    pub(super) fn push_inner(&mut self) -> Result<SyncReport> {
        let mut report = self.pull_inner()?;
        let marked = !self.staged_chunks().is_empty();
        report.pushed += self.write_pending()?;
        if marked {
            let key = self.staged_key(&self.client.clone());
            self.s3.delete_object(&key, None)?;
        }
        // Best effort: the commits are already durable, and a record that failed to write is
        // retried by the next push.
        let _ = self.publish_client(report.pushed > 0);
        Ok(report)
    }

    /// Pull, settle and push (then refresh the mirror and flush the operation log).
    pub fn sync(&mut self) -> Result<SyncReport> {
        self.operation("sync", "", Phase::PushCommit, Self::sync_inner)
    }

    pub(super) fn sync_inner(&mut self) -> Result<SyncReport> {
        let report = self.push_inner();
        let finished = match report {
            Ok(r) => self.mirror().map(|()| r),
            Err(e) => Err(e),
        };
        let flushed = self.flush_log();
        let r = finished?;
        flushed?;
        Ok(r)
    }

    /// Changes staged but not yet pushed.
    pub fn pending(&self) -> usize {
        self.local.pending.len() + usize::from(self.local.outbox.is_some())
    }

    /// The plan that reconciles a scanned local tree with this replica's live entries, given
    /// the `base` both last agreed on.
    pub fn reconcile(
        &self,
        local: &[super::LocalEntry],
        base: &super::BaseIndex,
    ) -> super::SyncPlan {
        super::reconcile::plan(local, base, &self.list(""))
    }

    /// Whether `a` and `b` would show the same thing.
    pub fn same_content(a: &Revision, b: &Revision) -> bool {
        equivalent(a, b)
    }
}

#[cfg(test)]
#[path = "replica_suites_test.rs"]
mod tests;

#[cfg(test)]
#[path = "replica_progress_test.rs"]
mod progress_tests;

impl<T: Transport, S: StateStore> Drop for Replica<T, S> {
    fn drop(&mut self) {
        // Best effort: a failed flush leaves the records unwritten, never the replica broken.
        let _ = self.flush_log();
    }
}
