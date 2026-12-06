//! The JSON operations behind `bk_call`, free of `unsafe` and testable natively.
//!
//! A request is `{"op": "...", "args": {...}}`; the answer is `{"ok": true, "result": ...}` or
//! `{"ok": false, "error": {"kind": "...", "message": "..."}}`. Bytes travel as base64.

use std::collections::BTreeMap;
use std::sync::Arc;

use bucketkeep::encoding::base64;
use bucketkeep::http::{Headers, HttpRequest, HttpResponse, Method, Transport};
use bucketkeep::json::{self, Value};
use bucketkeep::s3::{Addressing, Config, Credentials, RawRequest, S3Client, check_response};
use bucketkeep::sync::{
    Change, ChangeKind, Choice, ClientId, ClientInfo, CompactOptions, Cursor, Decision,
    EncryptionKey, Entry, ImportContent, ImportEntry, ImportOutcome, ImportReport, ImportStatus,
    MemoryStateStore, Policy, PutOptions, Replica, ReplicaOptions, Resolvers, Retention, RevId,
    Revision, Settled, StateStore, SyncReport, resolver,
};
use bucketkeep::time::{Clock, FixedClock};
use bucketkeep::{Error, Result, TransportKind};

/// What the embedding host provides: a way to move HTTP bytes and the time.
pub trait Host {
    /// A transport for one replica or client.
    fn transport(&self) -> Box<dyn Transport>;
    /// The clock.
    fn clock(&self) -> Arc<dyn Clock>;
}

type Handle = Replica<Box<dyn Transport>, MemoryStateStore>;

/// The engine behind the ABI: open replicas by handle.
pub struct Api {
    host: Box<dyn Host>,
    replicas: BTreeMap<u64, (Handle, MemoryStateStore)>,
    next: u64,
}

impl std::fmt::Debug for Api {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Api")
            .field("replicas", &self.replicas.len())
            .finish_non_exhaustive()
    }
}

/// A transport that refuses to send (pure operations never send).
struct NoTransport;

impl Transport for NoTransport {
    fn send(&mut self, _req: &HttpRequest) -> Result<HttpResponse> {
        Err(Error::Unsupported(
            "this operation does not send requests".into(),
        ))
    }
}

fn missing(k: &str) -> Error {
    Error::invalid("argument", format!("`{k}` is required"))
}

fn arg<'a>(args: &'a Value, k: &str) -> Result<&'a Value> {
    args.get(k)
        .filter(|v| !v.is_null())
        .ok_or_else(|| missing(k))
}

fn str_arg<'a>(args: &'a Value, k: &str) -> Result<&'a str> {
    arg(args, k)?
        .as_str()
        .ok_or_else(|| Error::invalid("argument", format!("`{k}` must be a string")))
}

fn u64_arg(args: &Value, k: &str) -> Result<u64> {
    arg(args, k)?
        .as_u64()
        .ok_or_else(|| Error::invalid("argument", format!("`{k}` must be a whole number")))
}

fn opt_u64(args: &Value, k: &str) -> Option<u64> {
    args.get(k).and_then(Value::as_u64)
}

fn bytes_arg(args: &Value, k: &str) -> Result<Vec<u8>> {
    base64::decode(str_arg(args, k)?)
}

fn pairs(v: Option<&Value>) -> Result<Vec<(String, String)>> {
    let Some(items) = v.and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    items
        .iter()
        .map(|p| match p.as_array() {
            Some([k, v]) => match (k.as_str(), v.as_str()) {
                (Some(k), Some(v)) => Ok((k.to_string(), v.to_string())),
                _ => Err(Error::invalid("argument", "pairs hold two strings")),
            },
            _ => Err(Error::invalid("argument", "pairs are [name, value] arrays")),
        })
        .collect()
}

fn pairs_value<'a>(items: impl Iterator<Item = (&'a str, &'a str)>) -> Value {
    Value::Array(
        items
            .map(|(k, v)| Value::Array(vec![Value::from(k), Value::from(v)]))
            .collect(),
    )
}

fn opt<T: Into<Value>>(v: Option<T>) -> Value {
    v.map_or(Value::Null, Into::into)
}

fn config(args: &Value) -> Result<Config> {
    let c = arg(args, "config")?;
    let mut creds = Credentials::new(
        str_arg(c, "access_key_id")?,
        str_arg(c, "secret_access_key")?,
    );
    if let Some(t) = c.get("session_token").and_then(Value::as_str) {
        creds = creds.with_session_token(t);
    }
    let mut config = Config::new(
        str_arg(c, "client_id")?,
        str_arg(c, "endpoint")?,
        str_arg(c, "bucket")?,
        creds,
    )?;
    if let Some(r) = c.get("region").and_then(Value::as_str) {
        config = config.with_region(r);
    }
    if c.get("insecure_http").and_then(Value::as_bool) == Some(true) {
        config = config.with_insecure_http();
    }
    match c.get("addressing").and_then(Value::as_str) {
        None => {}
        Some("path") => config = config.with_addressing(Addressing::Path),
        Some("virtual") => config = config.with_addressing(Addressing::VirtualHost),
        Some(_) => return Err(Error::invalid("addressing", "use `path` or `virtual`")),
    }
    Ok(config)
}

fn builtin_resolver(name: &str) -> Result<resolver::Builtin> {
    match name {
        "lww" => Ok(resolver::lww()),
        "keep_both" => Ok(resolver::keep_both()),
        "prefer_delete" => Ok(resolver::prefer_delete()),
        "prefer_edit" => Ok(resolver::prefer_edit()),
        "manual" => Ok(resolver::manual()),
        _ => Err(Error::invalid(
            "resolver",
            "use lww, keep_both, prefer_delete, prefer_edit or manual",
        )),
    }
}

/// `{routes: [{glob | prefix, resolver}], fallback?}`: built-in resolvers routed by path. Custom
/// resolvers are Rust code and not reachable from a host.
fn resolvers(v: &Value) -> Result<Resolvers> {
    let mut out = Resolvers::new();
    for route in v
        .get("routes")
        .and_then(Value::as_array)
        .unwrap_or_default()
    {
        let resolver = builtin_resolver(str_arg(route, "resolver")?)?;
        out = match (
            route.get("glob").and_then(Value::as_str),
            route.get("prefix").and_then(Value::as_str),
        ) {
            (Some(glob), None) => out.on(glob, resolver),
            (None, Some(prefix)) => out.on_prefix(prefix, resolver),
            _ => {
                return Err(Error::invalid(
                    "routes",
                    "give each route a glob or a prefix",
                ));
            }
        };
    }
    if let Some(name) = v.get("fallback").and_then(Value::as_str) {
        out = out.fallback(builtin_resolver(name)?);
    }
    Ok(out)
}

fn options(args: &Value) -> Result<ReplicaOptions> {
    let mut o = ReplicaOptions::default();
    let Some(v) = args.get("options") else {
        return Ok(o);
    };
    if let Some(p) = v.get("prefix").and_then(Value::as_str) {
        o.prefix = p.to_string();
    }
    match v.get("policy").and_then(Value::as_str) {
        None | Some("last_writer_wins") => {}
        Some("keep_both") => o.policy = Policy::KeepBoth,
        Some("manual") => o.policy = Policy::Manual,
        Some(_) => {
            return Err(Error::invalid(
                "policy",
                "use last_writer_wins, keep_both or manual",
            ));
        }
    }
    if let Some(b) = v.get("prefer_edit").and_then(Value::as_bool) {
        o.prefer_edit = b;
    }
    if let Some(r) = v.get("resolvers").filter(|r| !matches!(r, Value::Null)) {
        o.resolver = Some(Box::new(resolvers(r)?));
    }
    if let Some(n) = opt_u64(v, "inline_max") {
        o.inline_max = usize::try_from(n).map_err(|_| Error::invalid("inline_max", "too large"))?;
    }
    if let Some(n) = opt_u64(v, "part_size") {
        o.part_size = usize::try_from(n).map_err(|_| Error::invalid("part_size", "too large"))?;
    }
    if let Some(b) = v.get("compress").and_then(Value::as_bool) {
        o.compress = b;
    }
    if let Some(b) = v.get("oplog").and_then(Value::as_bool) {
        o.oplog = b;
    }
    if let Some(b) = v.get("mirror").and_then(Value::as_bool) {
        o.mirror = b;
    }
    if let Some(b) = v.get("skip_damaged").and_then(Value::as_bool) {
        o.skip_damaged = b;
    }
    if let Some(n) = opt_u64(v, "change_feed_limit") {
        o.change_feed_limit =
            usize::try_from(n).map_err(|_| Error::invalid("change_feed_limit", "too large"))?;
    }
    if let Some(i) = v.get("client_info").filter(|i| !matches!(i, Value::Null)) {
        o.client_info = Some(ClientInfo {
            name: str_arg(i, "name")?.to_string(),
            platform: i
                .get("platform")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            app_version: i
                .get("app_version")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
        });
    }
    if v.get("encryption_key_b64").is_some() {
        let raw = bytes_arg(v, "encryption_key_b64")?;
        let key: [u8; 32] = raw
            .try_into()
            .map_err(|_| Error::invalid("encryption key", "must be 32 bytes"))?;
        o.encryption = Some(EncryptionKey::from_bytes(key));
    } else if let Some(p) = v.get("passphrase") {
        let iterations = opt_u64(p, "iterations").unwrap_or(u64::from(
            bucketkeep::sync::envelope::DEFAULT_PBKDF2_ITERATIONS,
        ));
        let iterations =
            u32::try_from(iterations).map_err(|_| Error::invalid("iterations", "too large"))?;
        o.encryption = Some(EncryptionKey::from_passphrase(
            str_arg(p, "text")?.as_bytes(),
            &bytes_arg(p, "salt_b64")?,
            iterations,
        )?);
    }
    Ok(o)
}

/// JSON for a request the host must send: `{method, url, headers, body_b64}`.
pub fn request_to_json(req: &HttpRequest) -> String {
    Value::object([
        ("method", Value::from(req.method.as_str())),
        ("url", Value::from(req.url.to_string())),
        ("headers", pairs_value(req.headers.iter())),
        ("body_b64", Value::from(base64::encode(&req.body))),
    ])
    .to_json()
}

/// Parse the host's answer: `{status, headers, body_b64}` or `{error: "...", kind?: "..."}`, where
/// `kind` is a [`TransportKind`] name (`timed_out`, `refused`, ...) and defaults to `other`.
pub fn response_from_json(bytes: &[u8]) -> Result<HttpResponse> {
    let text =
        std::str::from_utf8(bytes).map_err(|_| Error::parse("host response", "not UTF-8"))?;
    let v = json::parse(text)?;
    if let Some(e) = v.get("error").and_then(Value::as_str) {
        let kind = v
            .get("kind")
            .and_then(Value::as_str)
            .map_or(TransportKind::Other, TransportKind::from_name);
        return Err(Error::transport(kind, e));
    }
    let status = u16::try_from(u64_arg(&v, "status")?)
        .map_err(|_| Error::parse("host response", "bad status"))?;
    let mut headers = Headers::new();
    for (k, val) in pairs(v.get("headers"))? {
        headers.append(k, val);
    }
    let body = match v.get("body_b64").and_then(Value::as_str) {
        Some(b) => base64::decode(b)?,
        None => Vec::new(),
    };
    Ok(HttpResponse {
        status,
        headers,
        body,
    })
}

fn response_value(resp: &HttpResponse) -> Value {
    Value::object([
        ("status", Value::from(u64::from(resp.status))),
        ("headers", pairs_value(resp.headers.iter())),
        ("body_b64", Value::from(base64::encode(&resp.body))),
    ])
}

fn error_value(e: &Error) -> Value {
    let kind = match e {
        Error::InvalidInput { .. } => "invalid_input",
        Error::Parse { .. } => "parse",
        Error::Service(_) => "service",
        Error::NotFound(_) => "not_found",
        Error::Precondition => "precondition",
        Error::NotModified => "not_modified",
        Error::Transport { .. } => "transport",
        Error::Integrity(_) => "integrity",
        Error::Crypto(_) => "crypto",
        Error::ClientIdClash(_) => "client_id_clash",
        Error::State(_) => "state",
        Error::NamespaceMismatch { .. } => "namespace_mismatch",
        Error::Unsupported(_) => "unsupported",
        Error::Conflict(_) => "conflict",
        Error::Io(_) => "io",
        Error::CursorExpired => "cursor_expired",
        Error::Cancelled => "cancelled",
        _ => "other",
    };
    let mut fields = vec![
        ("kind", Value::from(kind)),
        ("message", Value::from(e.to_string())),
    ];
    if let Some(k) = e.transport_kind() {
        fields.push(("transport_kind", Value::from(k.as_str())));
    }
    if let Error::Service(s) = e {
        fields.push(("status", Value::from(u64::from(s.status))));
        fields.push(("code", Value::from(s.code.as_str())));
        fields.push(("request_id", opt(s.request_id.as_deref())));
    }
    Value::object(fields)
}

fn entry_value(e: &Entry) -> Value {
    Value::object([
        ("path", Value::from(e.path.as_str())),
        ("kind", Value::from(e.kind.as_str())),
        ("size", Value::from(e.size)),
        ("mtime_ms", Value::from(e.mtime_ms)),
        ("mode", opt(e.mode)),
        ("target", opt(e.target.as_deref())),
        (
            "meta",
            pairs_value(e.meta.iter().map(|(k, v)| (k.as_str(), v.as_str()))),
        ),
        ("rev", Value::from(e.rev.to_string())),
        ("content_hash", opt(e.content_hash.as_deref())),
        ("moved_from", opt(e.moved_from.as_ref().map(|p| p.as_str()))),
        ("conflicted", Value::from(e.conflicted)),
    ])
}

fn revision_value(r: &Revision) -> Value {
    Value::object([
        ("rev", Value::from(r.rev.to_string())),
        ("path", Value::from(r.path.as_str())),
        (
            "parents",
            Value::Array(
                r.parents
                    .iter()
                    .map(|p| Value::from(p.to_string()))
                    .collect(),
            ),
        ),
        ("kind", Value::from(r.kind.as_str())),
        ("size", Value::from(r.size)),
        ("mtime_ms", Value::from(r.mtime_ms)),
        ("mode", opt(r.mode)),
        ("target", opt(r.target.as_deref())),
        ("content_hash", opt(r.content_hash.as_deref())),
        ("moved_from", opt(r.moved_from.as_ref().map(|p| p.as_str()))),
        ("client", Value::from(r.client.as_str())),
        ("hlc", Value::from(r.hlc.encode())),
    ])
}

fn change_value(c: &Change) -> Value {
    let from = match &c.kind {
        ChangeKind::Moved { from } => Value::from(from.as_str()),
        _ => Value::Null,
    };
    Value::object([
        ("path", Value::from(c.path.as_str())),
        ("kind", Value::from(c.kind.as_str())),
        ("from", from),
        ("rev", Value::from(c.rev.to_string())),
        (
            "previous",
            opt(c.previous.as_ref().map(ToString::to_string)),
        ),
        ("client", Value::from(c.client.as_str())),
        ("hlc", Value::from(c.hlc.encode())),
        ("origin", Value::from(c.origin.as_str())),
    ])
}

fn changes_value(changes: &[Change]) -> Value {
    Value::Array(changes.iter().map(change_value).collect())
}

fn report_value(r: &SyncReport) -> Value {
    Value::object([
        ("pulled", Value::from(r.pulled as u64)),
        ("pushed", Value::from(r.pushed as u64)),
        (
            "conflicts_resolved",
            Value::from(r.conflicts_resolved as u64),
        ),
        ("conflicts_open", Value::from(r.conflicts_open as u64)),
        (
            "skewed",
            Value::Array(r.skewed.iter().map(|c| Value::from(c.as_str())).collect()),
        ),
        (
            "gaps",
            Value::Array(
                r.gaps
                    .iter()
                    .map(|(c, s)| Value::Array(vec![Value::from(c.as_str()), Value::from(*s)]))
                    .collect(),
            ),
        ),
        (
            "skipped",
            Value::Array(
                r.skipped
                    .iter()
                    .map(|(c, s)| Value::Array(vec![Value::from(c.as_str()), Value::from(*s)]))
                    .collect(),
            ),
        ),
        ("changes", changes_value(&r.changes)),
        (
            "settled",
            Value::Array(r.settled.iter().map(settled_value).collect()),
        ),
    ])
}

fn decision_name(d: &Decision) -> &'static str {
    match d {
        Decision::Keep(_) => "keep",
        Decision::Write(_) => "write",
        Decision::Delete => "delete",
        Decision::KeepBoth => "keep_both",
        Decision::Defer => "defer",
        Decision::With(inner, _) => decision_name(inner),
    }
}

fn settled_value(s: &Settled) -> Value {
    Value::object([
        ("path", Value::from(s.path.as_str())),
        ("decision", Value::from(decision_name(&s.decision))),
        ("winner", Value::from(s.winner.as_str())),
        (
            "losers",
            Value::Array(s.losers.iter().map(|l| Value::from(l.as_str())).collect()),
        ),
    ])
}

fn put_options(args: &Value) -> Result<PutOptions> {
    let mode = match opt_u64(args, "mode") {
        Some(m) => Some(u32::try_from(m).map_err(|_| Error::invalid("mode", "too large"))?),
        None => None,
    };
    Ok(PutOptions {
        mtime_ms: opt_u64(args, "mtime_ms"),
        mode,
        meta: pairs(args.get("meta"))?,
    })
}

/// `{path, kind?, data_b64?, target?, client, hlc_ms, mtime_ms?, meta?}`; `kind` is `file`
/// (the default), `dir`, `symlink` or `tombstone`.
fn import_entry(item: &Value) -> Result<ImportEntry> {
    let content = match item.get("kind").and_then(Value::as_str).unwrap_or("file") {
        "file" => ImportContent::File(bytes_arg(item, "data_b64")?),
        "dir" => ImportContent::Dir,
        "symlink" => ImportContent::Symlink(str_arg(item, "target")?.to_string()),
        "tombstone" => ImportContent::Tombstone,
        other => {
            return Err(Error::invalid(
                "kind",
                format!("`{other}`: use file, dir, symlink or tombstone"),
            ));
        }
    };
    let hlc_ms = u64_arg(item, "hlc_ms")?;
    Ok(ImportEntry {
        path: str_arg(item, "path")?.to_string(),
        content,
        original_client: ClientId::new(str_arg(item, "client")?)?,
        hlc_ms,
        mtime_ms: opt_u64(item, "mtime_ms").unwrap_or(hlc_ms),
        meta: pairs(item.get("meta"))?,
    })
}

fn import_report_value(r: &ImportReport) -> Value {
    let (outcome, owner, expires_ms) = match &r.outcome {
        ImportOutcome::Imported => ("imported", None, None),
        ImportOutcome::AlreadyDone => ("already_done", None, None),
        ImportOutcome::InProgress { owner, expires_ms } => {
            ("in_progress", Some(owner.as_str()), Some(*expires_ms))
        }
    };
    Value::object([
        ("outcome", Value::from(outcome)),
        ("owner", opt(owner)),
        ("expires_ms", opt(expires_ms)),
        ("imported", Value::from(r.imported as u64)),
        ("skipped", Value::from(r.skipped as u64)),
        ("commits", Value::from(r.commits as u64)),
    ])
}

fn import_status_value(s: &ImportStatus) -> Value {
    match s {
        ImportStatus::NotStarted => Value::object([("state", Value::from("not_started"))]),
        ImportStatus::InProgress { owner, expires_ms } => Value::object([
            ("state", Value::from("in_progress")),
            ("owner", Value::from(owner.as_str())),
            ("expires_ms", Value::from(*expires_ms)),
        ]),
        ImportStatus::Done {
            owner,
            finished_ms,
            imported,
            skipped,
        } => Value::object([
            ("state", Value::from("done")),
            ("owner", Value::from(owner.as_str())),
            ("finished_ms", Value::from(*finished_ms)),
            ("imported", Value::from(*imported)),
            ("skipped", Value::from(*skipped)),
        ]),
    }
}

fn retention(args: &Value) -> Result<Retention> {
    let keep_last = match opt_u64(args, "keep_last") {
        Some(n) => Some(usize::try_from(n).map_err(|_| Error::invalid("keep_last", "too large"))?),
        None => None,
    };
    Ok(Retention {
        keep_last,
        keep_newer_than_ms: opt_u64(args, "keep_newer_than_ms"),
    })
}

fn done() -> Value {
    Value::object::<&str>([])
}

impl Api {
    /// An engine using `host` for HTTP and time.
    pub fn new(host: Box<dyn Host>) -> Self {
        Self {
            host,
            replicas: BTreeMap::new(),
            next: 1,
        }
    }

    /// Run one JSON request and return the JSON answer.
    pub fn call(&mut self, request: &[u8]) -> Vec<u8> {
        let answer = match self.dispatch(request) {
            Ok(result) => Value::object([("ok", Value::from(true)), ("result", result)]),
            Err(e) => Value::object([("ok", Value::from(false)), ("error", error_value(&e))]),
        };
        answer.to_json().into_bytes()
    }

    fn replica(&mut self, args: &Value) -> Result<&mut Handle> {
        let h = u64_arg(args, "handle")?;
        self.replicas
            .get_mut(&h)
            .map(|(r, _)| r)
            .ok_or_else(|| Error::invalid("handle", "no open replica has this handle"))
    }

    fn dispatch(&mut self, request: &[u8]) -> Result<Value> {
        let text =
            std::str::from_utf8(request).map_err(|_| Error::parse("request", "not UTF-8"))?;
        let req = json::parse(text)?;
        let op = str_arg(&req, "op")?;
        let empty = done();
        let args = req.get("args").unwrap_or(&empty);
        match op {
            "version" => Ok(Value::object([(
                "version",
                Value::from(env!("CARGO_PKG_VERSION")),
            )])),
            "s3.prepare" => prepare(args),
            "s3.parse" => {
                let resp = response_from_json(arg(args, "response")?.to_json().as_bytes())?;
                let in_body = args
                    .get("error_in_body")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                check_response(resp, in_body).map(|r| response_value(&r))
            }
            "namespaces" => {
                let config = config(args)?;
                let root = args
                    .get("root_prefix")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let mut s3 = S3Client::with_clock(config, self.host.transport(), self.host.clock());
                let found = bucketkeep::sync::namespaces(&mut s3, root)?;
                Ok(Value::object([(
                    "namespaces",
                    Value::Array(found.iter().map(|n| Value::from(n.as_str())).collect()),
                )]))
            }
            "replica.open" => self.open(args),
            "replica.close" => {
                let h = u64_arg(args, "handle")?;
                self.replicas
                    .remove(&h)
                    .map(|_| done())
                    .ok_or_else(|| Error::invalid("handle", "no open replica has this handle"))
            }
            "replica.export_state" => {
                let h = u64_arg(args, "handle")?;
                let (_, store) = self
                    .replicas
                    .get(&h)
                    .ok_or_else(|| Error::invalid("handle", "no open replica has this handle"))?;
                let bytes = store.snapshot().unwrap_or_default();
                Ok(Value::object([(
                    "state_b64",
                    Value::from(base64::encode(&bytes)),
                )]))
            }
            other => self.replica_op(other, args),
        }
    }

    fn open(&mut self, args: &Value) -> Result<Value> {
        let config = config(args)?;
        let opts = options(args)?;
        let mut store = MemoryStateStore::new();
        if args.get("state_b64").is_some() {
            store.save(&bytes_arg(args, "state_b64")?)?;
        }
        let s3 = S3Client::with_clock(config, self.host.transport(), self.host.clock());
        let replica = Replica::open(s3, opts, store.clone())?;
        let h = self.next;
        self.next += 1;
        self.replicas.insert(h, (replica, store));
        Ok(Value::object([("handle", Value::from(h))]))
    }

    fn replica_op(&mut self, op: &str, args: &Value) -> Result<Value> {
        let rev = |v: &Value| Value::object([("rev", Value::from(v.as_str().unwrap_or_default()))]);
        let r = match op {
            "replica.put"
            | "replica.put_many"
            | "replica.import"
            | "replica.import_status"
            | "replica.put_dir"
            | "replica.put_symlink"
            | "replica.get"
            | "replica.stat"
            | "replica.list"
            | "replica.delete"
            | "replica.rename"
            | "replica.history"
            | "replica.restore"
            | "replica.conflicts"
            | "replica.resolve"
            | "replica.pull"
            | "replica.push"
            | "replica.sync"
            | "replica.pending"
            | "replica.changes_since"
            | "replica.change_cursor"
            | "replica.clients"
            | "replica.forget_client"
            | "replica.compact"
            | "replica.gc" => self.replica(args)?,
            _ => return Err(Error::invalid("op", format!("unknown operation `{op}`"))),
        };
        Ok(match op {
            "replica.put" => {
                let id = r.put(
                    str_arg(args, "path")?,
                    &bytes_arg(args, "data_b64")?,
                    put_options(args)?,
                )?;
                rev(&Value::from(id.to_string()))
            }
            "replica.put_many" => {
                let items = arg(args, "entries")?
                    .as_array()
                    .ok_or_else(|| Error::invalid("argument", "`entries` must be an array"))?;
                let mut entries = Vec::with_capacity(items.len());
                for item in items {
                    entries.push((
                        str_arg(item, "path")?,
                        bytes_arg(item, "data_b64")?,
                        put_options(item)?,
                    ));
                }
                let ids = r.put_many(&entries)?;
                Value::object([(
                    "revs",
                    Value::Array(ids.iter().map(|i| Value::from(i.to_string())).collect()),
                )])
            }
            "replica.import" => {
                let items = arg(args, "entries")?
                    .as_array()
                    .ok_or_else(|| Error::invalid("argument", "`entries` must be an array"))?;
                let entries = items.iter().map(import_entry).collect::<Result<Vec<_>>>()?;
                import_report_value(&r.import(str_arg(args, "id")?, entries.into_iter())?)
            }
            "replica.import_status" => import_status_value(&r.import_status(str_arg(args, "id")?)?),
            "replica.put_dir" => rev(&Value::from(
                r.put_dir(str_arg(args, "path")?, put_options(args)?)?
                    .to_string(),
            )),
            "replica.put_symlink" => {
                let id = r.put_symlink(
                    str_arg(args, "path")?,
                    str_arg(args, "target")?,
                    put_options(args)?,
                )?;
                rev(&Value::from(id.to_string()))
            }
            "replica.get" => {
                let data = match args.get("rev").and_then(Value::as_str) {
                    Some(id) => r.get_revision(&RevId::parse(id)?)?,
                    None => r.get(str_arg(args, "path")?)?,
                };
                Value::object([("data_b64", Value::from(base64::encode(&data)))])
            }
            "replica.stat" => r
                .stat(str_arg(args, "path")?)
                .as_ref()
                .map_or(Value::Null, entry_value),
            "replica.list" => {
                let prefix = args.get("prefix").and_then(Value::as_str).unwrap_or("");
                Value::Array(r.list(prefix).iter().map(entry_value).collect())
            }
            "replica.delete" => {
                r.delete(str_arg(args, "path")?)?;
                done()
            }
            "replica.rename" => {
                r.rename(str_arg(args, "from")?, str_arg(args, "to")?)?;
                done()
            }
            "replica.history" => Value::Array(
                r.history(str_arg(args, "path")?)?
                    .iter()
                    .map(revision_value)
                    .collect(),
            ),
            "replica.restore" => {
                let id = r.restore(
                    str_arg(args, "path")?,
                    &RevId::parse(str_arg(args, "rev")?)?,
                )?;
                rev(&Value::from(id.to_string()))
            }
            "replica.conflicts" => Value::Array(
                r.conflicts()
                    .iter()
                    .map(|c| {
                        Value::object([
                            ("path", Value::from(c.path.as_str())),
                            (
                                "heads",
                                Value::Array(
                                    c.heads.iter().map(|h| Value::from(h.to_string())).collect(),
                                ),
                            ),
                        ])
                    })
                    .collect(),
            ),
            "replica.resolve" => {
                let choice = arg(args, "choice")?;
                let choice = if choice.as_str() == Some("keep_both") {
                    Choice::KeepBoth
                } else if let Some(id) = choice.get("keep").and_then(Value::as_str) {
                    Choice::Keep(RevId::parse(id)?)
                } else if choice.get("write_b64").is_some() {
                    Choice::Write(bytes_arg(choice, "write_b64")?)
                } else {
                    return Err(Error::invalid(
                        "choice",
                        "use {\"keep\": rev}, {\"write_b64\": data} or \"keep_both\"",
                    ));
                };
                r.resolve(str_arg(args, "path")?, choice)?;
                done()
            }
            "replica.pull" => report_value(&r.pull()?),
            "replica.push" => report_value(&r.push()?),
            "replica.sync" => report_value(&r.sync()?),
            "replica.pending" => Value::object([("pending", Value::from(r.pending() as u64))]),
            "replica.changes_since" => {
                let (changes, cursor) =
                    r.changes_since(&Cursor::parse(str_arg(args, "cursor")?)?)?;
                Value::object([
                    ("changes", changes_value(&changes)),
                    ("cursor", Value::from(cursor.as_str())),
                ])
            }
            "replica.change_cursor" => {
                Value::object([("cursor", Value::from(r.change_cursor().as_str()))])
            }
            "replica.clients" => Value::Array(
                r.clients()?
                    .iter()
                    .map(|c| {
                        Value::object([
                            ("id", Value::from(c.id.as_str())),
                            ("name", Value::from(c.info.name.as_str())),
                            ("platform", Value::from(c.info.platform.as_str())),
                            ("app_version", Value::from(c.info.app_version.as_str())),
                            ("last_seen_ms", Value::from(c.last_seen_ms)),
                            ("reads_compressed", Value::from(c.reads_compressed)),
                        ])
                    })
                    .collect(),
            ),
            "replica.forget_client" => {
                r.forget_client()?;
                done()
            }
            "replica.compact" => {
                let out = r.compact(&CompactOptions {
                    retention: retention(args)?,
                })?;
                Value::object([
                    ("snapshot_key", Value::from(out.snapshot_key)),
                    ("revisions_kept", Value::from(out.revisions_kept as u64)),
                    ("journal_deleted", Value::from(out.journal_deleted as u64)),
                    (
                        "snapshots_deleted",
                        Value::from(out.snapshots_deleted as u64),
                    ),
                ])
            }
            "replica.gc" => {
                let out = r.gc(u64_arg(args, "grace_ms")?)?;
                Value::object([
                    ("scanned", Value::from(out.scanned as u64)),
                    ("referenced", Value::from(out.referenced as u64)),
                    ("deleted", Value::from(out.deleted as u64)),
                ])
            }
            _ => return Err(Error::invalid("op", format!("unknown operation `{op}`"))),
        })
    }
}

/// Sign one request without sending it (hosts that send bytes themselves).
fn prepare(args: &Value) -> Result<Value> {
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(u64_arg(args, "now_ms")?));
    let client = S3Client::with_clock(config(args)?, NoTransport, clock);
    let r = arg(args, "request")?;
    let method = Method::parse(str_arg(r, "method")?)
        .ok_or_else(|| Error::invalid("method", "unknown HTTP method"))?;
    let raw = RawRequest {
        method,
        key: r.get("key").and_then(Value::as_str).map(str::to_string),
        query: pairs(r.get("query"))?,
        headers: pairs(r.get("headers"))?,
        body: match r.get("body_b64").and_then(Value::as_str) {
            Some(b) => base64::decode(b)?,
            None => Vec::new(),
        },
    };
    let signed = client.prepare(client.build_raw(&raw)?)?;
    json::parse(&request_to_json(&signed))
}

#[cfg(test)]
#[path = "api_test.rs"]
mod tests;
