//! `MemoryS3`: S3 semantics in a `Mutex`, reachable through [`Transport`].

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::crypto::md5;
use crate::encoding::{base64, hex, percent};
use crate::http::{Headers, HttpRequest, HttpResponse, Method, Transport};
use crate::sigv4;
use crate::time::{Clock, Timestamp};
use crate::xml::{self, Element};
use crate::{Error, Result, Secret, TransportKind};

/// What an injected fault does to the matching request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Answer with this status and S3 error code, without applying the request.
    Status(u16, &'static str),
    /// Fail with a transport error before the request reaches the store.
    DropBeforeApply,
    /// Apply the request, then lose the response (the caller sees a transport error).
    DropAfterApply,
}

/// One request as the server saw it.
#[derive(Debug, Clone)]
pub struct RecordedRequest {
    /// Method.
    pub method: Method,
    /// Decoded path (`/bucket/key`, or `/key` for virtual-host requests).
    pub path: String,
    /// Decoded query pairs.
    pub query: Vec<(String, String)>,
    /// Request headers.
    pub headers: Headers,
    /// Body length.
    pub body_len: usize,
}

type Predicate = Box<dyn Fn(&HttpRequest) -> bool + Send>;

#[derive(Debug, Clone)]
struct Object {
    data: Vec<u8>,
    etag: String,
    content_type: Option<String>,
    meta: Vec<(String, String)>,
    last_modified: u64,
    version_id: Option<String>,
    tags: Vec<(String, String)>,
    delete_marker: bool,
}

#[derive(Debug, Default)]
struct Upload {
    key: String,
    parts: BTreeMap<u32, (Vec<u8>, String)>,
    initiated: u64,
    content_type: Option<String>,
    meta: Vec<(String, String)>,
}

#[derive(Debug, Default)]
struct Bucket {
    objects: BTreeMap<String, Vec<Object>>,
    versioning: Option<String>,
    config: BTreeMap<&'static str, Vec<u8>>,
    uploads: BTreeMap<String, Upload>,
    created: u64,
}

impl Bucket {
    fn latest(&self, key: &str) -> Option<&Object> {
        self.objects
            .get(key)
            .and_then(|v| v.last())
            .filter(|o| !o.delete_marker)
    }

    fn versioned(&self) -> bool {
        self.versioning.as_deref() == Some("Enabled")
    }
}

struct State {
    buckets: BTreeMap<String, Bucket>,
    creds: Vec<(String, String)>,
    faults: Vec<(Predicate, Fault)>,
    log: Vec<RecordedRequest>,
    conditional: bool,
    min_part: usize,
    counter: u64,
}

/// An in-memory, SigV4-verifying S3-compatible server. Clones share the same store, so several
/// replicas (each holding a clone as its transport) see one bucket.
#[derive(Clone)]
pub struct MemoryS3 {
    state: Arc<Mutex<State>>,
    clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for MemoryS3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MemoryS3")
    }
}

type Resp = HttpResponse;

fn resp(status: u16, body: Vec<u8>) -> Resp {
    HttpResponse {
        status,
        headers: Headers::new(),
        body,
    }
}

fn xml_resp(status: u16, el: &Element) -> Resp {
    let mut r = resp(status, el.to_xml().into_bytes());
    r.headers.set("content-type", "application/xml");
    r
}

fn error(status: u16, code: &str, message: &str, resource: &str) -> Resp {
    let el = Element::new("Error")
        .with_child(Element::text_node("Code", code))
        .with_child(Element::text_node("Message", message))
        .with_child(Element::text_node("Resource", resource))
        .with_child(Element::text_node("RequestId", "memory-s3"));
    xml_resp(status, &el)
}

fn quoted(hex_digest: &str) -> String {
    format!("\"{hex_digest}\"")
}

fn etag_of(data: &[u8]) -> String {
    quoted(&hex::encode(&md5(data)))
}

fn iso(ms: u64) -> String {
    Timestamp::from_ms(ms).iso8601()
}

fn parse_range(spec: &str, len: usize) -> Option<(usize, usize)> {
    let r = spec.strip_prefix("bytes=")?;
    let (a, b) = r.split_once('-')?;
    let (start, end) = if a.is_empty() {
        let n: usize = b.parse().ok()?;
        if n == 0 {
            return None;
        }
        (len.saturating_sub(n), len.checked_sub(1)?)
    } else {
        let start: usize = a.parse().ok()?;
        let end = if b.is_empty() {
            len.checked_sub(1)?
        } else {
            b.parse::<usize>().ok()?.min(len.checked_sub(1)?)
        };
        (start, end)
    };
    (start <= end && start < len).then_some((start, end))
}

fn meta_from(headers: &Headers) -> Vec<(String, String)> {
    headers
        .iter()
        .filter_map(|(k, v)| {
            let lower = k.to_ascii_lowercase();
            lower
                .strip_prefix("x-amz-meta-")
                .map(|m| (m.to_string(), v.to_string()))
        })
        .collect()
}

fn object_headers(r: &mut Resp, o: &Object) {
    r.headers.set("etag", o.etag.clone());
    r.headers.set(
        "last-modified",
        Timestamp::from_ms(o.last_modified).http_date(),
    );
    r.headers.set("content-length", o.data.len().to_string());
    r.headers.set("accept-ranges", "bytes");
    if let Some(ct) = &o.content_type {
        r.headers.set("content-type", ct.clone());
    }
    if let Some(v) = &o.version_id {
        r.headers.set("x-amz-version-id", v.clone());
    }
    for (k, v) in &o.meta {
        r.headers.set(format!("x-amz-meta-{k}"), v.clone());
    }
    if !o.tags.is_empty() {
        r.headers
            .set("x-amz-tagging-count", o.tags.len().to_string());
    }
}

fn md5_ok(req: &HttpRequest) -> bool {
    match req.headers.get("content-md5") {
        None => true,
        Some(given) => base64::decode(given).is_ok_and(|d| d == md5(&req.body)),
    }
}

fn tags_from(doc: &[u8]) -> Option<Vec<(String, String)>> {
    let el = xml::parse(doc).ok()?;
    let set = el.child("TagSet")?;
    Some(
        set.children_named("Tag")
            .map(|t| {
                (
                    t.child_text("Key").unwrap_or_default(),
                    t.child_text("Value").unwrap_or_default(),
                )
            })
            .collect(),
    )
}

fn tagging_doc(tags: &[(String, String)]) -> Element {
    let mut set = Element::new("TagSet");
    for (k, v) in tags {
        set.push(
            Element::new("Tag")
                .with_child(Element::text_node("Key", k))
                .with_child(Element::text_node("Value", v)),
        );
    }
    Element::new("Tagging").with_child(set)
}

const BUCKET_CONFIGS: [(&str, &str); 5] = [
    ("tagging", "NoSuchTagSet"),
    ("policy", "NoSuchBucketPolicy"),
    ("cors", "NoSuchCORSConfiguration"),
    ("lifecycle", "NoSuchLifecycleConfiguration"),
    (
        "encryption",
        "ServerSideEncryptionConfigurationNotFoundError",
    ),
];

impl MemoryS3 {
    /// An empty server whose responses carry `clock`'s time in their `Date` header.
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        let state = State {
            buckets: BTreeMap::new(),
            creds: Vec::new(),
            faults: Vec::new(),
            log: Vec::new(),
            conditional: true,
            min_part: 5 * 1024 * 1024,
            counter: 0,
        };
        Self {
            state: Arc::new(Mutex::new(state)),
            clock,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Accept requests signed with this key pair.
    pub fn add_credentials(&self, access_key: &str, secret: &str) {
        self.lock()
            .creds
            .push((access_key.to_string(), secret.to_string()));
    }

    /// Create a bucket directly (no request).
    pub fn create_bucket(&self, name: &str) {
        let now = self.clock.now_ms();
        self.lock()
            .buckets
            .entry(name.to_string())
            .or_insert_with(|| Bucket {
                created: now,
                ..Bucket::default()
            });
    }

    /// Whether conditional writes (`If-Match` / `If-None-Match` on PUT) are honoured. Some
    /// S3-compatible servers ignore them; `false` simulates those.
    pub fn set_conditional_writes(&self, on: bool) {
        self.lock().conditional = on;
    }

    /// Minimum size of every multipart part but the last (S3: 5 MiB).
    pub fn set_min_part_size(&self, bytes: usize) {
        self.lock().min_part = bytes;
    }

    /// Apply `fault` to the next request matching `pred` (once).
    pub fn fail_next(&self, pred: impl Fn(&HttpRequest) -> bool + Send + 'static, fault: Fault) {
        self.lock().faults.push((Box::new(pred), fault));
    }

    /// Every request received so far.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.lock().log.clone()
    }

    /// Forget the request log.
    pub fn clear_requests(&self) {
        self.lock().log.clear();
    }

    /// Keys currently stored in `bucket` (latest, non-deleted versions).
    pub fn keys(&self, bucket: &str) -> Vec<String> {
        let st = self.lock();
        st.buckets
            .get(bucket)
            .map(|b| {
                b.objects
                    .keys()
                    .filter(|k| b.latest(k).is_some())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Raw bytes of the latest version of `key`.
    pub fn object(&self, bucket: &str, key: &str) -> Option<Vec<u8>> {
        self.lock()
            .buckets
            .get(bucket)
            .and_then(|b| b.latest(key))
            .map(|o| o.data.clone())
    }

    /// Overwrite an object's bytes directly, keeping its etag (to simulate bit rot).
    pub fn corrupt(&self, bucket: &str, key: &str, data: Vec<u8>) {
        if let Some(o) = self
            .lock()
            .buckets
            .get_mut(bucket)
            .and_then(|b| b.objects.get_mut(key))
            .and_then(|v| v.last_mut())
        {
            o.data = data;
        }
    }

    /// Write an object directly (no request), as a new latest version.
    pub fn insert(&self, bucket: &str, key: &str, data: Vec<u8>) {
        let now = self.clock.now_ms();
        if let Some(b) = self.lock().buckets.get_mut(bucket) {
            let o = Object {
                etag: etag_of(&data),
                data,
                content_type: None,
                meta: Vec::new(),
                last_modified: now,
                version_id: None,
                tags: Vec::new(),
                delete_marker: false,
            };
            b.objects.insert(key.to_string(), vec![o]);
        }
    }

    /// Remove an object directly (no request, no delete marker).
    pub fn remove(&self, bucket: &str, key: &str) {
        if let Some(b) = self.lock().buckets.get_mut(bucket) {
            b.objects.remove(key);
        }
    }

    /// Total bytes stored across every bucket and version (for leak checks).
    pub fn all_bytes(&self) -> Vec<u8> {
        let st = self.lock();
        let mut out = Vec::new();
        for b in st.buckets.values() {
            for (k, versions) in &b.objects {
                out.extend_from_slice(k.as_bytes());
                for o in versions {
                    out.extend_from_slice(&o.data);
                    for (mk, mv) in &o.meta {
                        out.extend_from_slice(mk.as_bytes());
                        out.extend_from_slice(mv.as_bytes());
                    }
                }
            }
        }
        out
    }
}

struct Ctx<'a> {
    req: &'a HttpRequest,
    bucket: Option<String>,
    key: String,
    now: u64,
}

impl Ctx<'_> {
    fn q(&self, name: &str) -> Option<&str> {
        self.req
            .url
            .query
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    fn has(&self, name: &str) -> bool {
        self.q(name).is_some()
    }

    fn resource(&self) -> String {
        format!("/{}/{}", self.bucket.as_deref().unwrap_or(""), self.key)
    }
}

impl Transport for MemoryS3 {
    fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse> {
        let now = self.clock.now_ms();
        let mut st = self.lock();
        st.log.push(RecordedRequest {
            method: req.method,
            path: req.url.path.clone(),
            query: req.url.query.clone(),
            headers: req.headers.clone(),
            body_len: req.body.len(),
        });
        let fault = st
            .faults
            .iter()
            .position(|(p, _)| p(req))
            .map(|i| st.faults.remove(i).1);
        let creds = st.creds.clone();
        let verified = sigv4::verify(req, |ak| {
            creds
                .iter()
                .find(|(a, _)| a == ak)
                .map(|(_, s)| Secret::from(s.as_str()))
        });
        let mut response = match (verified, fault) {
            (_, Some(Fault::DropBeforeApply)) => {
                return Err(Error::transport(
                    TransportKind::Interrupted,
                    "injected: connection reset",
                ));
            }
            (Err(e), _) => error(403, "SignatureDoesNotMatch", &e.to_string(), &req.url.path),
            (Ok(_), Some(Fault::Status(status, code))) => {
                error(status, code, "injected fault", &req.url.path)
            }
            (Ok(_), _) => {
                let (bucket, key) = route(&st, req);
                let ctx = Ctx {
                    req,
                    bucket,
                    key,
                    now,
                };
                handle(&mut st, &ctx)
            }
        };
        if fault == Some(Fault::DropAfterApply) {
            return Err(Error::transport(
                TransportKind::Interrupted,
                "injected: response lost",
            ));
        }
        st.counter += 1;
        response
            .headers
            .set("date", Timestamp::from_ms(now).http_date());
        response
            .headers
            .set("x-amz-request-id", format!("{:016X}", st.counter));
        Ok(response)
    }
}

fn route(st: &State, req: &HttpRequest) -> (Option<String>, String) {
    let path = req.url.path.strip_prefix('/').unwrap_or(&req.url.path);
    if let Some((first, rest)) = req.url.host.split_once('.')
        && rest.contains('.')
        && st.buckets.contains_key(first)
    {
        return (Some(first.to_string()), path.to_string());
    }
    match path.split_once('/') {
        Some((b, k)) => (Some(b.to_string()), k.to_string()),
        None if path.is_empty() => (None, String::new()),
        None => (Some(path.to_string()), String::new()),
    }
}

fn handle(st: &mut State, c: &Ctx<'_>) -> Resp {
    let Some(bucket_name) = c.bucket.clone() else {
        return match c.req.method {
            Method::Get => list_buckets(st),
            _ => error(405, "MethodNotAllowed", "", "/"),
        };
    };
    if c.key.is_empty()
        && c.req.method == Method::Put
        && !st.buckets.contains_key(&bucket_name)
        && c.req.url.query.is_empty()
    {
        st.buckets.insert(
            bucket_name,
            Bucket {
                created: c.now,
                ..Bucket::default()
            },
        );
        return resp(200, Vec::new());
    }
    let conditional = st.conditional;
    let min_part = st.min_part;
    let counter = st.counter;
    let Some(bucket) = st.buckets.get_mut(&bucket_name) else {
        return error(
            404,
            "NoSuchBucket",
            "The specified bucket does not exist",
            &bucket_name,
        );
    };
    let mut env = Env {
        bucket,
        name: bucket_name.clone(),
        conditional,
        min_part,
        counter,
    };
    if c.key.is_empty() {
        let r = bucket_op(&mut env, c);
        if r.status == 204 && c.req.method == Method::Delete && c.req.url.query.is_empty() {
            st.buckets.remove(&bucket_name);
        }
        r
    } else {
        let r = object_op(&mut env, c);
        st.counter = env.counter;
        r
    }
}

struct Env<'a> {
    bucket: &'a mut Bucket,
    name: String,
    conditional: bool,
    min_part: usize,
    counter: u64,
}

impl Env<'_> {
    fn next_id(&mut self, prefix: &str) -> String {
        self.counter += 1;
        format!("{prefix}{:016}", self.counter)
    }
}

fn list_buckets(st: &State) -> Resp {
    let mut buckets = Element::new("Buckets");
    for (name, b) in &st.buckets {
        buckets.push(
            Element::new("Bucket")
                .with_child(Element::text_node("Name", name))
                .with_child(Element::text_node("CreationDate", iso(b.created))),
        );
    }
    xml_resp(
        200,
        &Element::new("ListAllMyBucketsResult")
            .with_child(Element::new("Owner").with_child(Element::text_node("ID", "memory-s3")))
            .with_child(buckets),
    )
}

fn bucket_op(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    let res = format!("/{}", env.name);
    for (sub, missing) in BUCKET_CONFIGS {
        if c.has(sub) {
            return match c.req.method {
                Method::Put => {
                    env.bucket.config.insert(sub, c.req.body.clone());
                    resp(if sub == "policy" { 204 } else { 200 }, Vec::new())
                }
                Method::Get => match env.bucket.config.get(sub) {
                    Some(doc) => {
                        let mut r = resp(200, doc.clone());
                        r.headers.set(
                            "content-type",
                            if sub == "policy" {
                                "application/json"
                            } else {
                                "application/xml"
                            },
                        );
                        r
                    }
                    None => error(404, missing, "The configuration does not exist", &res),
                },
                Method::Delete => {
                    env.bucket.config.remove(sub);
                    resp(204, Vec::new())
                }
                _ => error(405, "MethodNotAllowed", "", &res),
            };
        }
    }
    match c.req.method {
        Method::Head => resp(200, Vec::new()),
        Method::Put if c.has("versioning") => {
            let status = xml::parse(&c.req.body)
                .ok()
                .and_then(|e| e.child_text("Status"));
            match status.as_deref() {
                Some(s @ ("Enabled" | "Suspended")) => {
                    env.bucket.versioning = Some(s.to_string());
                    resp(200, Vec::new())
                }
                _ => error(400, "MalformedXML", "bad versioning document", &res),
            }
        }
        Method::Put if c.has("acl") => resp(200, Vec::new()),
        Method::Put => error(409, "BucketAlreadyOwnedByYou", "", &res),
        Method::Get if c.has("location") => xml_resp(200, &Element::new("LocationConstraint")),
        Method::Get if c.has("versioning") => {
            let mut el = Element::new("VersioningConfiguration");
            if let Some(s) = &env.bucket.versioning {
                el.push(Element::text_node("Status", s));
            }
            xml_resp(200, &el)
        }
        Method::Get if c.has("acl") => xml_resp(200, &acl_doc()),
        Method::Get if c.has("versions") => list_versions(env, c),
        Method::Get if c.has("uploads") => list_uploads(env, c),
        Method::Get => list_objects(env, c),
        Method::Post if c.has("delete") => delete_objects(env, c),
        Method::Delete => {
            if env.bucket.objects.is_empty() {
                resp(204, Vec::new())
            } else {
                error(
                    409,
                    "BucketNotEmpty",
                    "The bucket you tried to delete is not empty",
                    &res,
                )
            }
        }
        Method::Post => error(405, "MethodNotAllowed", "", &res),
    }
}

fn acl_doc() -> Element {
    let owner = Element::new("Owner").with_child(Element::text_node("ID", "memory-s3"));
    let grant = Element::new("Grant")
        .with_child(
            Element::new("Grantee")
                .with_attr("xmlns:xsi", "http://www.w3.org/2001/XMLSchema-instance")
                .with_attr("xsi:type", "CanonicalUser")
                .with_child(Element::text_node("ID", "memory-s3")),
        )
        .with_child(Element::text_node("Permission", "FULL_CONTROL"));
    Element::new("AccessControlPolicy")
        .with_child(owner)
        .with_child(Element::new("AccessControlList").with_child(grant))
}

/// A key or prefix as listed: URL-encoded like AWS (space as `+`) when the request asked for
/// `encoding-type=url`.
fn listed(c: &Ctx<'_>, text: &str) -> String {
    if c.q("encoding-type") == Some("url") {
        percent::encode(text, true).replace("%20", "+")
    } else {
        text.to_string()
    }
}

fn list_objects(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    let v2 = c.q("list-type") == Some("2");
    let prefix = c.q("prefix").unwrap_or("");
    let delimiter = c.q("delimiter").filter(|d| !d.is_empty());
    let max_keys: usize = c
        .q("max-keys")
        .and_then(|m| m.parse().ok())
        .unwrap_or(1000)
        .min(1000);
    let after = if v2 {
        match c.q("continuation-token") {
            Some(t) => match base64::decode_url(t)
                .ok()
                .and_then(|b| String::from_utf8(b).ok())
            {
                Some(k) => k,
                None => return error(400, "InvalidArgument", "bad continuation token", &env.name),
            },
            None => c.q("start-after").unwrap_or("").to_string(),
        }
    } else {
        c.q("marker").unwrap_or("").to_string()
    };
    let mut contents = Vec::new();
    let mut prefixes: Vec<String> = Vec::new();
    let mut last = String::new();
    let mut truncated = false;
    for (key, versions) in env.bucket.objects.range::<str, _>((
        std::ops::Bound::Excluded(after.as_str()),
        std::ops::Bound::Unbounded,
    )) {
        let Some(o) = versions.last().filter(|o| !o.delete_marker) else {
            continue;
        };
        if !key.starts_with(prefix) {
            continue;
        }
        let grouped = delimiter.and_then(|d| {
            key[prefix.len()..]
                .find(d)
                .map(|i| key[..prefix.len() + i + d.len()].to_string())
        });
        if let Some(p) = &grouped
            && prefixes.last() == Some(p)
        {
            last = key.clone();
            continue;
        }
        if contents.len() + prefixes.len() == max_keys {
            truncated = true;
            break;
        }
        last = key.clone();
        match grouped {
            Some(p) => prefixes.push(p),
            None => contents.push((key.clone(), o.clone())),
        }
    }
    // A run of keys under the last common prefix may continue past the page; skip to its end.
    if let (Some(p), true) = (prefixes.last(), truncated)
        && last.starts_with(p.as_str())
    {
        last = format!("{p}\u{10FFFF}");
    }
    let mut el = Element::new("ListBucketResult")
        .with_attr("xmlns", "http://s3.amazonaws.com/doc/2006-03-01/")
        .with_child(Element::text_node("Name", env.name.clone()))
        .with_child(Element::text_node("Prefix", listed(c, prefix)))
        .with_child(Element::text_node("MaxKeys", max_keys.to_string()))
        .with_child(Element::text_node("IsTruncated", truncated.to_string()));
    if let Some(d) = delimiter {
        el.push(Element::text_node("Delimiter", listed(c, d)));
    }
    if c.q("encoding-type") == Some("url") {
        el.push(Element::text_node("EncodingType", "url"));
    }
    if v2 {
        el.push(Element::text_node(
            "KeyCount",
            (contents.len() + prefixes.len()).to_string(),
        ));
        if let Some(t) = c.q("continuation-token") {
            el.push(Element::text_node("ContinuationToken", t));
        }
        if let Some(sa) = c.q("start-after") {
            el.push(Element::text_node("StartAfter", sa));
        }
        if truncated {
            el.push(Element::text_node(
                "NextContinuationToken",
                base64::encode_url(last.as_bytes()),
            ));
        }
    } else {
        el.push(Element::text_node("Marker", after));
        if truncated && delimiter.is_some() {
            el.push(Element::text_node("NextMarker", last));
        }
    }
    for (key, o) in contents {
        el.push(
            Element::new("Contents")
                .with_child(Element::text_node("Key", listed(c, &key)))
                .with_child(Element::text_node("LastModified", iso(o.last_modified)))
                .with_child(Element::text_node("ETag", o.etag))
                .with_child(Element::text_node("Size", o.data.len().to_string()))
                .with_child(Element::text_node("StorageClass", "STANDARD")),
        );
    }
    for p in prefixes {
        el.push(
            Element::new("CommonPrefixes").with_child(Element::text_node("Prefix", listed(c, &p))),
        );
    }
    xml_resp(200, &el)
}

fn list_versions(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    let prefix = c.q("prefix").unwrap_or("");
    let max_keys: usize = c
        .q("max-keys")
        .and_then(|m| m.parse().ok())
        .unwrap_or(1000)
        .min(1000);
    let key_marker = c.q("key-marker").unwrap_or("");
    let vid_marker = c.q("version-id-marker").unwrap_or("");
    let mut entries = Vec::new();
    for (key, versions) in &env.bucket.objects {
        if !key.starts_with(prefix) {
            continue;
        }
        for (i, o) in versions.iter().enumerate().rev() {
            entries.push((key.clone(), o.clone(), i + 1 == versions.len()));
        }
    }
    let start = if key_marker.is_empty() {
        0
    } else {
        entries
            .iter()
            .position(|(k, o, _)| {
                k.as_str() > key_marker
                    || (k == key_marker
                        && !vid_marker.is_empty()
                        && o.version_id.as_deref().unwrap_or("null") < vid_marker)
            })
            .unwrap_or(entries.len())
    };
    let page: Vec<_> = entries.iter().skip(start).take(max_keys).collect();
    let truncated = start + page.len() < entries.len();
    let mut el = Element::new("ListVersionsResult")
        .with_child(Element::text_node("Name", env.name.clone()))
        .with_child(Element::text_node("Prefix", prefix))
        .with_child(Element::text_node("MaxKeys", max_keys.to_string()))
        .with_child(Element::text_node("IsTruncated", truncated.to_string()));
    if truncated && let Some((k, o, _)) = page.last() {
        el.push(Element::text_node("NextKeyMarker", k.clone()));
        el.push(Element::text_node(
            "NextVersionIdMarker",
            o.version_id.clone().unwrap_or_else(|| "null".into()),
        ));
    }
    for (key, o, latest) in page {
        let vid = o.version_id.clone().unwrap_or_else(|| "null".into());
        let mut v = Element::new(if o.delete_marker {
            "DeleteMarker"
        } else {
            "Version"
        })
        .with_child(Element::text_node("Key", key.clone()))
        .with_child(Element::text_node("VersionId", vid))
        .with_child(Element::text_node("IsLatest", latest.to_string()))
        .with_child(Element::text_node("LastModified", iso(o.last_modified)));
        if !o.delete_marker {
            v.push(Element::text_node("ETag", o.etag.clone()));
            v.push(Element::text_node("Size", o.data.len().to_string()));
        }
        el.push(v);
    }
    xml_resp(200, &el)
}

fn list_uploads(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    let prefix = c.q("prefix").unwrap_or("");
    let mut el = Element::new("ListMultipartUploadsResult")
        .with_child(Element::text_node("Bucket", env.name.clone()))
        .with_child(Element::text_node("IsTruncated", "false"));
    for (id, u) in &env.bucket.uploads {
        if u.key.starts_with(prefix) {
            el.push(
                Element::new("Upload")
                    .with_child(Element::text_node("Key", u.key.clone()))
                    .with_child(Element::text_node("UploadId", id.clone()))
                    .with_child(Element::text_node("Initiated", iso(u.initiated))),
            );
        }
    }
    xml_resp(200, &el)
}

fn delete_key(
    env: &mut Env<'_>,
    key: &str,
    version: Option<&str>,
    now: u64,
) -> (Option<String>, bool) {
    if let Some(v) = version {
        if let Some(versions) = env.bucket.objects.get_mut(key) {
            versions.retain(|o| o.version_id.as_deref().unwrap_or("null") != v);
            if versions.is_empty() {
                env.bucket.objects.remove(key);
            }
        }
        return (Some(v.to_string()), false);
    }
    if env.bucket.versioned() {
        let id = env.next_id("v");
        let marker = Object {
            data: Vec::new(),
            etag: String::new(),
            content_type: None,
            meta: Vec::new(),
            last_modified: now,
            version_id: Some(id.clone()),
            tags: Vec::new(),
            delete_marker: true,
        };
        env.bucket
            .objects
            .entry(key.to_string())
            .or_default()
            .push(marker);
        (Some(id), true)
    } else {
        env.bucket.objects.remove(key);
        (None, false)
    }
}

fn delete_objects(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    let res = format!("/{}", env.name);
    if !c.req.headers.contains("content-md5")
        && !c
            .req
            .headers
            .iter()
            .any(|(k, _)| k.to_ascii_lowercase().starts_with("x-amz-checksum-"))
    {
        return error(
            400,
            "InvalidRequest",
            "Missing required header for this request: Content-MD5",
            &res,
        );
    }
    if !md5_ok(c.req) {
        return error(
            400,
            "BadDigest",
            "The Content-MD5 you specified did not match",
            &res,
        );
    }
    let Ok(doc) = xml::parse(&c.req.body) else {
        return error(400, "MalformedXML", "", &res);
    };
    let quiet = doc.child_text("Quiet").as_deref() == Some("true");
    let objects: Vec<_> = doc
        .children_named("Object")
        .map(|o| {
            (
                o.child_text("Key").unwrap_or_default(),
                o.child_text("VersionId"),
            )
        })
        .collect();
    if objects.len() > 1000 {
        return error(400, "MalformedXML", "more than 1000 keys", &res);
    }
    let mut out = Element::new("DeleteResult");
    for (key, version) in objects {
        let (vid, marker) = delete_key(env, &key, version.as_deref(), c.now);
        if !quiet {
            let mut d = Element::new("Deleted").with_child(Element::text_node("Key", key));
            if let Some(v) = vid {
                d.push(Element::text_node(
                    if marker {
                        "DeleteMarkerVersionId"
                    } else {
                        "VersionId"
                    },
                    v,
                ));
            }
            if marker {
                d.push(Element::text_node("DeleteMarker", "true"));
            }
            out.push(d);
        }
    }
    xml_resp(200, &out)
}

fn object_op(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    let res = c.resource();
    let key = c.key.as_str();
    match c.req.method {
        Method::Post if c.has("uploads") => {
            let id = env.next_id("upload-");
            env.bucket.uploads.insert(
                id.clone(),
                Upload {
                    key: key.to_string(),
                    initiated: c.now,
                    content_type: c.req.headers.get("content-type").map(str::to_string),
                    meta: meta_from(&c.req.headers),
                    ..Upload::default()
                },
            );
            xml_resp(
                200,
                &Element::new("InitiateMultipartUploadResult")
                    .with_child(Element::text_node("Bucket", env.name.clone()))
                    .with_child(Element::text_node("Key", key))
                    .with_child(Element::text_node("UploadId", id)),
            )
        }
        Method::Post if c.has("uploadId") => complete_upload(env, c),
        Method::Put if c.has("uploadId") => upload_part(env, c),
        Method::Delete if c.has("uploadId") => {
            let id = c.q("uploadId").unwrap_or("");
            match env.bucket.uploads.remove(id) {
                Some(_) => resp(204, Vec::new()),
                None => error(404, "NoSuchUpload", "", &res),
            }
        }
        Method::Get if c.has("uploadId") => {
            let id = c.q("uploadId").unwrap_or("");
            let Some(u) = env.bucket.uploads.get(id) else {
                return error(404, "NoSuchUpload", "", &res);
            };
            let mut el = Element::new("ListPartsResult")
                .with_child(Element::text_node("Bucket", env.name.clone()))
                .with_child(Element::text_node("Key", key))
                .with_child(Element::text_node("UploadId", id))
                .with_child(Element::text_node("IsTruncated", "false"));
            for (n, (data, etag)) in &u.parts {
                el.push(
                    Element::new("Part")
                        .with_child(Element::text_node("PartNumber", n.to_string()))
                        .with_child(Element::text_node("ETag", etag.clone()))
                        .with_child(Element::text_node("Size", data.len().to_string())),
                );
            }
            xml_resp(200, &el)
        }
        Method::Put if c.has("tagging") => {
            let Some(tags) = tags_from(&c.req.body) else {
                return error(400, "MalformedXML", "", &res);
            };
            match env
                .bucket
                .objects
                .get_mut(key)
                .and_then(|v| v.last_mut())
                .filter(|o| !o.delete_marker)
            {
                Some(o) => {
                    o.tags = tags;
                    resp(200, Vec::new())
                }
                None => error(404, "NoSuchKey", "", &res),
            }
        }
        Method::Get if c.has("tagging") => match env.bucket.latest(key) {
            Some(o) => xml_resp(200, &tagging_doc(&o.tags)),
            None => error(404, "NoSuchKey", "", &res),
        },
        Method::Delete if c.has("tagging") => {
            if let Some(o) = env.bucket.objects.get_mut(key).and_then(|v| v.last_mut()) {
                o.tags.clear();
            }
            resp(204, Vec::new())
        }
        Method::Put if c.has("acl") => resp(200, Vec::new()),
        Method::Get if c.has("acl") => xml_resp(200, &acl_doc()),
        Method::Get if c.has("attributes") => match env.bucket.latest(key) {
            Some(o) => xml_resp(
                200,
                &Element::new("GetObjectAttributesResponse")
                    .with_child(Element::text_node("ETag", o.etag.trim_matches('"')))
                    .with_child(Element::text_node("ObjectSize", o.data.len().to_string()))
                    .with_child(Element::text_node("StorageClass", "STANDARD")),
            ),
            None => error(404, "NoSuchKey", "", &res),
        },
        Method::Put if c.req.headers.contains("x-amz-copy-source") => copy_object(env, c),
        Method::Put => put_object(env, c),
        Method::Get | Method::Head => get_object(env, c),
        Method::Delete => {
            let (vid, marker) = delete_key(env, key, c.q("versionId"), c.now);
            let mut r = resp(204, Vec::new());
            if let Some(v) = vid {
                r.headers.set("x-amz-version-id", v);
            }
            if marker {
                r.headers.set("x-amz-delete-marker", "true");
            }
            r
        }
        Method::Post => error(405, "MethodNotAllowed", "", &res),
    }
}

fn precondition(env: &Env<'_>, c: &Ctx<'_>) -> Option<Resp> {
    if !env.conditional {
        return None;
    }
    let current = env.bucket.latest(&c.key);
    if c.req.headers.get("if-none-match") == Some("*") && current.is_some() {
        return Some(error(
            412,
            "PreconditionFailed",
            "At least one of the pre-conditions you specified did not hold",
            &c.resource(),
        ));
    }
    if let Some(want) = c.req.headers.get("if-match")
        && current.map(|o| o.etag.as_str()) != Some(want)
    {
        return Some(error(
            412,
            "PreconditionFailed",
            "At least one of the pre-conditions you specified did not hold",
            &c.resource(),
        ));
    }
    None
}

fn store(env: &mut Env<'_>, key: &str, mut o: Object) -> Object {
    if env.bucket.versioned() {
        o.version_id = Some(env.next_id("v"));
        env.bucket
            .objects
            .entry(key.to_string())
            .or_default()
            .push(o.clone());
    } else {
        env.bucket.objects.insert(key.to_string(), vec![o.clone()]);
    }
    o
}

fn put_object(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    if !md5_ok(c.req) {
        return error(
            400,
            "BadDigest",
            "The Content-MD5 you specified did not match what we received",
            &c.resource(),
        );
    }
    if let Some(r) = precondition(env, c) {
        return r;
    }
    let tags = c
        .req
        .headers
        .get("x-amz-tagging")
        .map(|t| {
            t.split('&')
                .filter_map(|kv| {
                    kv.split_once('=').map(|(k, v)| {
                        (
                            percent::decode(k).unwrap_or_default(),
                            percent::decode(v).unwrap_or_default(),
                        )
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    let o = Object {
        data: c.req.body.clone(),
        etag: etag_of(&c.req.body),
        content_type: c.req.headers.get("content-type").map(str::to_string),
        meta: meta_from(&c.req.headers),
        last_modified: c.now,
        version_id: None,
        tags,
        delete_marker: false,
    };
    let o = store(env, &c.key, o);
    let mut r = resp(200, Vec::new());
    r.headers.set("etag", o.etag);
    if let Some(v) = o.version_id {
        r.headers.set("x-amz-version-id", v);
    }
    r
}

fn copy_source(env: &Env<'_>, c: &Ctx<'_>) -> core::result::Result<Object, Resp> {
    let raw = c.req.headers.get("x-amz-copy-source").unwrap_or("");
    let decoded = percent::decode(raw).unwrap_or_default();
    let (path, version) = decoded
        .split_once("?versionId=")
        .map_or((decoded.as_str(), None), |(p, v)| (p, Some(v)));
    let path = path.strip_prefix('/').unwrap_or(path);
    let Some((src_bucket, src_key)) = path.split_once('/') else {
        return Err(error(
            400,
            "InvalidArgument",
            "bad x-amz-copy-source",
            &c.resource(),
        ));
    };
    if src_bucket != env.name {
        return Err(error(
            501,
            "NotImplemented",
            "cross-bucket copy is not simulated",
            &c.resource(),
        ));
    }
    let found = match version {
        Some(v) => env
            .bucket
            .objects
            .get(src_key)
            .and_then(|vs| vs.iter().find(|o| o.version_id.as_deref() == Some(v))),
        None => env.bucket.latest(src_key),
    };
    let Some(src) = found.filter(|o| !o.delete_marker).cloned() else {
        return Err(error(404, "NoSuchKey", "", &format!("/{path}")));
    };
    if let Some(want) = c.req.headers.get("x-amz-copy-source-if-match")
        && want != src.etag
    {
        return Err(error(412, "PreconditionFailed", "", &c.resource()));
    }
    Ok(src)
}

fn copy_object(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    let src = match copy_source(env, c) {
        Ok(s) => s,
        Err(r) => return r,
    };
    if let Some(r) = precondition(env, c) {
        return r;
    }
    let replace = c.req.headers.get("x-amz-metadata-directive") == Some("REPLACE");
    let o = Object {
        data: src.data.clone(),
        etag: src.etag.clone(),
        content_type: if replace {
            c.req.headers.get("content-type").map(str::to_string)
        } else {
            src.content_type.clone()
        },
        meta: if replace {
            meta_from(&c.req.headers)
        } else {
            src.meta.clone()
        },
        last_modified: c.now,
        version_id: None,
        tags: src.tags.clone(),
        delete_marker: false,
    };
    let o = store(env, &c.key, o);
    let mut r = xml_resp(
        200,
        &Element::new("CopyObjectResult")
            .with_child(Element::text_node("LastModified", iso(o.last_modified)))
            .with_child(Element::text_node("ETag", o.etag.clone())),
    );
    if let Some(v) = o.version_id {
        r.headers.set("x-amz-version-id", v);
    }
    r
}

fn get_object(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    let res = c.resource();
    let found = match c.q("versionId") {
        Some(v) => env.bucket.objects.get(&c.key).and_then(|vs| {
            vs.iter()
                .find(|o| o.version_id.as_deref().unwrap_or("null") == v)
        }),
        None => env.bucket.objects.get(&c.key).and_then(|vs| vs.last()),
    };
    let o = match found {
        Some(o) if o.delete_marker => {
            let mut r = error(404, "NoSuchKey", "The specified key does not exist.", &res);
            r.headers.set("x-amz-delete-marker", "true");
            return r;
        }
        Some(o) => o.clone(),
        None => {
            let r = error(404, "NoSuchKey", "The specified key does not exist.", &res);
            return if c.req.method == Method::Head {
                resp(404, Vec::new())
            } else {
                r
            };
        }
    };
    if let Some(want) = c.req.headers.get("if-match")
        && want != o.etag
    {
        return error(412, "PreconditionFailed", "", &res);
    }
    if c.req.headers.get("if-none-match") == Some(o.etag.as_str()) {
        let mut r = resp(304, Vec::new());
        r.headers.set("etag", o.etag);
        return r;
    }
    let mut r = resp(200, o.data.clone());
    object_headers(&mut r, &o);
    if let Some(range) = c.req.headers.get("range") {
        match parse_range(range, o.data.len()) {
            Some((a, b)) => {
                r.status = 206;
                r.body = o.data[a..=b].to_vec();
                r.headers.set("content-length", r.body.len().to_string());
                r.headers
                    .set("content-range", format!("bytes {a}-{b}/{}", o.data.len()));
            }
            None => {
                return error(
                    416,
                    "InvalidRange",
                    "The requested range is not satisfiable",
                    &res,
                );
            }
        }
    }
    if c.req.method == Method::Head {
        r.body.clear();
    }
    r
}

fn upload_part(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    let res = c.resource();
    let id = c.q("uploadId").unwrap_or("").to_string();
    let Some(n) = c
        .q("partNumber")
        .and_then(|n| n.parse::<u32>().ok())
        .filter(|n| (1..=10_000).contains(n))
    else {
        return error(
            400,
            "InvalidArgument",
            "Part number must be an integer between 1 and 10000",
            &res,
        );
    };
    if !env.bucket.uploads.contains_key(&id) {
        return error(404, "NoSuchUpload", "", &res);
    }
    let data = if c.req.headers.contains("x-amz-copy-source") {
        let src = match copy_source(env, c) {
            Ok(s) => s,
            Err(r) => return r,
        };
        match c.req.headers.get("x-amz-copy-source-range") {
            Some(range) => match parse_range(range, src.data.len()) {
                Some((a, b)) => src.data[a..=b].to_vec(),
                None => return error(416, "InvalidRange", "", &res),
            },
            None => src.data,
        }
    } else {
        if !md5_ok(c.req) {
            return error(400, "BadDigest", "", &res);
        }
        c.req.body.clone()
    };
    let etag = etag_of(&data);
    let copy = c.req.headers.contains("x-amz-copy-source");
    if let Some(u) = env.bucket.uploads.get_mut(&id) {
        u.parts.insert(n, (data, etag.clone()));
    }
    if copy {
        return xml_resp(
            200,
            &Element::new("CopyPartResult")
                .with_child(Element::text_node("LastModified", iso(c.now)))
                .with_child(Element::text_node("ETag", etag)),
        );
    }
    let mut r = resp(200, Vec::new());
    r.headers.set("etag", etag);
    r
}

fn complete_upload(env: &mut Env<'_>, c: &Ctx<'_>) -> Resp {
    let res = c.resource();
    let id = c.q("uploadId").unwrap_or("").to_string();
    let Ok(doc) = xml::parse(&c.req.body) else {
        return error(400, "MalformedXML", "", &res);
    };
    let Some(upload) = env.bucket.uploads.get(&id) else {
        return error(404, "NoSuchUpload", "", &res);
    };
    let listed: Vec<(u32, String)> = doc
        .children_named("Part")
        .map(|p| {
            (
                p.child_text("PartNumber")
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(0),
                p.child_text("ETag").unwrap_or_default(),
            )
        })
        .collect();
    if listed.is_empty() {
        return error(400, "MalformedXML", "no parts", &res);
    }
    if listed.windows(2).any(|w| w[0].0 >= w[1].0) {
        return error(
            400,
            "InvalidPartOrder",
            "The list of parts was not in ascending order",
            &res,
        );
    }
    let mut data = Vec::new();
    let mut digests = Vec::new();
    for (i, (n, etag)) in listed.iter().enumerate() {
        let Some((bytes, stored)) = upload.parts.get(n) else {
            return error(
                400,
                "InvalidPart",
                "One or more of the specified parts could not be found",
                &res,
            );
        };
        if stored.trim_matches('"') != etag.trim_matches('"') {
            return error(400, "InvalidPart", "etag mismatch", &res);
        }
        if i + 1 < listed.len() && bytes.len() < env.min_part {
            return error(
                400,
                "EntityTooSmall",
                "Your proposed upload is smaller than the minimum allowed object size",
                &res,
            );
        }
        data.extend_from_slice(bytes);
        digests.extend_from_slice(&md5(bytes));
    }
    let etag = format!("\"{}-{}\"", hex::encode(&md5(&digests)), listed.len());
    let (content_type, meta, key) = (
        upload.content_type.clone(),
        upload.meta.clone(),
        upload.key.clone(),
    );
    env.bucket.uploads.remove(&id);
    let o = Object {
        data,
        etag: etag.clone(),
        content_type,
        meta,
        last_modified: c.now,
        version_id: None,
        tags: Vec::new(),
        delete_marker: false,
    };
    let o = store(env, &key, o);
    let mut r = xml_resp(
        200,
        &Element::new("CompleteMultipartUploadResult")
            .with_child(Element::text_node(
                "Location",
                format!("http://memory-s3/{}/{key}", env.name),
            ))
            .with_child(Element::text_node("Bucket", env.name.clone()))
            .with_child(Element::text_node("Key", key))
            .with_child(Element::text_node("ETag", etag)),
    );
    if let Some(v) = o.version_id {
        r.headers.set("x-amz-version-id", v);
    }
    r
}

#[cfg(test)]
#[path = "memory_s3_test.rs"]
mod tests;
