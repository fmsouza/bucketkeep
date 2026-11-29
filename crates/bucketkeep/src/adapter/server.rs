//! `S3Adapter`: the S3 protocol, answered from an [`ObjectBackend`].

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::backend::{
    BackendError, BackendResult, Found, ListedObject, ObjectAttrs, ObjectBackend, ObjectInfo,
    PutRequest, Stored, StoredObject,
};
use crate::crypto::md5;
use crate::encoding::{base64, percent};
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

/// How many keys the adapter asks a backend for at a time while paging a listing.
const LIST_PAGE: usize = 1000;

struct State<B> {
    backend: B,
    creds: Vec<(String, String)>,
    verify: bool,
    faults: Vec<(Predicate, Fault)>,
    record: bool,
    log: Vec<RecordedRequest>,
    conditional: bool,
    min_part: usize,
    counter: u64,
}

/// An S3 server over any [`ObjectBackend`]: it implements [`Transport`] by parsing each request
/// [`S3Client`](crate::s3::S3Client) builds and answering it as S3 would (listings with prefixes,
/// delimiters and continuation tokens, conditional writes, multipart uploads, range reads, S3
/// error documents), keeping the objects in the backend.
///
/// Clones share one backend, so several replicas (each holding a clone as its transport) see one
/// bucket. The adapter serialises the requests of its clones; adapters made separately over the
/// same storage (another process, another thread) rely on the backend for atomicity.
///
/// Signatures are not checked unless [`set_verify_signatures`](Self::set_verify_signatures) is
/// on; then every request must be signed with a key pair given to
/// [`add_credentials`](Self::add_credentials).
pub struct S3Adapter<B> {
    state: Arc<Mutex<State<B>>>,
    clock: Arc<dyn Clock>,
}

impl<B> Clone for S3Adapter<B> {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
            clock: Arc::clone(&self.clock),
        }
    }
}

impl<B> std::fmt::Debug for S3Adapter<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("S3Adapter")
    }
}

type Resp = HttpResponse;
type Reply = core::result::Result<Resp, Resp>;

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
        .with_child(Element::text_node("RequestId", "s3-adapter"));
    xml_resp(status, &el)
}

/// The error response for a failed backend call.
fn fail<'a>(resource: &'a str) -> impl Fn(BackendError) -> Resp + 'a {
    move |e| error(e.status, e.code, &e.message, resource)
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

fn attrs_from(headers: &Headers) -> ObjectAttrs {
    ObjectAttrs {
        content_type: headers.get("content-type").map(str::to_string),
        meta: meta_from(headers),
        tags: headers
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
            .unwrap_or_default(),
    }
}

fn object_headers(r: &mut Resp, info: &ObjectInfo) {
    r.headers.set("etag", info.etag.clone());
    r.headers.set(
        "last-modified",
        Timestamp::from_ms(info.last_modified_ms).http_date(),
    );
    r.headers.set("content-length", info.size.to_string());
    r.headers.set("accept-ranges", "bytes");
    if let Some(ct) = &info.attrs.content_type {
        r.headers.set("content-type", ct.clone());
    }
    if let Some(v) = &info.version_id {
        r.headers.set("x-amz-version-id", v.clone());
    }
    for (k, v) in &info.attrs.meta {
        r.headers.set(format!("x-amz-meta-{k}"), v.clone());
    }
    if !info.attrs.tags.is_empty() {
        r.headers
            .set("x-amz-tagging-count", info.attrs.tags.len().to_string());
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

impl<B: ObjectBackend> S3Adapter<B> {
    /// An adapter over `backend`, whose responses carry `clock`'s time in their `Date` header
    /// and whose new objects are stamped with it. Requests are not signature-checked and not
    /// recorded; see [`set_verify_signatures`](Self::set_verify_signatures) and
    /// [`record_requests`](Self::record_requests).
    pub fn with_backend(backend: B, clock: Arc<dyn Clock>) -> Self {
        let state = State {
            backend,
            creds: Vec::new(),
            verify: false,
            faults: Vec::new(),
            record: false,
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

    fn lock(&self) -> MutexGuard<'_, State<B>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Run `f` on the backend (serialised with the adapter's requests).
    pub fn with_backend_mut<R>(&self, f: impl FnOnce(&mut B) -> R) -> R {
        f(&mut self.lock().backend)
    }

    /// Accept requests signed with this key pair (and, with
    /// [`set_verify_signatures`](Self::set_verify_signatures), only those).
    pub fn add_credentials(&self, access_key: &str, secret: &str) {
        self.lock()
            .creds
            .push((access_key.to_string(), secret.to_string()));
    }

    /// Whether to verify the SigV4 signature of every request against the credentials given to
    /// [`add_credentials`](Self::add_credentials), answering `403` otherwise. Off, any request
    /// is served (the adapter is then only as private as whatever hands it requests).
    pub fn set_verify_signatures(&self, on: bool) {
        self.lock().verify = on;
    }

    /// Create a bucket directly (no request); `false` when it already existed.
    pub fn try_create_bucket(&self, name: &str) -> BackendResult<bool> {
        let now = self.clock.now_ms();
        self.lock().backend.create_bucket(name, now)
    }

    /// Create a bucket directly, ignoring a failure (use [`try_create_bucket`](Self::try_create_bucket)
    /// to see it).
    pub fn create_bucket(&self, name: &str) {
        let _ = self.try_create_bucket(name);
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

    /// Whether to keep a log of every request, for [`requests`](Self::requests). Off by default:
    /// the log grows without bound.
    pub fn record_requests(&self, on: bool) {
        let mut st = self.lock();
        st.record = on;
        if !on {
            st.log.clear();
        }
    }

    /// Every request received since recording was turned on.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.lock().log.clone()
    }

    /// Forget the request log.
    pub fn clear_requests(&self) {
        self.lock().log.clear();
    }

    /// Keys currently stored in `bucket` (latest, non-deleted versions), in byte order.
    pub fn keys(&self, bucket: &str) -> Vec<String> {
        let mut st = self.lock();
        let mut keys: Vec<String> = Vec::new();
        loop {
            let after = keys.last().cloned().unwrap_or_default();
            let Ok(page) = st.backend.list(bucket, "", &after, LIST_PAGE) else {
                break;
            };
            let n = page.len();
            keys.extend(page.into_iter().map(|o| o.key));
            if n < LIST_PAGE {
                break;
            }
        }
        keys
    }

    /// Raw bytes of the latest version of `key`.
    pub fn object(&self, bucket: &str, key: &str) -> Option<Vec<u8>> {
        match self.lock().backend.get(bucket, key, None) {
            Ok(Found::Present(o)) => Some(o.data),
            _ => None,
        }
    }

    /// Overwrite an object's bytes directly, keeping its ETag where the backend records one (to
    /// simulate bit rot).
    pub fn corrupt(&self, bucket: &str, key: &str, data: Vec<u8>) {
        let now = self.clock.now_ms();
        let _ = self.lock().backend.corrupt(bucket, key, &data, now);
    }

    /// Write an object directly (no request), as a new latest version.
    pub fn insert(&self, bucket: &str, key: &str, data: Vec<u8>) {
        let now = self.clock.now_ms();
        let attrs = ObjectAttrs::default();
        let _ = self.lock().backend.put_atomic(&PutRequest {
            bucket,
            key,
            body: &data,
            attrs: &attrs,
            now_ms: now,
        });
    }

    /// Remove an object directly (no request).
    pub fn remove(&self, bucket: &str, key: &str) {
        let now = self.clock.now_ms();
        let _ = self.lock().backend.delete(bucket, key, None, now);
    }

    /// Every key and byte stored in the latest version of every object, across buckets (for
    /// leak checks).
    pub fn all_bytes(&self) -> Vec<u8> {
        let buckets: Vec<String> = self
            .lock()
            .backend
            .list_buckets()
            .map(|b| b.into_iter().map(|b| b.name).collect())
            .unwrap_or_default();
        let mut out = Vec::new();
        for bucket in buckets {
            for key in self.keys(&bucket) {
                out.extend_from_slice(key.as_bytes());
                if let Ok(Found::Present(o)) = self.lock().backend.get(&bucket, &key, None) {
                    out.extend_from_slice(&o.data);
                    for (mk, mv) in &o.info.attrs.meta {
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

impl<B: ObjectBackend> Transport for S3Adapter<B> {
    fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse> {
        let now = self.clock.now_ms();
        let mut st = self.lock();
        if st.record {
            st.log.push(RecordedRequest {
                method: req.method,
                path: req.url.path.clone(),
                query: req.url.query.clone(),
                headers: req.headers.clone(),
                body_len: req.body.len(),
            });
        }
        let fault = st
            .faults
            .iter()
            .position(|(p, _)| p(req))
            .map(|i| st.faults.remove(i).1);
        let verified = if st.verify {
            let creds = st.creds.clone();
            sigv4::verify(req, |ak| {
                creds
                    .iter()
                    .find(|(a, _)| a == ak)
                    .map(|(_, s)| Secret::from(s.as_str()))
            })
            .map(|_| ())
        } else {
            Ok(())
        };
        let mut response = match (verified, fault) {
            (_, Some(Fault::DropBeforeApply)) => {
                return Err(Error::transport(
                    TransportKind::Interrupted,
                    "injected: connection reset",
                ));
            }
            (Err(e), _) => error(403, "SignatureDoesNotMatch", &e.to_string(), &req.url.path),
            (Ok(()), Some(Fault::Status(status, code))) => {
                error(status, code, "injected fault", &req.url.path)
            }
            (Ok(()), _) => {
                let (bucket, key) = route(&mut st.backend, req);
                let ctx = Ctx {
                    req,
                    bucket,
                    key,
                    now,
                };
                handle(&mut st, &ctx).unwrap_or_else(|r| r)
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

fn route<B: ObjectBackend>(backend: &mut B, req: &HttpRequest) -> (Option<String>, String) {
    let path = req.url.path.strip_prefix('/').unwrap_or(&req.url.path);
    if let Some((first, rest)) = req.url.host.split_once('.')
        && rest.contains('.')
        && backend.bucket_exists(first).unwrap_or(false)
    {
        return (Some(first.to_string()), path.to_string());
    }
    match path.split_once('/') {
        Some((b, k)) => (Some(b.to_string()), k.to_string()),
        None if path.is_empty() => (None, String::new()),
        None => (Some(path.to_string()), String::new()),
    }
}

fn handle<B: ObjectBackend>(st: &mut State<B>, c: &Ctx<'_>) -> Reply {
    let Some(bucket_name) = c.bucket.clone() else {
        return match c.req.method {
            Method::Get => list_buckets(&mut st.backend),
            _ => Err(error(405, "MethodNotAllowed", "", "/")),
        };
    };
    let res = format!("/{bucket_name}");
    let exists = st.backend.bucket_exists(&bucket_name).map_err(fail(&res))?;
    if c.key.is_empty() && c.req.method == Method::Put && !exists && c.req.url.query.is_empty() {
        st.backend
            .create_bucket(&bucket_name, c.now)
            .map_err(fail(&res))?;
        return Ok(resp(200, Vec::new()));
    }
    if !exists {
        return Err(error(
            404,
            "NoSuchBucket",
            "The specified bucket does not exist",
            &bucket_name,
        ));
    }
    let mut env = Env {
        backend: &mut st.backend,
        name: bucket_name,
        conditional: st.conditional,
        min_part: st.min_part,
    };
    if c.key.is_empty() {
        bucket_op(&mut env, c)
    } else {
        object_op(&mut env, c)
    }
}

struct Env<'a, B> {
    backend: &'a mut B,
    name: String,
    conditional: bool,
    min_part: usize,
}

fn list_buckets<B: ObjectBackend>(backend: &mut B) -> Reply {
    let found = backend.list_buckets().map_err(fail("/"))?;
    let mut buckets = Element::new("Buckets");
    for b in found {
        buckets.push(
            Element::new("Bucket")
                .with_child(Element::text_node("Name", b.name))
                .with_child(Element::text_node("CreationDate", iso(b.created_ms))),
        );
    }
    Ok(xml_resp(
        200,
        &Element::new("ListAllMyBucketsResult")
            .with_child(Element::new("Owner").with_child(Element::text_node("ID", "s3-adapter")))
            .with_child(buckets),
    ))
}

fn bucket_op<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    let res = format!("/{}", env.name);
    let f = fail(&res);
    for (sub, missing) in BUCKET_CONFIGS {
        if c.has(sub) {
            return match c.req.method {
                Method::Put => {
                    env.backend
                        .set_bucket_config(&env.name, sub, &c.req.body)
                        .map_err(&f)?;
                    Ok(resp(if sub == "policy" { 204 } else { 200 }, Vec::new()))
                }
                Method::Get => match env.backend.bucket_config(&env.name, sub).map_err(&f)? {
                    Some(doc) => {
                        let mut r = resp(200, doc);
                        r.headers.set(
                            "content-type",
                            if sub == "policy" {
                                "application/json"
                            } else {
                                "application/xml"
                            },
                        );
                        Ok(r)
                    }
                    None => Err(error(
                        404,
                        missing,
                        "The configuration does not exist",
                        &res,
                    )),
                },
                Method::Delete => {
                    env.backend
                        .delete_bucket_config(&env.name, sub)
                        .map_err(&f)?;
                    Ok(resp(204, Vec::new()))
                }
                _ => Err(error(405, "MethodNotAllowed", "", &res)),
            };
        }
    }
    match c.req.method {
        Method::Head => Ok(resp(200, Vec::new())),
        Method::Put if c.has("versioning") => {
            let status = xml::parse(&c.req.body)
                .ok()
                .and_then(|e| e.child_text("Status"));
            match status.as_deref() {
                Some(s @ ("Enabled" | "Suspended")) => {
                    env.backend.set_versioning(&env.name, s).map_err(&f)?;
                    Ok(resp(200, Vec::new()))
                }
                _ => Err(error(400, "MalformedXML", "bad versioning document", &res)),
            }
        }
        Method::Put if c.has("acl") => Ok(resp(200, Vec::new())),
        Method::Put => Err(error(409, "BucketAlreadyOwnedByYou", "", &res)),
        Method::Get if c.has("location") => Ok(xml_resp(200, &Element::new("LocationConstraint"))),
        Method::Get if c.has("versioning") => {
            let mut el = Element::new("VersioningConfiguration");
            if let Some(s) = env.backend.versioning(&env.name).map_err(&f)? {
                el.push(Element::text_node("Status", s));
            }
            Ok(xml_resp(200, &el))
        }
        Method::Get if c.has("acl") => Ok(xml_resp(200, &acl_doc())),
        Method::Get if c.has("versions") => list_versions(env, c),
        Method::Get if c.has("uploads") => list_uploads(env, c),
        Method::Get => list_objects(env, c),
        Method::Post if c.has("delete") => delete_objects(env, c),
        Method::Delete => {
            env.backend.delete_bucket(&env.name).map_err(&f)?;
            Ok(resp(204, Vec::new()))
        }
        Method::Post => Err(error(405, "MethodNotAllowed", "", &res)),
    }
}

fn acl_doc() -> Element {
    let owner = Element::new("Owner").with_child(Element::text_node("ID", "s3-adapter"));
    let grant = Element::new("Grant")
        .with_child(
            Element::new("Grantee")
                .with_attr("xmlns:xsi", "http://www.w3.org/2001/XMLSchema-instance")
                .with_attr("xsi:type", "CanonicalUser")
                .with_child(Element::text_node("ID", "s3-adapter")),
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

fn max_keys(c: &Ctx<'_>) -> usize {
    c.q("max-keys")
        .and_then(|m| m.parse().ok())
        .unwrap_or(1000)
        .min(1000)
}

fn list_objects<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    let v2 = c.q("list-type") == Some("2");
    let prefix = c.q("prefix").unwrap_or("");
    let delimiter = c.q("delimiter").filter(|d| !d.is_empty());
    let max_keys = max_keys(c);
    let after = if v2 {
        match c.q("continuation-token") {
            Some(t) => match base64::decode_url(t)
                .ok()
                .and_then(|b| String::from_utf8(b).ok())
            {
                Some(k) => k,
                None => {
                    return Err(error(
                        400,
                        "InvalidArgument",
                        "bad continuation token",
                        &env.name,
                    ));
                }
            },
            None => c.q("start-after").unwrap_or("").to_string(),
        }
    } else {
        c.q("marker").unwrap_or("").to_string()
    };
    let mut contents: Vec<ListedObject> = Vec::new();
    let mut prefixes: Vec<String> = Vec::new();
    let mut last = String::new();
    let mut truncated = false;
    let mut cursor = after.clone();
    'pages: loop {
        let page = env
            .backend
            .list(&env.name, prefix, &cursor, LIST_PAGE)
            .map_err(fail(&env.name))?;
        let n = page.len();
        let mut skip_to: Option<String> = None;
        for o in page {
            cursor.clone_from(&o.key);
            let key = &o.key;
            let grouped = delimiter.and_then(|d| {
                key[prefix.len()..]
                    .find(d)
                    .map(|i| key[..prefix.len() + i + d.len()].to_string())
            });
            if let Some(p) = &grouped
                && prefixes.last() == Some(p)
            {
                last.clone_from(key);
                continue;
            }
            if contents.len() + prefixes.len() == max_keys {
                truncated = true;
                break 'pages;
            }
            last.clone_from(key);
            match grouped {
                Some(p) => {
                    skip_to = Some(format!("{p}\u{10FFFF}"));
                    prefixes.push(p);
                }
                None => contents.push(o),
            }
        }
        if let Some(s) = skip_to
            && s > cursor
        {
            cursor = s;
        }
        if n < LIST_PAGE {
            break;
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
    for o in contents {
        el.push(
            Element::new("Contents")
                .with_child(Element::text_node("Key", listed(c, &o.key)))
                .with_child(Element::text_node("LastModified", iso(o.last_modified_ms)))
                .with_child(Element::text_node("ETag", o.etag))
                .with_child(Element::text_node("Size", o.size.to_string()))
                .with_child(Element::text_node("StorageClass", "STANDARD")),
        );
    }
    for p in prefixes {
        el.push(
            Element::new("CommonPrefixes").with_child(Element::text_node("Prefix", listed(c, &p))),
        );
    }
    Ok(xml_resp(200, &el))
}

fn list_versions<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    let prefix = c.q("prefix").unwrap_or("");
    let max_keys = max_keys(c);
    let key_marker = c.q("key-marker").unwrap_or("");
    let vid_marker = c.q("version-id-marker").unwrap_or("");
    let entries = env
        .backend
        .list_versions(&env.name, prefix)
        .map_err(fail(&env.name))?;
    let start = if key_marker.is_empty() {
        0
    } else {
        entries
            .iter()
            .position(|e| {
                e.key.as_str() > key_marker
                    || (e.key == key_marker
                        && !vid_marker.is_empty()
                        && e.version_id.as_str() < vid_marker)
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
    if truncated && let Some(e) = page.last() {
        el.push(Element::text_node("NextKeyMarker", e.key.clone()));
        el.push(Element::text_node(
            "NextVersionIdMarker",
            e.version_id.clone(),
        ));
    }
    for e in page {
        let mut v = Element::new(if e.delete_marker {
            "DeleteMarker"
        } else {
            "Version"
        })
        .with_child(Element::text_node("Key", e.key.clone()))
        .with_child(Element::text_node("VersionId", e.version_id.clone()))
        .with_child(Element::text_node("IsLatest", e.is_latest.to_string()))
        .with_child(Element::text_node("LastModified", iso(e.last_modified_ms)));
        if !e.delete_marker {
            v.push(Element::text_node("ETag", e.etag.clone()));
            v.push(Element::text_node("Size", e.size.to_string()));
        }
        el.push(v);
    }
    Ok(xml_resp(200, &el))
}

fn list_uploads<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    let prefix = c.q("prefix").unwrap_or("");
    let uploads = env
        .backend
        .list_uploads(&env.name, prefix)
        .map_err(fail(&env.name))?;
    let mut el = Element::new("ListMultipartUploadsResult")
        .with_child(Element::text_node("Bucket", env.name.clone()))
        .with_child(Element::text_node("IsTruncated", "false"));
    for u in uploads {
        el.push(
            Element::new("Upload")
                .with_child(Element::text_node("Key", u.key))
                .with_child(Element::text_node("UploadId", u.id))
                .with_child(Element::text_node("Initiated", iso(u.initiated_ms))),
        );
    }
    Ok(xml_resp(200, &el))
}

fn delete_objects<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    let res = format!("/{}", env.name);
    if !c.req.headers.contains("content-md5")
        && !c
            .req
            .headers
            .iter()
            .any(|(k, _)| k.to_ascii_lowercase().starts_with("x-amz-checksum-"))
    {
        return Err(error(
            400,
            "InvalidRequest",
            "Missing required header for this request: Content-MD5",
            &res,
        ));
    }
    if !md5_ok(c.req) {
        return Err(error(
            400,
            "BadDigest",
            "The Content-MD5 you specified did not match",
            &res,
        ));
    }
    let Ok(doc) = xml::parse(&c.req.body) else {
        return Err(error(400, "MalformedXML", "", &res));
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
        return Err(error(400, "MalformedXML", "more than 1000 keys", &res));
    }
    let mut out = Element::new("DeleteResult");
    for (key, version) in objects {
        match env
            .backend
            .delete(&env.name, &key, version.as_deref(), c.now)
        {
            Ok(done) => {
                if !quiet {
                    let mut d = Element::new("Deleted").with_child(Element::text_node("Key", key));
                    if let Some(v) = done.version_id {
                        d.push(Element::text_node(
                            if done.delete_marker {
                                "DeleteMarkerVersionId"
                            } else {
                                "VersionId"
                            },
                            v,
                        ));
                    }
                    if done.delete_marker {
                        d.push(Element::text_node("DeleteMarker", "true"));
                    }
                    out.push(d);
                }
            }
            Err(e) => out.push(
                Element::new("Error")
                    .with_child(Element::text_node("Key", key))
                    .with_child(Element::text_node("Code", e.code))
                    .with_child(Element::text_node("Message", e.message)),
            ),
        }
    }
    Ok(xml_resp(200, &out))
}

fn object_op<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    let res = c.resource();
    let f = fail(&res);
    let key = c.key.as_str();
    match c.req.method {
        Method::Post if c.has("uploads") => {
            let attrs = attrs_from(&c.req.headers);
            let id = env
                .backend
                .create_upload(&env.name, key, &attrs, c.now)
                .map_err(&f)?;
            Ok(xml_resp(
                200,
                &Element::new("InitiateMultipartUploadResult")
                    .with_child(Element::text_node("Bucket", env.name.clone()))
                    .with_child(Element::text_node("Key", key))
                    .with_child(Element::text_node("UploadId", id)),
            ))
        }
        Method::Post if c.has("uploadId") => complete_upload(env, c),
        Method::Put if c.has("uploadId") => upload_part(env, c),
        Method::Delete if c.has("uploadId") => {
            let id = c.q("uploadId").unwrap_or("");
            if env.backend.abort_upload(&env.name, id).map_err(&f)? {
                Ok(resp(204, Vec::new()))
            } else {
                Err(error(404, "NoSuchUpload", "", &res))
            }
        }
        Method::Get if c.has("uploadId") => {
            let id = c.q("uploadId").unwrap_or("");
            if env.backend.upload(&env.name, id).map_err(&f)?.is_none() {
                return Err(error(404, "NoSuchUpload", "", &res));
            }
            let parts = env.backend.list_parts(&env.name, id).map_err(&f)?;
            let mut el = Element::new("ListPartsResult")
                .with_child(Element::text_node("Bucket", env.name.clone()))
                .with_child(Element::text_node("Key", key))
                .with_child(Element::text_node("UploadId", id))
                .with_child(Element::text_node("IsTruncated", "false"));
            for p in parts {
                el.push(
                    Element::new("Part")
                        .with_child(Element::text_node("PartNumber", p.number.to_string()))
                        .with_child(Element::text_node("ETag", p.etag))
                        .with_child(Element::text_node("Size", p.size.to_string())),
                );
            }
            Ok(xml_resp(200, &el))
        }
        Method::Put if c.has("tagging") => {
            let Some(tags) = tags_from(&c.req.body) else {
                return Err(error(400, "MalformedXML", "", &res));
            };
            if env.backend.set_tags(&env.name, key, tags).map_err(&f)? {
                Ok(resp(200, Vec::new()))
            } else {
                Err(error(404, "NoSuchKey", "", &res))
            }
        }
        Method::Get if c.has("tagging") => match env.backend.tags(&env.name, key).map_err(&f)? {
            Some(tags) => Ok(xml_resp(200, &tagging_doc(&tags))),
            None => Err(error(404, "NoSuchKey", "", &res)),
        },
        Method::Delete if c.has("tagging") => {
            env.backend
                .set_tags(&env.name, key, Vec::new())
                .map_err(&f)?;
            Ok(resp(204, Vec::new()))
        }
        Method::Put if c.has("acl") => Ok(resp(200, Vec::new())),
        Method::Get if c.has("acl") => Ok(xml_resp(200, &acl_doc())),
        Method::Get if c.has("attributes") => {
            match env.backend.head(&env.name, key, None).map_err(&f)? {
                Found::Present(o) => Ok(xml_resp(
                    200,
                    &Element::new("GetObjectAttributesResponse")
                        .with_child(Element::text_node("ETag", o.etag.trim_matches('"')))
                        .with_child(Element::text_node("ObjectSize", o.size.to_string()))
                        .with_child(Element::text_node("StorageClass", "STANDARD")),
                )),
                _ => Err(error(404, "NoSuchKey", "", &res)),
            }
        }
        Method::Put if c.req.headers.contains("x-amz-copy-source") => copy_object(env, c),
        Method::Put => put_object(env, c),
        Method::Get | Method::Head => get_object(env, c),
        Method::Delete => {
            let done = env
                .backend
                .delete(&env.name, key, c.q("versionId"), c.now)
                .map_err(&f)?;
            let mut r = resp(204, Vec::new());
            if let Some(v) = done.version_id {
                r.headers.set("x-amz-version-id", v);
            }
            if done.delete_marker {
                r.headers.set("x-amz-delete-marker", "true");
            }
            Ok(r)
        }
        Method::Post => Err(error(405, "MethodNotAllowed", "", &res)),
    }
}

/// Write `data` as the object at the request's key, honouring `If-None-Match: *` and `If-Match`
/// (unless the adapter was told to ignore them).
fn write_object<B: ObjectBackend>(
    env: &mut Env<'_, B>,
    c: &Ctx<'_>,
    body: &[u8],
    attrs: &ObjectAttrs,
) -> Reply {
    let res = c.resource();
    let precondition_failed = || {
        error(
            412,
            "PreconditionFailed",
            "At least one of the pre-conditions you specified did not hold",
            &res,
        )
    };
    let req = PutRequest {
        bucket: &env.name,
        key: &c.key,
        body,
        attrs,
        now_ms: c.now,
    };
    let if_none_match = c.req.headers.get("if-none-match") == Some("*");
    let if_match = c.req.headers.get("if-match");
    let stored: Option<Stored> = match (env.conditional, if_none_match, if_match) {
        (false, ..) | (true, false, None) => {
            Some(env.backend.put_atomic(&req).map_err(fail(&res))?)
        }
        (true, true, None) => env.backend.put_if_absent(&req).map_err(fail(&res))?,
        // A key that must be absent cannot hold the version `If-Match` names.
        (true, true, Some(_)) => None,
        (true, false, Some(want)) => env.backend.put_if_match(&req, want).map_err(fail(&res))?,
    };
    let Some(stored) = stored else {
        return Err(precondition_failed());
    };
    Ok(finish_put(&stored))
}

fn finish_put(stored: &Stored) -> Resp {
    let mut r = resp(200, Vec::new());
    r.headers.set("etag", stored.etag.clone());
    if let Some(v) = &stored.version_id {
        r.headers.set("x-amz-version-id", v.clone());
    }
    r
}

fn put_object<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    if !md5_ok(c.req) {
        return Err(error(
            400,
            "BadDigest",
            "The Content-MD5 you specified did not match what we received",
            &c.resource(),
        ));
    }
    write_object(env, c, &c.req.body, &attrs_from(&c.req.headers))
}

fn copy_source<B: ObjectBackend>(
    env: &mut Env<'_, B>,
    c: &Ctx<'_>,
) -> core::result::Result<StoredObject, Resp> {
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
    let found = env
        .backend
        .get(&env.name, src_key, version)
        .map_err(fail(&c.resource()))?;
    let Found::Present(src) = found else {
        return Err(error(404, "NoSuchKey", "", &format!("/{path}")));
    };
    if let Some(want) = c.req.headers.get("x-amz-copy-source-if-match")
        && want != src.info.etag
    {
        return Err(error(412, "PreconditionFailed", "", &c.resource()));
    }
    Ok(src)
}

fn copy_object<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    let src = copy_source(env, c)?;
    let replace = c.req.headers.get("x-amz-metadata-directive") == Some("REPLACE");
    let attrs = ObjectAttrs {
        content_type: if replace {
            c.req.headers.get("content-type").map(str::to_string)
        } else {
            src.info.attrs.content_type.clone()
        },
        meta: if replace {
            meta_from(&c.req.headers)
        } else {
            src.info.attrs.meta.clone()
        },
        tags: src.info.attrs.tags.clone(),
    };
    let r = write_object(env, c, &src.data, &attrs)?;
    let mut out = xml_resp(
        200,
        &Element::new("CopyObjectResult")
            .with_child(Element::text_node("LastModified", iso(c.now)))
            .with_child(Element::text_node(
                "ETag",
                r.headers.get("etag").unwrap_or_default(),
            )),
    );
    if let Some(v) = r.headers.get("x-amz-version-id") {
        out.headers.set("x-amz-version-id", v);
    }
    Ok(out)
}

fn get_object<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    let res = c.resource();
    let head = c.req.method == Method::Head;
    let o = match env
        .backend
        .get(&env.name, &c.key, c.q("versionId"))
        .map_err(fail(&res))?
    {
        Found::DeleteMarker => {
            let mut r = error(404, "NoSuchKey", "The specified key does not exist.", &res);
            r.headers.set("x-amz-delete-marker", "true");
            return Err(r);
        }
        Found::Present(o) => o,
        Found::Missing => {
            let r = error(404, "NoSuchKey", "The specified key does not exist.", &res);
            return Err(if head { resp(404, Vec::new()) } else { r });
        }
    };
    let StoredObject { data, info } = o;
    if let Some(want) = c.req.headers.get("if-match")
        && want != info.etag
    {
        return Err(error(412, "PreconditionFailed", "", &res));
    }
    if c.req.headers.get("if-none-match") == Some(info.etag.as_str()) {
        let mut r = resp(304, Vec::new());
        r.headers.set("etag", info.etag);
        return Ok(r);
    }
    let mut r = resp(200, Vec::new());
    object_headers(&mut r, &info);
    let total = data.len();
    r.body = data;
    if let Some(range) = c.req.headers.get("range") {
        match parse_range(range, total) {
            Some((a, b)) => {
                r.status = 206;
                r.body = r.body[a..=b].to_vec();
                r.headers.set("content-length", r.body.len().to_string());
                r.headers
                    .set("content-range", format!("bytes {a}-{b}/{total}"));
            }
            None => {
                return Err(error(
                    416,
                    "InvalidRange",
                    "The requested range is not satisfiable",
                    &res,
                ));
            }
        }
    }
    if head {
        r.body.clear();
    }
    Ok(r)
}

fn upload_part<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    let res = c.resource();
    let f = fail(&res);
    let id = c.q("uploadId").unwrap_or("").to_string();
    let Some(n) = c
        .q("partNumber")
        .and_then(|n| n.parse::<u32>().ok())
        .filter(|n| (1..=10_000).contains(n))
    else {
        return Err(error(
            400,
            "InvalidArgument",
            "Part number must be an integer between 1 and 10000",
            &res,
        ));
    };
    if env.backend.upload(&env.name, &id).map_err(&f)?.is_none() {
        return Err(error(404, "NoSuchUpload", "", &res));
    }
    let copy = c.req.headers.contains("x-amz-copy-source");
    let data = if copy {
        let src = copy_source(env, c)?;
        match c.req.headers.get("x-amz-copy-source-range") {
            Some(range) => match parse_range(range, src.data.len()) {
                Some((a, b)) => src.data[a..=b].to_vec(),
                None => return Err(error(416, "InvalidRange", "", &res)),
            },
            None => src.data,
        }
    } else {
        if !md5_ok(c.req) {
            return Err(error(400, "BadDigest", "", &res));
        }
        c.req.body.clone()
    };
    let etag = env.backend.put_part(&env.name, &id, n, &data).map_err(&f)?;
    if copy {
        return Ok(xml_resp(
            200,
            &Element::new("CopyPartResult")
                .with_child(Element::text_node("LastModified", iso(c.now)))
                .with_child(Element::text_node("ETag", etag)),
        ));
    }
    let mut r = resp(200, Vec::new());
    r.headers.set("etag", etag);
    Ok(r)
}

fn complete_upload<B: ObjectBackend>(env: &mut Env<'_, B>, c: &Ctx<'_>) -> Reply {
    let res = c.resource();
    let f = fail(&res);
    let id = c.q("uploadId").unwrap_or("").to_string();
    let Ok(doc) = xml::parse(&c.req.body) else {
        return Err(error(400, "MalformedXML", "", &res));
    };
    let Some(upload) = env.backend.upload(&env.name, &id).map_err(&f)? else {
        return Err(error(404, "NoSuchUpload", "", &res));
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
        return Err(error(400, "MalformedXML", "no parts", &res));
    }
    if listed.windows(2).any(|w| w[0].0 >= w[1].0) {
        return Err(error(
            400,
            "InvalidPartOrder",
            "The list of parts was not in ascending order",
            &res,
        ));
    }
    let staged = env.backend.list_parts(&env.name, &id).map_err(&f)?;
    for (i, (n, etag)) in listed.iter().enumerate() {
        let Some(part) = staged.iter().find(|p| p.number == *n) else {
            return Err(error(
                400,
                "InvalidPart",
                "One or more of the specified parts could not be found",
                &res,
            ));
        };
        if part.etag.trim_matches('"') != etag.trim_matches('"') {
            return Err(error(400, "InvalidPart", "etag mismatch", &res));
        }
        if i + 1 < listed.len() && part.size < env.min_part as u64 {
            return Err(error(
                400,
                "EntityTooSmall",
                "Your proposed upload is smaller than the minimum allowed object size",
                &res,
            ));
        }
    }
    let numbers: Vec<u32> = listed.iter().map(|(n, _)| *n).collect();
    let stored = env
        .backend
        .complete_upload(&env.name, &id, &numbers, c.now)
        .map_err(&f)?;
    let mut r = xml_resp(
        200,
        &Element::new("CompleteMultipartUploadResult")
            .with_child(Element::text_node(
                "Location",
                format!("http://s3-adapter/{}/{}", env.name, upload.key),
            ))
            .with_child(Element::text_node("Bucket", env.name.clone()))
            .with_child(Element::text_node("Key", upload.key))
            .with_child(Element::text_node("ETag", stored.etag)),
    );
    if let Some(v) = stored.version_id {
        r.headers.set("x-amz-version-id", v);
    }
    Ok(r)
}

#[cfg(test)]
#[path = "server_test.rs"]
mod tests;
