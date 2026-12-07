//! The client: builds URLs, signs, sends, retries, maps errors, and reports each call.

use std::sync::Arc;

use crate::crypto::md5;
use crate::encoding::{base64, percent};
use crate::http::{HttpRequest, HttpResponse, Method, Transport, Url};
use crate::sigv4::{self, PayloadHash, SigningParams};
use crate::time::{Clock, Timestamp, parse_http_date};
use crate::xml;
use crate::{CallOptions, CancelToken, Error, Phase, Progress, Result, ServiceError};

use super::{Addressing, Config, Sleeper};

/// One attempt of one S3 call, as reported to the observer. It never carries headers, bodies
/// or credentials, so it is safe to log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpEvent {
    /// Operation name, e.g. `PutObject`.
    pub op: &'static str,
    /// Object key, or empty for bucket and service operations.
    pub key: String,
    /// Attempt number, from 1.
    pub attempt: u32,
    /// Local start time, ms since the epoch.
    pub started_ms: u64,
    /// Wall time the attempt took.
    pub duration_ms: u64,
    /// HTTP status, if a response arrived.
    pub status: Option<u16>,
    /// Request body bytes.
    pub bytes_out: u64,
    /// Response body bytes.
    pub bytes_in: u64,
    /// The error, if the attempt failed.
    pub error: Option<String>,
}

/// A request for anything the typed API does not cover: it is signed, sent and retried like any
/// other call, and its response is returned for the caller to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawRequest {
    /// Method.
    pub method: Method,
    /// Object key, or `None` for a bucket-level request.
    pub key: Option<String>,
    /// Query pairs (`("uploads", "")` for a bare flag).
    pub query: Vec<(String, String)>,
    /// Extra headers.
    pub headers: Vec<(String, String)>,
    /// Body.
    pub body: Vec<u8>,
}

/// Whether a failed attempt may be sent again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Retry {
    /// Decide by the method: everything but POST.
    ByMethod,
    /// Repeating it cannot do harm (e.g. DeleteObjects).
    Safe,
}

/// A request in flight through [`S3Client::execute`].
pub(crate) struct Call {
    pub op: &'static str,
    pub key: String,
    pub req: HttpRequest,
    pub retry: Retry,
    /// What progress events call this.
    pub phase: Phase,
    /// The operation can answer 200 with an `<Error>` body (copies, multipart completion).
    pub error_in_body: bool,
}

impl Call {
    pub(crate) fn new(op: &'static str, key: &str, req: HttpRequest) -> Self {
        Self {
            op,
            key: key.to_string(),
            req,
            retry: Retry::ByMethod,
            phase: match op {
                "PutObject" | "UploadPart" => Phase::Upload,
                "GetObject" => Phase::Download,
                _ => Phase::Request,
            },
            error_in_body: false,
        }
    }
}

/// Callback that receives every [`OpEvent`].
pub type Observer = Box<dyn FnMut(&OpEvent) + Send>;

/// A typed, retrying S3 client for one bucket.
pub struct S3Client<T: Transport> {
    config: Config,
    transport: T,
    clock: Arc<dyn Clock>,
    sleeper: Box<dyn Sleeper>,
    observer: Option<Observer>,
    /// Last server `Date` seen, and the local time it was seen at.
    server_time: Option<(u64, u64)>,
    /// Correction applied to the signing time after the server reports clock skew.
    skew_ms: i64,
    calls: u64,
    /// Attempts the last call through [`S3Client::execute`] took.
    attempts: u32,
    call: CallOptions,
}

impl<T: Transport> std::fmt::Debug for S3Client<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Client")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl<T: Transport> S3Client<T> {
    /// A client on the system clock, sleeping the thread between retries.
    pub fn new(config: Config, transport: T) -> Self {
        Self::with_clock(config, transport, Arc::new(crate::time::SystemClock))
            .with_sleeper(Box::new(super::ThreadSleeper))
    }
}

/// Lower-case header name check: a token of letters, digits and `-`.
fn valid_header_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Refuse header values that could split or smuggle headers (CR, LF, other controls) or that
/// S3 cannot carry (non-ASCII).
pub(crate) fn header_value<'a>(what: &'static str, value: &'a str) -> Result<&'a str> {
    if value
        .bytes()
        .all(|b| b == b'\t' || (0x20..0x7f).contains(&b))
    {
        Ok(value)
    } else {
        Err(Error::invalid(what, "must be printable ASCII"))
    }
}

/// Add a caller-supplied header after validating name and value.
pub(crate) fn set_header(req: &mut HttpRequest, name: &str, value: &str) -> Result<()> {
    if !valid_header_name(name) {
        return Err(Error::invalid("header name", format!("`{name}`")));
    }
    let v = header_value("header value", value)?;
    req.headers.set(name, v);
    Ok(())
}

/// Set `content-md5` to the base64 MD5 of the body.
pub(crate) fn set_content_md5(req: &mut HttpRequest) {
    let digest = base64::encode(&md5(&req.body));
    req.headers.set("content-md5", digest);
}

pub(crate) fn validate_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > 1024 {
        return Err(Error::invalid("object key", "must be 1 to 1024 bytes"));
    }
    Ok(())
}

/// The S3 error document in `body`, if there is one.
fn service_error(resp: &HttpResponse) -> ServiceError {
    let doc = xml::parse(&resp.body).ok().filter(|e| e.name == "Error");
    let field = |n: &str| doc.as_ref().and_then(|d| d.child_text(n));
    ServiceError {
        status: resp.status,
        code: field("Code").unwrap_or_default(),
        message: field("Message").unwrap_or_default(),
        request_id: field("RequestId")
            .or_else(|| resp.headers.get("x-amz-request-id").map(str::to_string)),
        resource: field("Resource"),
    }
}

/// Turn a response into `Ok` (2xx without an embedded error) or the matching [`Error`].
///
/// This is pure, so hosts that send requests themselves (async runtimes) can reuse it.
pub fn check_response(resp: HttpResponse, error_in_body: bool) -> Result<HttpResponse> {
    if resp.is_success() {
        if error_in_body
            && resp.body.starts_with(b"<")
            && let Ok(doc) = xml::parse(&resp.body)
            && doc.name == "Error"
        {
            return Err(Error::Service(Box::new(service_error(&resp))));
        }
        return Ok(resp);
    }
    let e = service_error(&resp);
    Err(match (resp.status, e.code.as_str()) {
        (304, _) => Error::NotModified,
        (412, _) | (409, "ConditionalRequestConflict") => Error::Precondition,
        (404, code) => {
            let code = if code.is_empty() { "NotFound" } else { code };
            Error::NotFound(
                format!("{code} {}", e.resource.unwrap_or_default())
                    .trim_end()
                    .to_string(),
            )
        }
        _ => Error::Service(Box::new(e)),
    })
}

/// The S3 code of a [`Error::NotFound`] (its first word).
pub(crate) fn not_found_code(e: &Error) -> Option<&str> {
    match e {
        Error::NotFound(s) => s.split(' ').next(),
        _ => None,
    }
}

impl<T: Transport> S3Client<T> {
    /// A client on an explicit clock (tests, and hosts that own time). It does not sleep
    /// between retries until given a sleeper.
    pub fn with_clock(config: Config, transport: T, clock: Arc<dyn Clock>) -> Self {
        Self {
            config,
            transport,
            clock,
            sleeper: Box::new(super::NoSleep),
            observer: None,
            server_time: None,
            skew_ms: 0,
            calls: 0,
            attempts: 0,
            call: CallOptions::default(),
        }
    }

    /// Builder: how to wait between retries.
    #[must_use]
    pub fn with_sleeper(mut self, sleeper: Box<dyn Sleeper>) -> Self {
        self.sleeper = sleeper;
        self
    }

    /// Builder: a callback for every attempt (the operation log is built on this).
    #[must_use]
    pub fn with_observer(mut self, observer: Observer) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Builder: report every call to `progress`. Each call reports at least a `done == 0` event
    /// and, once it succeeds, a final one (see [`ProgressEvent`](crate::ProgressEvent)).
    #[must_use]
    pub fn with_progress(mut self, progress: Arc<dyn Progress>) -> Self {
        self.call.progress = progress;
        self
    }

    /// Builder: stop every call with [`Error::Cancelled`] once `cancel` is raised. The token is
    /// checked before every request, inside the transport while bytes move (see
    /// [`Transport::send_cancellable`]) and while waiting to retry.
    #[must_use]
    pub fn with_cancel(mut self, cancel: CancelToken) -> Self {
        self.call.cancel = cancel;
        self
    }

    /// Run `f` with no cancel token, for cleanup that must finish after a cancellation (aborting
    /// a multipart upload, releasing a lease). The client's token is back afterwards.
    pub(crate) fn uncancellable<R>(&mut self, f: impl FnOnce(&mut Self) -> R) -> R {
        let saved = std::mem::take(&mut self.call.cancel);
        let out = f(self);
        self.call.cancel = saved;
        out
    }

    /// Replace only the cancel token (a [`Replica`](crate::sync::Replica) installs its own,
    /// combined with the client's).
    pub fn set_cancel(&mut self, cancel: CancelToken) {
        self.call.cancel = cancel;
    }

    /// Replace the progress receiver and cancel token every call uses.
    pub fn set_call_options(&mut self, call: CallOptions) {
        self.call = call;
    }

    /// The progress receiver and cancel token calls use.
    pub fn call_options(&self) -> &CallOptions {
        &self.call
    }

    /// Run `f` with `call` in place of the client's own progress receiver and cancel token, for
    /// one transfer an app tracks apart from the rest. The client's own are back afterwards (not
    /// if `f` panics).
    pub fn with_call<R>(&mut self, call: &CallOptions, f: impl FnOnce(&mut Self) -> R) -> R {
        let saved = std::mem::replace(&mut self.call, call.clone());
        let out = f(self);
        self.call = saved;
        out
    }

    /// Replace the observer.
    pub fn set_observer(&mut self, observer: Option<Observer>) {
        self.observer = observer;
    }

    /// The configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// The clock.
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// The transport.
    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }

    /// The server's clock, estimated from the last `Date` header plus local time since.
    pub fn server_time_ms(&self) -> Option<u64> {
        self.server_time.map(|(server, local_at)| {
            server.saturating_add(self.clock.now_ms().saturating_sub(local_at))
        })
    }

    fn base_url(&self, bucket: Option<&str>) -> Url {
        let mut url = self.config.endpoint().clone();
        let base = url.path.clone();
        match (bucket, self.config.addressing()) {
            (Some(b), Addressing::VirtualHost) => {
                url.host = format!("{b}.{}", url.host);
                url.path = format!("{base}/");
            }
            (Some(b), Addressing::Path) => url.path = format!("{base}/{b}"),
            (None, _) => url.path = format!("{base}/"),
        }
        url
    }

    /// URL of the service root (ListBuckets).
    pub(crate) fn service_url(&self) -> Url {
        self.base_url(None)
    }

    /// URL of a bucket (bucket-level operations).
    pub(crate) fn bucket_url_for(&self, bucket: &str) -> Url {
        self.base_url(Some(bucket))
    }

    /// URL of the configured bucket.
    pub(crate) fn bucket_url(&self) -> Url {
        self.base_url(Some(self.config.bucket()))
    }

    /// URL of an object in the configured bucket.
    pub fn object_url(&self, key: &str) -> Url {
        let mut url = self.bucket_url();
        if !url.path.ends_with('/') {
            url.path.push('/');
        }
        url.path.push_str(key);
        url
    }

    /// The `x-amz-copy-source` value for a key in the configured bucket.
    pub(crate) fn copy_source(&self, key: &str, version_id: Option<&str>) -> String {
        let mut s = format!("/{}/{}", self.config.bucket(), percent::encode(key, true));
        if let Some(v) = version_id {
            s.push_str("?versionId=");
            s.push_str(&percent::encode(v, false));
        }
        s
    }

    fn signing_time(&self) -> Timestamp {
        let now = self.clock.now_ms();
        let adjusted = if self.skew_ms >= 0 {
            now.saturating_add(self.skew_ms.unsigned_abs())
        } else {
            now.saturating_sub(self.skew_ms.unsigned_abs())
        };
        Timestamp::from_ms(adjusted)
    }

    fn sign(&self, req: &mut HttpRequest) -> Result<()> {
        let creds = self.config.credentials();
        let params = SigningParams {
            access_key_id: &creds.access_key_id,
            secret_access_key: &creds.secret_access_key,
            session_token: creds.session_token.as_ref(),
            region: self.config.region(),
            service: "s3",
            time: self.signing_time(),
        };
        sigv4::sign(req, &params, PayloadHash::Body)
    }

    /// Refuse plain HTTP to anything but loopback unless the config allows it: SigV4 signs but
    /// does not encrypt, whichever transport moves the bytes.
    fn check_cleartext(&self, url: &Url) -> Result<()> {
        if url.scheme == crate::http::Scheme::Http
            && !url.is_loopback()
            && !self.config.allows_insecure_http()
        {
            return Err(Error::invalid(
                "endpoint",
                "plain http to a non-loopback host sends data and tokens in the clear; use https \
                 or Config::with_insecure_http",
            ));
        }
        Ok(())
    }

    /// Sign `req` as this client would and return it, without sending (for hosts that send
    /// requests themselves).
    pub fn prepare(&self, mut req: HttpRequest) -> Result<HttpRequest> {
        self.check_cleartext(&req.url)?;
        self.sign(&mut req)?;
        Ok(req)
    }

    fn learn_date(&mut self, resp: &HttpResponse) {
        if let Some(date) = resp
            .headers
            .get("date")
            .and_then(|d| parse_http_date(d).ok())
        {
            self.server_time = Some((date.as_ms(), self.clock.now_ms()));
        }
    }

    fn emit(&mut self, event: OpEvent) {
        if let Some(obs) = self.observer.as_mut() {
            obs(&event);
        }
    }

    /// Attempts the last call took: more than one means an earlier attempt may have been
    /// applied even though its answer never came.
    pub(crate) fn last_attempts(&self) -> u32 {
        self.attempts
    }

    /// Sign, send, retry and map one call.
    pub(crate) fn execute(&mut self, call: Call) -> Result<HttpResponse> {
        self.call.cancel.check()?;
        self.check_cleartext(&call.req.url)?;
        let policy = self.config.retry();
        let attempts = policy.max_attempts.max(1);
        let retry_safe = match call.retry {
            Retry::Safe => true,
            Retry::ByMethod => call.req.method.is_idempotent(),
        };
        let upload = call.phase == Phase::Upload;
        let out_len = call.req.body.len() as u64;
        self.call.report(
            call.op,
            &call.key,
            call.phase,
            0,
            if upload { Some(out_len) } else { None },
        );
        let mut attempt = 0;
        loop {
            attempt += 1;
            self.attempts = attempt;
            self.call.cancel.check()?;
            let mut req = call.req.clone();
            self.sign(&mut req)?;
            let started = self.clock.now_ms();
            let sent = self
                .transport
                .send_cancellable(&req, &self.call.cancel)
                .map_err(Error::normalize_cancelled);
            let (status, bytes_in) = match &sent {
                Ok(r) => (Some(r.status), r.body.len() as u64),
                Err(_) => (None, 0),
            };
            let result = sent.and_then(|r| {
                self.learn_date(&r);
                check_response(r, call.error_in_body)
            });
            let duration_ms = self.clock.now_ms().saturating_sub(started);
            self.emit(OpEvent {
                op: call.op,
                key: call.key.clone(),
                attempt,
                started_ms: started,
                duration_ms,
                status,
                bytes_out: req.body.len() as u64,
                bytes_in,
                error: result.as_ref().err().map(ToString::to_string),
            });
            match result {
                Ok(r) => {
                    let moved = if upload { out_len } else { r.body.len() as u64 };
                    self.call
                        .report(call.op, &call.key, call.phase, moved, Some(moved));
                    return Ok(r);
                }
                Err(e) if retry_safe && attempt < attempts && e.is_retryable() => {
                    if let Error::Service(se) = &e
                        && se.code == "RequestTimeTooSkewed"
                        && let Some(server) = self.server_time_ms()
                    {
                        self.skew_ms = server as i64 - self.clock.now_ms() as i64;
                    }
                    self.calls = self.calls.wrapping_add(1);
                    let seed = (started ^ self.calls.rotate_left(32) ^ u64::from(attempt)) | 1;
                    self.sleeper
                        .sleep_cancellable(policy.delay_ms(attempt, seed), &self.call.cancel)?;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// The unsigned HTTP request for `raw` (sign it with [`S3Client::prepare`]), for hosts that
    /// move bytes themselves.
    pub fn build_raw(&self, raw: &RawRequest) -> Result<HttpRequest> {
        let mut url = match &raw.key {
            Some(k) => {
                validate_key(k)?;
                self.object_url(k)
            }
            None => self.bucket_url(),
        };
        url.query.clone_from(&raw.query);
        self.check_cleartext(&url)?;
        let mut req = HttpRequest::new(raw.method, url).with_body(raw.body.clone());
        for (k, v) in &raw.headers {
            set_header(&mut req, k, v)?;
        }
        Ok(req)
    }

    /// Sign and send any request (the escape hatch to the whole S3 API).
    pub fn raw(&mut self, raw: RawRequest) -> Result<HttpResponse> {
        let req = self.build_raw(&raw)?;
        let key = raw.key.unwrap_or_default();
        self.execute(Call::new("Raw", &key, req))
    }

    /// A presigned URL granting `method` on `key` for `expires_secs` seconds.
    pub fn presign(&self, method: Method, key: &str, expires_secs: u32) -> Result<String> {
        validate_key(key)?;
        let req = HttpRequest::new(method, self.object_url(key));
        let creds = self.config.credentials();
        let params = SigningParams {
            access_key_id: &creds.access_key_id,
            secret_access_key: &creds.secret_access_key,
            session_token: creds.session_token.as_ref(),
            region: self.config.region(),
            service: "s3",
            time: self.signing_time(),
        };
        sigv4::presign(&req, &params, expires_secs)
    }
}

#[cfg(test)]
#[path = "client_suites_test.rs"]
mod tests;
