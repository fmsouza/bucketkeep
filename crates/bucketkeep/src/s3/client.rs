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
mod tests {
    use super::*;
    use crate::http::Method;
    use crate::s3::PutObject;
    use crate::s3::test_support::{T0, client};
    use crate::testing::Fault;

    #[test]
    fn addresses_path_style_when_config_says_so() {
        // Arrange
        let (c, _, _) = client();
        // Act
        let url = c.object_url("a b/c.txt");
        // Assert
        assert_eq!(url.to_string(), "http://127.0.0.1:9000/bkt/a%20b/c.txt");
    }

    #[test]
    fn retries_then_succeeds_when_server_throttles_once() {
        // Arrange
        let (mut c, server, _) = client();
        server.fail_next(|r| r.method == Method::Put, Fault::Status(503, "SlowDown"));
        // Act
        let out = c.put_object(PutObject::new("k", b"v".to_vec()));
        // Assert
        assert!(out.is_ok());
        assert_eq!(server.requests().len(), 2);
    }

    #[test]
    fn gives_up_when_attempts_are_exhausted() {
        // Arrange
        let (mut c, server, _) = client();
        for _ in 0..4 {
            server.fail_next(|_| true, Fault::DropBeforeApply);
        }
        // Act
        let out = c.put_object(PutObject::new("k", b"v".to_vec()));
        // Assert
        assert!(matches!(out, Err(crate::Error::Transport { .. })));
        assert_eq!(server.requests().len(), 4);
    }

    #[test]
    fn does_not_retry_when_request_is_not_idempotent() {
        // Arrange
        let (mut c, server, _) = client();
        server.fail_next(
            |r| r.method == Method::Post,
            Fault::Status(500, "InternalError"),
        );
        // Act
        let out = c.create_multipart_upload("k", &crate::s3::UploadOptions::default());
        // Assert
        assert!(out.is_err());
        assert_eq!(server.requests().len(), 1);
    }

    #[test]
    fn maps_service_error_when_server_answers_xml_error() {
        // Arrange
        let (mut c, server, _) = client();
        server.fail_next(|_| true, Fault::Status(400, "InvalidArgument"));
        // Act
        let err = c
            .put_object(PutObject::new("k", b"v".to_vec()))
            .unwrap_err();
        // Assert
        match err {
            crate::Error::Service(e) => {
                assert_eq!(e.status, 400);
                assert_eq!(e.code, "InvalidArgument");
                assert!(e.request_id.is_some());
            }
            other => panic!("expected a service error, got {other:?}"),
        }
    }

    #[test]
    fn learns_server_time_when_response_has_date_header() {
        // Arrange
        let (mut c, _, clock) = client();
        clock.set(T0 + 3_600_000);
        // Act
        c.put_object(PutObject::new("k", b"v".to_vec())).unwrap();
        // Assert
        assert_eq!(c.server_time_ms(), Some(T0 + 3_600_000));
    }

    #[test]
    fn reports_each_call_when_observer_is_set() {
        // Arrange
        let (c, _, _) = client();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = seen.clone();
        let mut c = c.with_observer(Box::new(move |e: &OpEvent| {
            sink.lock().unwrap().push(e.clone())
        }));
        // Act
        c.put_object(PutObject::new("k", b"hello".to_vec()))
            .unwrap();
        // Assert
        let events = seen.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].op, "PutObject");
        assert_eq!(events[0].key, "k");
        assert_eq!(events[0].status, Some(200));
        assert_eq!(events[0].bytes_out, 5);
    }

    #[test]
    fn retries_copy_when_server_answers_200_with_error_body() {
        // Arrange
        let (mut c, server, _) = client();
        c.put_object(PutObject::new("src", b"data".to_vec()))
            .unwrap();
        server.clear_requests();
        server.fail_next(
            |r| r.headers.contains("x-amz-copy-source"),
            Fault::Status(200, "InternalError"),
        );
        // Act
        let out = c.copy_object(crate::s3::CopyObject::new("src", "dst"));
        // Assert
        assert!(out.is_ok());
        assert_eq!(server.requests().len(), 2);
    }

    #[test]
    fn maps_precondition_when_server_reports_conditional_conflict() {
        // Arrange
        let (mut c, server, _) = client();
        server.fail_next(|_| true, Fault::Status(409, "ConditionalRequestConflict"));
        // Act
        let out = c.put_object(PutObject::new("k", b"v".to_vec()));
        // Assert
        assert!(matches!(out, Err(crate::Error::Precondition)));
        assert_eq!(server.requests().len(), 1);
    }

    #[test]
    fn rejects_metadata_when_value_holds_line_break() {
        // Arrange
        let (mut c, server, _) = client();
        let mut put = PutObject::new("k", b"v".to_vec());
        put.metadata = vec![("note".into(), "a\r\nx-amz-acl: public-read".into())];
        // Act
        let out = c.put_object(put);
        // Assert
        assert!(matches!(out, Err(crate::Error::InvalidInput { .. })));
        assert!(server.requests().is_empty());
    }

    struct SkewedServer {
        server_ms: u64,
        seen: Vec<String>,
    }

    impl crate::http::Transport for SkewedServer {
        fn send(
            &mut self,
            req: &crate::http::HttpRequest,
        ) -> crate::Result<crate::http::HttpResponse> {
            self.seen
                .push(req.headers.get("x-amz-date").unwrap_or("").to_string());
            let mut headers = crate::http::Headers::new();
            headers.set(
                "date",
                crate::time::Timestamp::from_ms(self.server_ms).http_date(),
            );
            let first = self.seen.len() == 1;
            Ok(crate::http::HttpResponse {
                status: if first { 403 } else { 200 },
                headers,
                body: if first {
                    b"<Error><Code>RequestTimeTooSkewed</Code></Error>".to_vec()
                } else {
                    Vec::new()
                },
            })
        }
    }

    #[test]
    fn corrects_signing_time_when_server_reports_clock_skew() {
        // Arrange
        let clock = std::sync::Arc::new(crate::time::FixedClock::new(T0));
        let server_ms = T0 + 3_600_000;
        let config = crate::s3::Config::new(
            "c",
            "http://127.0.0.1:9000",
            "bkt",
            crate::s3::Credentials::new("ak", "sk"),
        )
        .unwrap();
        let mut c = S3Client::with_clock(
            config,
            SkewedServer {
                server_ms,
                seen: Vec::new(),
            },
            clock,
        );
        // Act
        c.put_object(PutObject::new("k", b"v".to_vec())).unwrap();
        // Assert
        let seen = &c.transport_mut().seen;
        assert_eq!(seen[0], crate::time::Timestamp::from_ms(T0).amz_date());
        assert_eq!(
            seen[1],
            crate::time::Timestamp::from_ms(server_ms).amz_date()
        );
    }

    struct Counter(usize);

    impl crate::http::Transport for Counter {
        fn send(
            &mut self,
            _req: &crate::http::HttpRequest,
        ) -> crate::Result<crate::http::HttpResponse> {
            self.0 += 1;
            Ok(crate::http::HttpResponse {
                status: 200,
                headers: crate::http::Headers::new(),
                body: Vec::new(),
            })
        }
    }

    struct FailsWith(crate::TransportKind, std::rc::Rc<std::cell::Cell<usize>>);

    impl crate::http::Transport for FailsWith {
        fn send(
            &mut self,
            _req: &crate::http::HttpRequest,
        ) -> crate::Result<crate::http::HttpResponse> {
            self.1.set(self.1.get() + 1);
            Err(crate::Error::transport(self.0, "boom"))
        }
    }

    fn failing_client(
        kind: crate::TransportKind,
    ) -> (S3Client<FailsWith>, std::rc::Rc<std::cell::Cell<usize>>) {
        let config = crate::s3::Config::new(
            "c",
            "http://127.0.0.1:9000",
            "bkt",
            crate::s3::Credentials::new("ak", "sk"),
        )
        .unwrap();
        let sends = std::rc::Rc::new(std::cell::Cell::new(0));
        let client = S3Client::with_clock(
            config,
            FailsWith(kind, sends.clone()),
            std::sync::Arc::new(crate::time::FixedClock::new(T0)),
        );
        (client, sends)
    }

    #[test]
    fn stops_after_one_attempt_when_transport_failure_cannot_resolve_itself() {
        // Arrange
        use crate::TransportKind::{Cancelled, Tls, TooLarge};
        let kinds = [Tls, TooLarge, Cancelled];
        // Act
        let sent: Vec<usize> = kinds
            .iter()
            .map(|kind| {
                let (mut c, sends) = failing_client(*kind);
                let out = c.put_object(PutObject::new("k", b"v".to_vec()));
                assert_eq!(out.unwrap_err().transport_kind(), Some(*kind));
                sends.get()
            })
            .collect();
        // Assert
        assert_eq!(sent, [1, 1, 1]);
    }

    #[test]
    fn retries_when_transport_failure_may_pass() {
        // Arrange
        let (mut c, sends) = failing_client(crate::TransportKind::TimedOut);
        // Act
        let out = c.put_object(PutObject::new("k", b"v".to_vec()));
        // Assert
        assert!(out.is_err());
        assert_eq!(sends.get(), 4);
    }

    fn remote_over_http(allow: bool) -> S3Client<Counter> {
        let mut config = crate::s3::Config::new(
            "c",
            "http://s3.example.com",
            "bkt",
            crate::s3::Credentials::new("ak", "sk"),
        )
        .unwrap();
        if allow {
            config = config.with_insecure_http();
        }
        S3Client::with_clock(
            config,
            Counter(0),
            std::sync::Arc::new(crate::time::FixedClock::new(T0)),
        )
    }

    #[test]
    fn refuses_request_when_plain_http_targets_remote_host() {
        // Arrange
        let mut c = remote_over_http(false);
        // Act
        let out = c.head_object("k");
        // Assert
        assert!(
            matches!(out, Err(crate::Error::InvalidInput { .. })),
            "{out:?}"
        );
        assert_eq!(c.transport_mut().0, 0);
    }

    #[test]
    fn refuses_raw_build_when_plain_http_targets_remote_host() {
        // Arrange
        let c = remote_over_http(false);
        let raw = RawRequest {
            method: Method::Get,
            key: Some("k".into()),
            query: Vec::new(),
            headers: Vec::new(),
            body: Vec::new(),
        };
        // Act
        let out = c.build_raw(&raw);
        // Assert
        assert!(matches!(out, Err(crate::Error::InvalidInput { .. })));
    }

    #[test]
    fn sends_request_when_plain_http_is_explicitly_allowed() {
        // Arrange
        let mut c = remote_over_http(true);
        // Act
        let _ = c.head_object("k");
        // Assert
        assert_eq!(c.transport_mut().0, 1);
    }

    #[test]
    fn signs_and_sends_anything_when_raw_request_is_used() {
        // Arrange
        let (mut c, _, _) = client();
        let req = RawRequest {
            method: Method::Get,
            key: None,
            query: vec![("location".into(), String::new())],
            headers: Vec::new(),
            body: Vec::new(),
        };
        // Act
        let resp = c.raw(req).unwrap();
        // Assert
        assert_eq!(resp.status, 200);
        assert!(String::from_utf8_lossy(&resp.body).contains("LocationConstraint"));
    }

    #[test]
    fn builds_unsigned_request_when_raw_is_only_built() {
        // Arrange
        let (c, server, _) = client();
        let raw = RawRequest {
            method: Method::Put,
            key: Some("a b.txt".into()),
            query: vec![("tagging".into(), String::new())],
            headers: vec![("x-amz-meta-k".into(), "v".into())],
            body: b"<Tagging/>".to_vec(),
        };
        // Act
        let req = c.build_raw(&raw).unwrap();
        let signed = c.prepare(req.clone()).unwrap();
        // Assert
        assert_eq!(
            req.url.to_string(),
            "http://127.0.0.1:9000/bkt/a%20b.txt?tagging"
        );
        assert_eq!(req.headers.get("x-amz-meta-k"), Some("v"));
        assert!(req.headers.get("authorization").is_none());
        assert!(signed.headers.get("authorization").is_some());
        assert!(server.requests().is_empty());
    }

    #[test]
    fn rejects_header_when_raw_value_holds_a_line_break() {
        // Arrange
        let (c, _, _) = client();
        let raw = RawRequest {
            method: Method::Get,
            key: Some("k".into()),
            query: Vec::new(),
            headers: vec![("x-amz-meta-k".into(), "v\r\nevil: 1".into())],
            body: Vec::new(),
        };
        // Act
        let out = c.build_raw(&raw);
        // Assert
        assert!(matches!(out, Err(crate::Error::InvalidInput { .. })));
    }
}
