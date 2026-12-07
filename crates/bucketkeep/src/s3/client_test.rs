use super::test_support::{T0, client};
use super::*;
use crate::http::Method;
use crate::s3::PutObject;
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
    let out = c.raw(RawRequest {
        method: Method::Post,
        key: Some("k".into()),
        query: vec![("uploads".into(), String::new())],
        headers: Vec::new(),
        body: Vec::new(),
    });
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
    fn send(&mut self, req: &crate::http::HttpRequest) -> crate::Result<crate::http::HttpResponse> {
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
