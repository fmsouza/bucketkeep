use std::sync::Arc;

use bucketkeep::encoding::base64;
use bucketkeep::http::Transport;
use bucketkeep::json::{self, Value};
use bucketkeep::testing::MemoryS3;
use bucketkeep::time::{Clock, FixedClock};

use super::*;

const T0: u64 = 1_764_400_000_000;

struct FakeHost {
    server: MemoryS3,
    clock: Arc<FixedClock>,
}

impl Host for FakeHost {
    fn transport(&self) -> Box<dyn Transport> {
        Box::new(self.server.clone())
    }

    fn clock(&self) -> Arc<dyn Clock> {
        self.clock.clone()
    }
}

fn api() -> (Api, MemoryS3) {
    let clock = Arc::new(FixedClock::new(T0));
    let server = MemoryS3::new(clock.clone());
    server.add_credentials("ak", "sk-very-secret");
    server.create_bucket("bkt");
    (
        Api::new(Box::new(FakeHost {
            server: server.clone(),
            clock,
        })),
        server,
    )
}

fn config(client: &str) -> String {
    format!(
        r#"{{"client_id":"{client}","endpoint":"http://127.0.0.1:9000","bucket":"bkt","access_key_id":"ak","secret_access_key":"sk-very-secret"}}"#
    )
}

fn call(api: &mut Api, op: &str, args: &str) -> Value {
    let out = api.call(format!(r#"{{"op":"{op}","args":{args}}}"#).as_bytes());
    json::parse(&String::from_utf8(out).unwrap()).unwrap()
}

fn ok(v: &Value) -> &Value {
    assert_eq!(
        v.get("ok").and_then(Value::as_bool),
        Some(true),
        "{}",
        v.to_json()
    );
    v.get("result").unwrap()
}

fn err_kind(v: &Value) -> &str {
    assert_eq!(
        v.get("ok").and_then(Value::as_bool),
        Some(false),
        "{}",
        v.to_json()
    );
    v.get("error")
        .and_then(|e| e.get("kind"))
        .and_then(Value::as_str)
        .unwrap()
}

fn open(api: &mut Api, client: &str, extra: &str) -> u64 {
    let v = call(
        api,
        "replica.open",
        &format!(r#"{{"config":{}{extra}}}"#, config(client)),
    );
    ok(&v).get("handle").and_then(Value::as_u64).unwrap()
}

#[test]
fn reports_version_when_asked() {
    // Arrange
    let (mut api, _) = api();
    // Act
    let v = call(&mut api, "version", "{}");
    // Assert
    assert_eq!(
        ok(&v).get("version").and_then(Value::as_str),
        Some(env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn returns_error_when_request_is_malformed() {
    // Arrange
    let (mut api, _) = api();
    // Act
    let not_json = json::parse(&String::from_utf8(api.call(b"{nope")).unwrap()).unwrap();
    let unknown = call(&mut api, "replica.fly", "{}");
    let missing = call(&mut api, "replica.get", "{}");
    // Assert
    assert_eq!(err_kind(&not_json), "parse");
    assert_eq!(err_kind(&unknown), "invalid_input");
    assert_eq!(err_kind(&missing), "invalid_input");
}

#[test]
fn signs_request_without_host_when_s3_prepare_is_called() {
    // Arrange
    let (mut api, server) = api();
    let args = format!(
        r#"{{"config":{},"now_ms":{T0},"request":{{"method":"PUT","key":"a b.txt","query":[],"headers":[["content-type","text/plain"]],"body_b64":"{}"}}}}"#,
        config("c"),
        base64::encode(b"hi")
    );
    // Act
    let v = call(&mut api, "s3.prepare", &args);
    // Assert
    let r = ok(&v);
    assert_eq!(r.get("method").and_then(Value::as_str), Some("PUT"));
    assert_eq!(
        r.get("url").and_then(Value::as_str),
        Some("http://127.0.0.1:9000/bkt/a%20b.txt")
    );
    let headers = r.get("headers").and_then(Value::as_array).unwrap();
    let names: Vec<&str> = headers
        .iter()
        .filter_map(|h| h.as_array()?.first()?.as_str())
        .collect();
    assert!(
        names
            .iter()
            .any(|n| n.eq_ignore_ascii_case("authorization")),
        "{names:?}"
    );
    assert!(server.requests().is_empty());
    assert!(!v.to_json().contains("sk-very-secret"));
}

#[test]
fn maps_service_error_when_s3_parse_reads_error_body() {
    // Arrange
    let (mut api, _) = api();
    let body = base64::encode(b"<Error><Code>NoSuchBucket</Code><Message>gone</Message></Error>");
    let args = format!(r#"{{"response":{{"status":404,"headers":[],"body_b64":"{body}"}}}}"#);
    let good = format!(
        r#"{{"response":{{"status":200,"headers":[["etag","\"x\""]],"body_b64":"{}"}}}}"#,
        base64::encode(b"ok")
    );
    // Act
    let bad = call(&mut api, "s3.parse", &args);
    let fine = call(&mut api, "s3.parse", &good);
    // Assert
    assert_eq!(err_kind(&bad), "not_found");
    assert_eq!(ok(&fine).get("status").and_then(Value::as_u64), Some(200));
}

#[test]
fn round_trips_file_when_two_replicas_sync() {
    // Arrange
    let (mut api, _) = api();
    let a = open(&mut api, "a", "");
    let b = open(&mut api, "b", "");
    let data = base64::encode(b"hello wasm");
    // Act
    ok(&call(
        &mut api,
        "replica.put",
        &format!(r#"{{"handle":{a},"path":"notes/a.md","data_b64":"{data}"}}"#),
    ));
    let report = call(&mut api, "replica.sync", &format!(r#"{{"handle":{a}}}"#));
    ok(&call(
        &mut api,
        "replica.sync",
        &format!(r#"{{"handle":{b}}}"#),
    ));
    let got = call(
        &mut api,
        "replica.get",
        &format!(r#"{{"handle":{b},"path":"notes/a.md"}}"#),
    );
    // Assert
    assert_eq!(ok(&report).get("pushed").and_then(Value::as_u64), Some(1));
    assert_eq!(
        ok(&got).get("data_b64").and_then(Value::as_str),
        Some(data.as_str())
    );
}

#[test]
fn reopens_without_network_when_exported_state_is_imported() {
    // Arrange
    let (mut api, server) = api();
    let a = open(&mut api, "a", "");
    ok(&call(
        &mut api,
        "replica.put",
        &format!(
            r#"{{"handle":{a},"path":"p","data_b64":"{}"}}"#,
            base64::encode(b"1")
        ),
    ));
    ok(&call(
        &mut api,
        "replica.sync",
        &format!(r#"{{"handle":{a}}}"#),
    ));
    let state = ok(&call(
        &mut api,
        "replica.export_state",
        &format!(r#"{{"handle":{a}}}"#),
    ))
    .get("state_b64")
    .and_then(Value::as_str)
    .unwrap()
    .to_string();
    ok(&call(
        &mut api,
        "replica.close",
        &format!(r#"{{"handle":{a}}}"#),
    ));
    // Act
    let again = open(&mut api, "a", &format!(r#","state_b64":"{state}""#));
    server.clear_requests();
    let listed = call(
        &mut api,
        "replica.list",
        &format!(r#"{{"handle":{again},"prefix":""}}"#),
    );
    // Assert
    let entries = ok(&listed).as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].get("path").and_then(Value::as_str), Some("p"));
    assert!(server.requests().is_empty());
}

#[test]
fn rejects_handle_when_replica_was_closed() {
    // Arrange
    let (mut api, _) = api();
    let a = open(&mut api, "a", "");
    ok(&call(
        &mut api,
        "replica.close",
        &format!(r#"{{"handle":{a}}}"#),
    ));
    // Act
    let v = call(
        &mut api,
        "replica.stat",
        &format!(r#"{{"handle":{a},"path":"p"}}"#),
    );
    // Assert
    assert_eq!(err_kind(&v), "invalid_input");
}

#[test]
fn restores_old_content_when_history_rev_is_restored() {
    // Arrange
    let (mut api, _) = api();
    let a = open(&mut api, "a", "");
    let put = |api: &mut Api, d: &[u8]| {
        ok(&call(
            api,
            "replica.put",
            &format!(
                r#"{{"handle":{a},"path":"f","data_b64":"{}"}}"#,
                base64::encode(d)
            ),
        ))
        .get("rev")
        .and_then(Value::as_str)
        .unwrap()
        .to_string()
    };
    let first = put(&mut api, b"one");
    put(&mut api, b"two");
    let history = call(
        &mut api,
        "replica.history",
        &format!(r#"{{"handle":{a},"path":"f"}}"#),
    );
    // Act
    ok(&call(
        &mut api,
        "replica.restore",
        &format!(r#"{{"handle":{a},"path":"f","rev":"{first}"}}"#),
    ));
    let got = call(
        &mut api,
        "replica.get",
        &format!(r#"{{"handle":{a},"path":"f"}}"#),
    );
    // Assert
    assert_eq!(ok(&history).as_array().unwrap().len(), 2);
    assert_eq!(
        ok(&got).get("data_b64").and_then(Value::as_str),
        Some(base64::encode(b"one").as_str())
    );
}

#[test]
fn settles_conflict_when_manual_choice_is_sent() {
    // Arrange
    let (mut api, _) = api();
    let manual = r#","options":{"policy":"manual"}"#;
    let a = open(&mut api, "a", manual);
    let b = open(&mut api, "b", manual);
    for (h, d) in [(a, b"from a"), (b, b"from b")] {
        ok(&call(
            &mut api,
            "replica.put",
            &format!(
                r#"{{"handle":{h},"path":"f","data_b64":"{}"}}"#,
                base64::encode(d)
            ),
        ));
        ok(&call(
            &mut api,
            "replica.sync",
            &format!(r#"{{"handle":{h}}}"#),
        ));
    }
    ok(&call(
        &mut api,
        "replica.sync",
        &format!(r#"{{"handle":{a}}}"#),
    ));
    let conflicts = call(
        &mut api,
        "replica.conflicts",
        &format!(r#"{{"handle":{a}}}"#),
    );
    let heads = ok(&conflicts).as_array().unwrap()[0]
        .get("heads")
        .and_then(Value::as_array)
        .unwrap()
        .to_vec();
    let keep = heads[0].as_str().unwrap().to_string();
    // Act
    ok(&call(
        &mut api,
        "replica.resolve",
        &format!(r#"{{"handle":{a},"path":"f","choice":{{"keep":"{keep}"}}}}"#),
    ));
    let after = call(
        &mut api,
        "replica.conflicts",
        &format!(r#"{{"handle":{a}}}"#),
    );
    // Assert
    assert_eq!(heads.len(), 2);
    assert!(ok(&after).as_array().unwrap().is_empty());
}

#[test]
fn deletes_when_routed_policy_prefers_delete_and_reports_the_decision() {
    // Arrange
    let (mut api, _) = api();
    let routed = r#","options":{"resolvers":{"routes":[{"glob":"photos/*/deleted","resolver":"prefer_delete"}],"fallback":"lww"}}"#;
    let a = open(&mut api, "a", routed);
    let b = open(&mut api, "b", routed);
    let step = |api: &mut Api, op: &str, args: String| ok(&call(api, op, &args)).clone();
    step(
        &mut api,
        "replica.put",
        format!(
            r#"{{"handle":{a},"path":"photos/p1/deleted","data_b64":"{}"}}"#,
            base64::encode(b"1")
        ),
    );
    step(&mut api, "replica.sync", format!(r#"{{"handle":{a}}}"#));
    step(&mut api, "replica.sync", format!(r#"{{"handle":{b}}}"#));
    step(
        &mut api,
        "replica.delete",
        format!(r#"{{"handle":{b},"path":"photos/p1/deleted"}}"#),
    );
    step(
        &mut api,
        "replica.put",
        format!(
            r#"{{"handle":{a},"path":"photos/p1/deleted","data_b64":"{}"}}"#,
            base64::encode(b"2")
        ),
    );
    // Act
    step(&mut api, "replica.sync", format!(r#"{{"handle":{b}}}"#));
    let report = step(&mut api, "replica.sync", format!(r#"{{"handle":{a}}}"#));
    step(&mut api, "replica.sync", format!(r#"{{"handle":{b}}}"#));
    let listing = step(
        &mut api,
        "replica.list",
        format!(r#"{{"handle":{a},"prefix":"photos"}}"#),
    );
    // Assert
    let settled = report.get("settled").and_then(Value::as_array).unwrap();
    assert_eq!(settled.len(), 1);
    assert_eq!(
        settled[0].get("path").and_then(Value::as_str),
        Some("photos/p1/deleted")
    );
    assert_eq!(
        settled[0].get("decision").and_then(Value::as_str),
        Some("delete")
    );
    assert!(listing.as_array().unwrap().is_empty());
}

#[test]
fn refuses_options_when_resolver_name_is_unknown() {
    // Arrange
    let (mut api, _) = api();
    let args = format!(
        r#"{{"config":{},"options":{{"resolvers":{{"fallback":"merge_everything"}}}}}}"#,
        config("a")
    );
    // Act
    let v = call(&mut api, "replica.open", &args);
    // Assert
    assert_eq!(err_kind(&v), "invalid_input");
}

#[test]
fn hides_secret_when_open_fails() {
    // Arrange
    let (mut api, _) = api();
    let args = r#"{"config":{"client_id":"bad id!","endpoint":"http://127.0.0.1:9000","bucket":"bkt","access_key_id":"ak","secret_access_key":"sk-very-secret"}}"#;
    // Act
    let v = call(&mut api, "replica.open", args);
    // Assert
    assert_eq!(err_kind(&v), "invalid_input");
    assert!(!v.to_json().contains("sk-very-secret"));
}

#[test]
fn round_trips_http_messages_when_host_bridge_encodes_them() {
    // Arrange
    let req = bucketkeep::http::HttpRequest::new(
        bucketkeep::http::Method::Get,
        bucketkeep::http::Url::parse("http://h/b/k?x=1").unwrap(),
    )
    .with_header("x-a", "1")
    .with_body(b"b".to_vec());
    let resp_json = format!(
        r#"{{"status":201,"headers":[["etag","e"]],"body_b64":"{}"}}"#,
        base64::encode(b"r")
    );
    // Act
    let sent = json::parse(&request_to_json(&req)).unwrap();
    let resp = response_from_json(resp_json.as_bytes()).unwrap();
    let failed = response_from_json(br#"{"error":"connection refused"}"#);
    let typed = response_from_json(br#"{"error":"slow","kind":"timed_out"}"#);
    // Assert
    assert_eq!(
        sent.get("url").and_then(Value::as_str),
        Some("http://h/b/k?x=1")
    );
    assert_eq!(
        sent.get("body_b64").and_then(Value::as_str),
        Some(base64::encode(b"b").as_str())
    );
    assert_eq!(
        (resp.status, resp.headers.get("etag"), resp.body.as_slice()),
        (201, Some("e"), &b"r"[..])
    );
    assert_eq!(
        failed.unwrap_err().transport_kind(),
        Some(bucketkeep::TransportKind::Other)
    );
    assert_eq!(
        typed.unwrap_err().transport_kind(),
        Some(bucketkeep::TransportKind::TimedOut)
    );
}

/// A host whose transport reports that the app abandoned the request.
struct CancellingHost {
    clock: Arc<FixedClock>,
}

struct Abandons;

impl Transport for Abandons {
    fn send(
        &mut self,
        _req: &bucketkeep::http::HttpRequest,
    ) -> bucketkeep::Result<bucketkeep::http::HttpResponse> {
        Err(bucketkeep::Error::transport(
            bucketkeep::TransportKind::Cancelled,
            "the app abandoned the request",
        ))
    }
}

impl Host for CancellingHost {
    fn transport(&self) -> Box<dyn Transport> {
        Box::new(Abandons)
    }

    fn clock(&self) -> Arc<dyn Clock> {
        self.clock.clone()
    }
}

#[test]
fn reports_cancelled_when_the_host_abandons_a_request() {
    // Arrange
    let clock = Arc::new(FixedClock::new(T0));
    let mut api = Api::new(Box::new(CancellingHost { clock }));
    // Act
    let v = call(
        &mut api,
        "replica.open",
        &format!(r#"{{"config":{}}}"#, config("a")),
    );
    // Assert
    assert_eq!(err_kind(&v), "cancelled");
    let error = v.get("error").unwrap();
    assert_eq!(
        error.get("transport_kind").and_then(Value::as_str),
        Some("cancelled")
    );
}

fn remote_prepare(insecure: &str) -> String {
    format!(
        r#"{{"config":{{"client_id":"c","endpoint":"http://s3.example.com","bucket":"bkt","access_key_id":"ak","secret_access_key":"sk"{insecure}}},"now_ms":{T0},"request":{{"method":"GET","key":"k","query":[],"headers":[],"body_b64":""}}}}"#
    )
}

#[test]
fn refuses_prepare_when_plain_http_targets_remote_host() {
    // Arrange
    let (mut api, _) = api();
    // Act
    let refused = call(&mut api, "s3.prepare", &remote_prepare(""));
    let allowed = call(
        &mut api,
        "s3.prepare",
        &remote_prepare(r#","insecure_http":true"#),
    );
    // Assert
    assert_eq!(err_kind(&refused), "invalid_input");
    assert!(ok(&allowed).get("url").is_some());
}

#[test]
fn stages_every_file_when_put_many_is_sent() {
    // Arrange
    let (mut api, _) = api();
    let a = open(&mut api, "a", "");
    let b = open(&mut api, "b", "");
    let one = base64::encode(b"one");
    let two = base64::encode(b"two");
    let entries = format!(
        r#"[{{"path":"m/1","data_b64":"{one}"}},{{"path":"m/2","data_b64":"{two}","mode":420}}]"#
    );
    // Act
    let put = call(
        &mut api,
        "replica.put_many",
        &format!(r#"{{"handle":{a},"entries":{entries}}}"#),
    );
    ok(&call(
        &mut api,
        "replica.sync",
        &format!(r#"{{"handle":{a}}}"#),
    ));
    ok(&call(
        &mut api,
        "replica.sync",
        &format!(r#"{{"handle":{b}}}"#),
    ));
    let got = call(
        &mut api,
        "replica.get",
        &format!(r#"{{"handle":{b},"path":"m/2"}}"#),
    );
    let bad = call(
        &mut api,
        "replica.put_many",
        &format!(r#"{{"handle":{a},"entries":[{{"path":"../x","data_b64":"{one}"}}]}}"#),
    );
    // Assert
    let revs = ok(&put)
        .get("revs")
        .and_then(Value::as_array)
        .map(<[_]>::len);
    assert_eq!(revs, Some(2));
    assert_eq!(
        ok(&got).get("data_b64").and_then(Value::as_str),
        Some(two.as_str())
    );
    assert_eq!(err_kind(&bad), "invalid_input");
}

#[test]
fn lists_clients_when_options_name_them_and_forgets_own_record() {
    // Arrange
    let (mut api, _) = api();
    let a = open(
        &mut api,
        "a",
        r#","options":{"client_info":{"name":"iPad","platform":"ios","app_version":"1.0"}}"#,
    );
    let b = open(
        &mut api,
        "b",
        r#","options":{"client_info":{"name":"Mac","platform":"macos","app_version":"2.0"}}"#,
    );
    for h in [a, b] {
        ok(&call(
            &mut api,
            "replica.sync",
            &format!(r#"{{"handle":{h}}}"#),
        ));
    }
    // Act
    let listed = call(&mut api, "replica.clients", &format!(r#"{{"handle":{a}}}"#));
    ok(&call(
        &mut api,
        "replica.forget_client",
        &format!(r#"{{"handle":{b}}}"#),
    ));
    let after = call(&mut api, "replica.clients", &format!(r#"{{"handle":{a}}}"#));
    // Assert
    let rows = ok(&listed).as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let mac = rows
        .iter()
        .find(|r| r.get("id").and_then(Value::as_str) == Some("b"))
        .unwrap();
    assert_eq!(mac.get("name").and_then(Value::as_str), Some("Mac"));
    assert_eq!(mac.get("platform").and_then(Value::as_str), Some("macos"));
    assert_eq!(mac.get("app_version").and_then(Value::as_str), Some("2.0"));
    assert!(mac.get("last_seen_ms").and_then(Value::as_u64).unwrap() >= T0);
    assert_eq!(ok(&after).as_array().unwrap().len(), 1);
}

fn put(api: &mut Api, h: u64, path: &str) {
    ok(&call(
        api,
        "replica.put",
        &format!(r#"{{"handle":{h},"path":"{path}","data_b64":"MQ=="}}"#),
    ));
}

fn sync(api: &mut Api, h: u64) -> Value {
    ok(&call(api, "replica.sync", &format!(r#"{{"handle":{h}}}"#))).clone()
}

#[test]
fn lists_changed_paths_in_the_report_when_a_remote_replica_writes() {
    // Arrange
    let (mut api, _) = api();
    let a = open(&mut api, "a", "");
    let b = open(&mut api, "b", "");
    put(&mut api, a, "x/one");
    put(&mut api, a, "x/two");
    sync(&mut api, a);
    sync(&mut api, b);
    ok(&call(
        &mut api,
        "replica.rename",
        &format!(r#"{{"handle":{a},"from":"x/one","to":"x/uno"}}"#),
    ));
    sync(&mut api, a);
    // Act
    let report = sync(&mut api, b);
    // Assert
    let changes = report.get("changes").and_then(Value::as_array).unwrap();
    assert_eq!(changes.len(), 1, "{}", report.to_json());
    let c = &changes[0];
    let text = |k: &str| c.get(k).and_then(Value::as_str);
    assert_eq!(text("path"), Some("x/uno"));
    assert_eq!(text("kind"), Some("moved"));
    assert_eq!(text("from"), Some("x/one"));
    assert_eq!(text("client"), Some("a"));
    assert_eq!(text("origin"), Some("remote"));
    assert!(text("rev").is_some() && text("hlc").is_some());
    assert!(matches!(c.get("previous"), Some(Value::Null)));
}

#[test]
fn resumes_from_a_stored_cursor_when_changes_since_is_called() {
    // Arrange
    let (mut api, _) = api();
    let a = open(&mut api, "a", "");
    let start = ok(&call(
        &mut api,
        "replica.change_cursor",
        &format!(r#"{{"handle":{a}}}"#),
    ))
    .get("cursor")
    .and_then(Value::as_str)
    .unwrap()
    .to_string();
    put(&mut api, a, "p");
    put(&mut api, a, "q");
    // Act
    let first = call(
        &mut api,
        "replica.changes_since",
        &format!(r#"{{"handle":{a},"cursor":"{start}"}}"#),
    );
    let next = ok(&first).get("cursor").and_then(Value::as_str).unwrap();
    let rest = call(
        &mut api,
        "replica.changes_since",
        &format!(r#"{{"handle":{a},"cursor":"{next}"}}"#),
    );
    // Assert
    let changes = ok(&first).get("changes").and_then(Value::as_array).unwrap();
    let paths: Vec<_> = changes
        .iter()
        .map(|c| c.get("path").and_then(Value::as_str).unwrap())
        .collect();
    assert_eq!(paths, ["p", "q"]);
    assert_eq!(
        changes[0].get("origin").and_then(Value::as_str),
        Some("local")
    );
    assert!(
        ok(&rest)
            .get("changes")
            .and_then(Value::as_array)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn reports_cursor_expired_when_the_feed_no_longer_reaches_the_cursor() {
    // Arrange
    let (mut api, _) = api();
    let a = open(&mut api, "a", r#","options":{"change_feed_limit":1}"#);
    put(&mut api, a, "p");
    put(&mut api, a, "q");
    // Act
    let from_start = call(
        &mut api,
        "replica.changes_since",
        &format!(r#"{{"handle":{a},"cursor":"0"}}"#),
    );
    let garbage = call(
        &mut api,
        "replica.changes_since",
        &format!(r#"{{"handle":{a},"cursor":"nope"}}"#),
    );
    // Assert
    assert_eq!(err_kind(&from_start), "cursor_expired");
    assert_eq!(err_kind(&garbage), "invalid_input");
}

#[test]
fn imports_history_once_when_entries_carry_original_clients() {
    // Arrange
    let (mut api, _) = api();
    let a = open(&mut api, "a", "");
    let b = open(&mut api, "b", "");
    let one = base64::encode(b"one");
    let entries = format!(
        r#"[{{"path":"h/1","data_b64":"{one}","client":"phone","hlc_ms":1700000000000}},
            {{"path":"h/1","kind":"tombstone","client":"laptop","hlc_ms":1700000001000}},
            {{"path":"h/2","data_b64":"{one}","client":"phone","hlc_ms":1700000002000,"mtime_ms":5}}]"#
    );
    let args = |h: u64| format!(r#"{{"handle":{h},"id":"legacy","entries":{entries}}}"#);
    // Act
    let first = call(&mut api, "replica.import", &args(a));
    let again = call(&mut api, "replica.import", &args(b));
    let status = call(
        &mut api,
        "replica.import_status",
        &format!(r#"{{"handle":{b},"id":"legacy"}}"#),
    );
    ok(&call(
        &mut api,
        "replica.sync",
        &format!(r#"{{"handle":{b}}}"#),
    ));
    let history = call(
        &mut api,
        "replica.history",
        &format!(r#"{{"handle":{b},"path":"h/1"}}"#),
    );
    let bad = call(
        &mut api,
        "replica.import",
        &format!(r#"{{"handle":{a},"id":"x","entries":[{{"path":"p","client":"c"}}]}}"#),
    );
    // Assert
    let report = ok(&first);
    assert_eq!(
        report.get("outcome").and_then(Value::as_str),
        Some("imported")
    );
    assert_eq!(report.get("imported").and_then(Value::as_u64), Some(3));
    assert_eq!(
        ok(&again).get("outcome").and_then(Value::as_str),
        Some("already_done")
    );
    assert_eq!(
        ok(&status).get("state").and_then(Value::as_str),
        Some("done")
    );
    let clients: Vec<&str> = ok(&history)
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r.get("client").and_then(Value::as_str))
        .collect();
    assert_eq!(clients, ["laptop", "phone"]);
    assert_eq!(err_kind(&bad), "invalid_input");
}

#[test]
fn rejects_open_when_client_info_has_no_name() {
    // Arrange
    let (mut api, _) = api();
    // Act
    let v = call(
        &mut api,
        "replica.open",
        &format!(
            r#"{{"config":{},"options":{{"client_info":{{"platform":"ios"}}}}}}"#,
            config("a")
        ),
    );
    // Assert
    assert_eq!(err_kind(&v), "invalid_input");
}
