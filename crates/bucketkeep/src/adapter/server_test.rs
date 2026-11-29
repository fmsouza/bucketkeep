use std::sync::Arc;

use super::*;
use crate::adapter::{BucketEntry, Deleted, PartEntry, UploadEntry};
use crate::http::{HttpRequest, Method, Url};
use crate::testing::MemBackend;
use crate::time::FixedClock;

fn plain() -> S3Adapter<MemBackend> {
    let server = S3Adapter::with_backend(
        MemBackend::new(),
        Arc::new(FixedClock::new(1_700_000_000_000)),
    );
    server.create_bucket("b");
    server
}

fn request(method: Method, target: &str, body: &[u8]) -> HttpRequest {
    HttpRequest::new(
        method,
        Url::parse(&format!("http://s3.test{target}")).unwrap(),
    )
    .with_body(body.to_vec())
}

#[test]
fn serves_unsigned_requests_when_verification_is_off() {
    // Arrange
    let mut server = plain();
    // Act
    let put = server.send(&request(Method::Put, "/b/k", b"v")).unwrap();
    let got = server.send(&request(Method::Get, "/b/k", b"")).unwrap();
    // Assert
    assert_eq!(put.status, 200);
    assert_eq!(got.body, b"v");
}

#[test]
fn answers_403_when_verification_is_on_and_request_is_unsigned() {
    // Arrange
    let mut server = plain();
    server.set_verify_signatures(true);
    server.add_credentials("ak", "sk");
    // Act
    let resp = server.send(&request(Method::Get, "/b/k", b"")).unwrap();
    // Assert
    assert_eq!(resp.status, 403);
}

#[test]
fn keeps_no_request_log_when_recording_was_never_turned_on() {
    // Arrange
    let mut server = plain();
    // Act
    server.send(&request(Method::Get, "/b/k", b"")).unwrap();
    let before = server.requests().len();
    server.record_requests(true);
    server.send(&request(Method::Get, "/b/k", b"")).unwrap();
    // Assert
    assert_eq!(before, 0);
    assert_eq!(server.requests().len(), 1);
}

#[test]
fn shares_one_store_when_the_adapter_is_cloned() {
    // Arrange
    let server = plain();
    let mut writer = server.clone();
    // Act
    writer.send(&request(Method::Put, "/b/k", b"v")).unwrap();
    // Assert
    assert_eq!(server.object("b", "k"), Some(b"v".to_vec()));
    assert_eq!(server.keys("b"), ["k"]);
}

#[test]
fn skips_whole_prefix_runs_when_listing_with_a_delimiter() {
    // Arrange
    let mut server = plain();
    for i in 0..2500 {
        server.insert("b", &format!("big/{i:05}"), vec![0]);
    }
    server.insert("b", "z", vec![0]);
    // Act
    let resp = server
        .send(&request(Method::Get, "/b?list-type=2&delimiter=%2F", b""))
        .unwrap();
    // Assert
    let doc = crate::xml::parse(&resp.body).unwrap();
    assert_eq!(doc.child_text("KeyCount").as_deref(), Some("2"));
    assert_eq!(doc.child_text("IsTruncated").as_deref(), Some("false"));
}

#[test]
fn answers_not_implemented_when_backend_has_no_versioning() {
    // Arrange
    struct Bare(MemBackend);
    impl ObjectBackend for Bare {
        fn list_buckets(&mut self) -> BackendResult<Vec<BucketEntry>> {
            self.0.list_buckets()
        }
        fn bucket_exists(&mut self, name: &str) -> BackendResult<bool> {
            self.0.bucket_exists(name)
        }
        fn create_bucket(&mut self, name: &str, now_ms: u64) -> BackendResult<bool> {
            self.0.create_bucket(name, now_ms)
        }
        fn delete_bucket(&mut self, name: &str) -> BackendResult<()> {
            self.0.delete_bucket(name)
        }
        fn get(&mut self, b: &str, k: &str, v: Option<&str>) -> BackendResult<Found<StoredObject>> {
            self.0.get(b, k, v)
        }
        fn head(&mut self, b: &str, k: &str, v: Option<&str>) -> BackendResult<Found<ObjectInfo>> {
            self.0.head(b, k, v)
        }
        fn put_atomic(&mut self, req: &PutRequest<'_>) -> BackendResult<Stored> {
            self.0.put_atomic(req)
        }
        fn put_if_absent(&mut self, req: &PutRequest<'_>) -> BackendResult<Option<Stored>> {
            self.0.put_if_absent(req)
        }
        fn put_if_match(&mut self, req: &PutRequest<'_>, e: &str) -> BackendResult<Option<Stored>> {
            self.0.put_if_match(req, e)
        }
        fn delete(&mut self, b: &str, k: &str, v: Option<&str>, n: u64) -> BackendResult<Deleted> {
            self.0.delete(b, k, v, n)
        }
        fn list(
            &mut self,
            b: &str,
            p: &str,
            a: &str,
            l: usize,
        ) -> BackendResult<Vec<ListedObject>> {
            self.0.list(b, p, a, l)
        }
        fn create_upload(
            &mut self,
            b: &str,
            k: &str,
            a: &ObjectAttrs,
            n: u64,
        ) -> BackendResult<String> {
            self.0.create_upload(b, k, a, n)
        }
        fn upload(&mut self, b: &str, id: &str) -> BackendResult<Option<UploadEntry>> {
            self.0.upload(b, id)
        }
        fn list_uploads(&mut self, b: &str, p: &str) -> BackendResult<Vec<UploadEntry>> {
            self.0.list_uploads(b, p)
        }
        fn put_part(&mut self, b: &str, id: &str, n: u32, d: &[u8]) -> BackendResult<String> {
            self.0.put_part(b, id, n, d)
        }
        fn list_parts(&mut self, b: &str, id: &str) -> BackendResult<Vec<PartEntry>> {
            self.0.list_parts(b, id)
        }
        fn abort_upload(&mut self, b: &str, id: &str) -> BackendResult<bool> {
            self.0.abort_upload(b, id)
        }
        fn complete_upload(
            &mut self,
            b: &str,
            id: &str,
            n: &[u32],
            now: u64,
        ) -> BackendResult<Stored> {
            self.0.complete_upload(b, id, n, now)
        }
    }
    let mut server = S3Adapter::with_backend(Bare(MemBackend::new()), Arc::new(FixedClock::new(0)));
    server.create_bucket("b");
    let doc = br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#;
    // Act
    let resp = server
        .send(&request(Method::Put, "/b?versioning", doc))
        .unwrap();
    // Assert
    assert_eq!(resp.status, 501);
    assert!(String::from_utf8_lossy(&resp.body).contains("NotImplemented"));
}

#[test]
fn stores_nothing_when_the_cancel_token_is_raised_before_the_request() {
    // Arrange
    let mut server = plain();
    let cancel = crate::CancelToken::new();
    cancel.cancel();
    // Act
    let out = server.send_cancellable(&request(Method::Put, "/b/k", b"v"), &cancel);
    // Assert
    assert_eq!(out, Err(crate::Error::Cancelled));
    assert!(server.keys("b").is_empty());
}
