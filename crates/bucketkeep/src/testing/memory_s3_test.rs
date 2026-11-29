use super::*;
use crate::adapter::Fault;
use crate::http::{HttpRequest, HttpResponse, Method, Transport, Url};
use crate::sigv4::{PayloadHash, SigningParams, sign};
use crate::time::FixedClock;
use crate::xml;
use std::sync::Arc;

const AK: &str = "test-access";
const SK: &str = "test-secret";

fn server() -> MemoryS3 {
    let s = MemoryS3::new(Arc::new(FixedClock::new(1_700_000_000_000)));
    s.add_credentials(AK, SK);
    s.create_bucket("b");
    s
}

fn send(
    s: &mut MemoryS3,
    method: Method,
    target: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> HttpResponse {
    let url = Url::parse(&format!("http://s3.test{target}")).unwrap();
    let mut req = HttpRequest::new(method, url).with_body(body.to_vec());
    for (k, v) in headers {
        req.headers.set(*k, *v);
    }
    let secret = crate::Secret::from(SK);
    let p = SigningParams {
        access_key_id: AK,
        secret_access_key: &secret,
        session_token: None,
        region: "us-east-1",
        service: "s3",
        time: crate::time::Timestamp::from_ms(1_700_000_000_000),
    };
    sign(&mut req, &p, PayloadHash::Body).unwrap();
    s.send(&req).unwrap()
}

fn body_xml(r: &HttpResponse) -> xml::Element {
    xml::parse(&r.body).unwrap()
}

#[test]
fn stores_and_returns_object_when_put_then_get() {
    // Arrange
    let mut s = server();
    send(
        &mut s,
        Method::Put,
        "/b/a/b.txt",
        &[("content-type", "text/plain"), ("x-amz-meta-k", "v")],
        b"hello",
    );
    // Act
    let r = send(&mut s, Method::Get, "/b/a/b.txt", &[], b"");
    // Assert
    assert_eq!(r.status, 200);
    assert_eq!(r.body, b"hello");
    assert_eq!(
        r.headers.get("etag"),
        Some("\"5d41402abc4b2a76b9719d911017c592\"")
    );
    assert_eq!(r.headers.get("content-type"), Some("text/plain"));
    assert_eq!(r.headers.get("x-amz-meta-k"), Some("v"));
    assert!(r.headers.get("date").is_some());
}

#[test]
fn answers_403_when_signature_is_wrong() {
    // Arrange
    let mut s = server();
    let req = HttpRequest::new(Method::Get, Url::parse("http://s3.test/b/k").unwrap())
        .with_header("authorization", "AWS4-HMAC-SHA256 Credential=x/20231114/us-east-1/s3/aws4_request,SignedHeaders=host,Signature=00")
        .with_header("x-amz-date", "20231114T221320Z")
        .with_header("x-amz-content-sha256", "UNSIGNED-PAYLOAD");
    // Act
    let r = s.send(&req).unwrap();
    // Assert
    assert_eq!(r.status, 403);
    assert_eq!(
        body_xml(&r).child_text("Code").as_deref(),
        Some("SignatureDoesNotMatch")
    );
}

#[test]
fn answers_404_with_code_when_key_or_bucket_is_missing() {
    // Arrange
    let mut s = server();
    // Act
    let key = send(&mut s, Method::Get, "/b/nope", &[], b"");
    let bucket = send(&mut s, Method::Get, "/nobucket/k", &[], b"");
    // Assert
    assert_eq!(key.status, 404);
    assert_eq!(
        body_xml(&key).child_text("Code").as_deref(),
        Some("NoSuchKey")
    );
    assert_eq!(
        body_xml(&bucket).child_text("Code").as_deref(),
        Some("NoSuchBucket")
    );
}

#[test]
fn serves_range_when_get_asks_for_bytes() {
    // Arrange
    let mut s = server();
    send(&mut s, Method::Put, "/b/k", &[], b"0123456789");
    // Act
    let mid = send(&mut s, Method::Get, "/b/k", &[("range", "bytes=2-4")], b"");
    let tail = send(&mut s, Method::Get, "/b/k", &[("range", "bytes=-3")], b"");
    let bad = send(&mut s, Method::Get, "/b/k", &[("range", "bytes=20-")], b"");
    // Assert
    assert_eq!((mid.status, mid.body.as_slice()), (206, &b"234"[..]));
    assert_eq!(mid.headers.get("content-range"), Some("bytes 2-4/10"));
    assert_eq!(tail.body, b"789");
    assert_eq!(bad.status, 416);
}

#[test]
fn enforces_preconditions_when_put_is_conditional() {
    // Arrange
    let mut s = server();
    let first = send(
        &mut s,
        Method::Put,
        "/b/k",
        &[("if-none-match", "*")],
        b"v1",
    );
    let etag = first.headers.get("etag").unwrap().to_string();
    // Act
    let again = send(
        &mut s,
        Method::Put,
        "/b/k",
        &[("if-none-match", "*")],
        b"v2",
    );
    let stale = send(
        &mut s,
        Method::Put,
        "/b/k",
        &[("if-match", "\"0000\"")],
        b"v2",
    );
    let fresh = send(&mut s, Method::Put, "/b/k", &[("if-match", &etag)], b"v2");
    // Assert
    assert_eq!(first.status, 200);
    assert_eq!(again.status, 412);
    assert_eq!(stale.status, 412);
    assert_eq!(fresh.status, 200);
}

#[test]
fn ignores_conditional_headers_when_store_lacks_support() {
    // Arrange
    let mut s = server();
    s.set_conditional_writes(false);
    send(&mut s, Method::Put, "/b/k", &[], b"v1");
    // Act
    let r = send(
        &mut s,
        Method::Put,
        "/b/k",
        &[("if-none-match", "*")],
        b"v2",
    );
    // Assert
    assert_eq!(r.status, 200);
    assert_eq!(send(&mut s, Method::Get, "/b/k", &[], b"").body, b"v2");
}

#[test]
fn answers_304_when_get_if_none_match_matches() {
    // Arrange
    let mut s = server();
    let etag = send(&mut s, Method::Put, "/b/k", &[], b"v")
        .headers
        .get("etag")
        .unwrap()
        .to_string();
    // Act
    let r = send(
        &mut s,
        Method::Get,
        "/b/k",
        &[("if-none-match", &etag)],
        b"",
    );
    // Assert
    assert_eq!(r.status, 304);
}

#[test]
fn rejects_put_when_content_md5_mismatches() {
    // Arrange
    let mut s = server();
    // Act
    let r = send(
        &mut s,
        Method::Put,
        "/b/k",
        &[("content-md5", "AAAAAAAAAAAAAAAAAAAAAA==")],
        b"v",
    );
    // Assert
    assert_eq!(r.status, 400);
    assert_eq!(
        body_xml(&r).child_text("Code").as_deref(),
        Some("BadDigest")
    );
}

#[test]
fn pages_listing_when_list_v2_has_more_keys_than_max() {
    // Arrange
    let mut s = server();
    for k in ["a/1", "a/2", "a/3", "b/1", "c"] {
        send(&mut s, Method::Put, &format!("/b/{k}"), &[], b"x");
    }
    // Act
    let p1 = body_xml(&send(
        &mut s,
        Method::Get,
        "/b?list-type=2&max-keys=2",
        &[],
        b"",
    ));
    let token = p1.child_text("NextContinuationToken").unwrap();
    let p2 = body_xml(&send(
        &mut s,
        Method::Get,
        &format!("/b?list-type=2&max-keys=10&continuation-token={token}"),
        &[],
        b"",
    ));
    // Assert
    let keys = |e: &xml::Element| {
        e.children_named("Contents")
            .filter_map(|c| c.child_text("Key"))
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(&p1), ["a/1", "a/2"]);
    assert_eq!(p1.child_text("IsTruncated").as_deref(), Some("true"));
    assert_eq!(keys(&p2), ["a/3", "b/1", "c"]);
    assert_eq!(p2.child_text("IsTruncated").as_deref(), Some("false"));
}

#[test]
fn groups_common_prefixes_when_list_uses_delimiter() {
    // Arrange
    let mut s = server();
    for k in ["a/1", "a/2", "b/x/1", "top"] {
        send(&mut s, Method::Put, &format!("/b/{k}"), &[], b"x");
    }
    // Act
    let r = body_xml(&send(
        &mut s,
        Method::Get,
        "/b?list-type=2&delimiter=%2F",
        &[],
        b"",
    ));
    // Assert
    let prefixes: Vec<String> = r
        .children_named("CommonPrefixes")
        .filter_map(|c| c.child_text("Prefix"))
        .collect();
    let keys: Vec<String> = r
        .children_named("Contents")
        .filter_map(|c| c.child_text("Key"))
        .collect();
    assert_eq!(prefixes, ["a/", "b/"]);
    assert_eq!(keys, ["top"]);
}

#[test]
fn starts_after_key_when_list_has_start_after() {
    // Arrange
    let mut s = server();
    for k in ["j/0001", "j/0002", "j/0003"] {
        send(&mut s, Method::Put, &format!("/b/{k}"), &[], b"x");
    }
    // Act
    let r = body_xml(&send(
        &mut s,
        Method::Get,
        "/b?list-type=2&prefix=j%2F&start-after=j%2F0001",
        &[],
        b"",
    ));
    // Assert
    let keys: Vec<String> = r
        .children_named("Contents")
        .filter_map(|c| c.child_text("Key"))
        .collect();
    assert_eq!(keys, ["j/0002", "j/0003"]);
}

#[test]
fn copies_object_when_put_has_copy_source() {
    // Arrange
    let mut s = server();
    send(
        &mut s,
        Method::Put,
        "/b/src",
        &[("x-amz-meta-a", "1")],
        b"data",
    );
    // Act
    let r = send(
        &mut s,
        Method::Put,
        "/b/dst",
        &[("x-amz-copy-source", "/b/src")],
        b"",
    );
    // Assert
    assert_eq!(r.status, 200);
    assert!(body_xml(&r).child_text("ETag").is_some());
    let got = send(&mut s, Method::Get, "/b/dst", &[], b"");
    assert_eq!(got.body, b"data");
    assert_eq!(got.headers.get("x-amz-meta-a"), Some("1"));
}

#[test]
fn deletes_batch_when_post_delete_lists_keys() {
    // Arrange
    let mut s = server();
    for k in ["x", "y"] {
        send(&mut s, Method::Put, &format!("/b/{k}"), &[], b"1");
    }
    let doc = b"<Delete><Object><Key>x</Key></Object><Object><Key>y</Key></Object><Object><Key>z</Key></Object></Delete>";
    let md5 = crate::encoding::base64::encode(&crate::crypto::md5(doc));
    // Act
    let r = send(
        &mut s,
        Method::Post,
        "/b?delete",
        &[("content-md5", &md5)],
        doc,
    );
    // Assert
    assert_eq!(r.status, 200);
    assert_eq!(body_xml(&r).children_named("Deleted").count(), 3);
    assert_eq!(send(&mut s, Method::Get, "/b/x", &[], b"").status, 404);
}

#[test]
fn assembles_object_when_multipart_upload_completes() {
    // Arrange
    let mut s = server();
    s.set_min_part_size(1);
    let init = body_xml(&send(&mut s, Method::Post, "/b/big?uploads", &[], b""));
    let id = init.child_text("UploadId").unwrap();
    let e1 = send(
        &mut s,
        Method::Put,
        &format!("/b/big?partNumber=1&uploadId={id}"),
        &[],
        b"hello ",
    )
    .headers
    .get("etag")
    .unwrap()
    .to_string();
    let e2 = send(
        &mut s,
        Method::Put,
        &format!("/b/big?partNumber=2&uploadId={id}"),
        &[],
        b"world",
    )
    .headers
    .get("etag")
    .unwrap()
    .to_string();
    let parts = body_xml(&send(
        &mut s,
        Method::Get,
        &format!("/b/big?uploadId={id}"),
        &[],
        b"",
    ));
    let doc = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{e1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{e2}</ETag></Part></CompleteMultipartUpload>"
    );
    // Act
    let done = send(
        &mut s,
        Method::Post,
        &format!("/b/big?uploadId={id}"),
        &[],
        doc.as_bytes(),
    );
    // Assert
    assert_eq!(parts.children_named("Part").count(), 2);
    assert_eq!(done.status, 200);
    assert!(
        body_xml(&done)
            .child_text("ETag")
            .unwrap()
            .ends_with("-2\"")
    );
    assert_eq!(
        send(&mut s, Method::Get, "/b/big", &[], b"").body,
        b"hello world"
    );
}

#[test]
fn rejects_completion_when_part_is_too_small() {
    // Arrange
    let mut s = server();
    let id = body_xml(&send(&mut s, Method::Post, "/b/k?uploads", &[], b""))
        .child_text("UploadId")
        .unwrap();
    let e1 = send(
        &mut s,
        Method::Put,
        &format!("/b/k?partNumber=1&uploadId={id}"),
        &[],
        b"tiny",
    )
    .headers
    .get("etag")
    .unwrap()
    .to_string();
    let e2 = send(
        &mut s,
        Method::Put,
        &format!("/b/k?partNumber=2&uploadId={id}"),
        &[],
        b"tiny",
    )
    .headers
    .get("etag")
    .unwrap()
    .to_string();
    let doc = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{e1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{e2}</ETag></Part></CompleteMultipartUpload>"
    );
    // Act
    let r = send(
        &mut s,
        Method::Post,
        &format!("/b/k?uploadId={id}"),
        &[],
        doc.as_bytes(),
    );
    // Assert
    assert_eq!(r.status, 400);
    assert_eq!(
        body_xml(&r).child_text("Code").as_deref(),
        Some("EntityTooSmall")
    );
}

#[test]
fn forgets_upload_when_aborted() {
    // Arrange
    let mut s = server();
    let id = body_xml(&send(&mut s, Method::Post, "/b/k?uploads", &[], b""))
        .child_text("UploadId")
        .unwrap();
    // Act
    let r = send(
        &mut s,
        Method::Delete,
        &format!("/b/k?uploadId={id}"),
        &[],
        b"",
    );
    // Assert
    assert_eq!(r.status, 204);
    let listed = body_xml(&send(&mut s, Method::Get, "/b?uploads", &[], b""));
    assert_eq!(listed.children_named("Upload").count(), 0);
}

#[test]
fn keeps_versions_when_versioning_is_enabled() {
    // Arrange
    let mut s = server();
    let cfg = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
    send(&mut s, Method::Put, "/b?versioning", &[], cfg);
    let v1 = send(&mut s, Method::Put, "/b/k", &[], b"one")
        .headers
        .get("x-amz-version-id")
        .unwrap()
        .to_string();
    send(&mut s, Method::Put, "/b/k", &[], b"two");
    send(&mut s, Method::Delete, "/b/k", &[], b"");
    // Act
    let latest = send(&mut s, Method::Get, "/b/k", &[], b"");
    let old = send(
        &mut s,
        Method::Get,
        &format!("/b/k?versionId={v1}"),
        &[],
        b"",
    );
    let versions = body_xml(&send(&mut s, Method::Get, "/b?versions", &[], b""));
    // Assert
    assert_eq!(latest.status, 404);
    assert_eq!(old.body, b"one");
    assert_eq!(versions.children_named("Version").count(), 2);
    assert_eq!(versions.children_named("DeleteMarker").count(), 1);
}

#[test]
fn stores_object_tags_when_tagging_is_put() {
    // Arrange
    let mut s = server();
    send(&mut s, Method::Put, "/b/k", &[], b"v");
    let doc = b"<Tagging><TagSet><Tag><Key>team</Key><Value>a</Value></Tag></TagSet></Tagging>";
    // Act
    send(&mut s, Method::Put, "/b/k?tagging", &[], doc);
    let r = body_xml(&send(&mut s, Method::Get, "/b/k?tagging", &[], b""));
    // Assert
    let tag = r.child("TagSet").and_then(|t| t.child("Tag")).unwrap();
    assert_eq!(tag.child_text("Key").as_deref(), Some("team"));
}

#[test]
fn keeps_bucket_config_when_subresource_is_put() {
    // Arrange
    let mut s = server();
    let policy = br#"{"Version":"2012-10-17","Statement":[]}"#;
    // Act
    let missing = send(&mut s, Method::Get, "/b?policy", &[], b"");
    send(&mut s, Method::Put, "/b?policy", &[], policy);
    let got = send(&mut s, Method::Get, "/b?policy", &[], b"");
    // Assert
    assert_eq!(
        body_xml(&missing).child_text("Code").as_deref(),
        Some("NoSuchBucketPolicy")
    );
    assert_eq!(got.body, policy);
}

#[test]
fn lists_buckets_when_root_is_requested() {
    // Arrange
    let mut s = server();
    send(&mut s, Method::Put, "/second", &[], b"");
    // Act
    let r = body_xml(&send(&mut s, Method::Get, "/", &[], b""));
    // Assert
    let names: Vec<String> = r
        .child("Buckets")
        .map(|b| {
            b.children_named("Bucket")
                .filter_map(|x| x.child_text("Name"))
                .collect()
        })
        .unwrap_or_default();
    assert_eq!(names, ["b", "second"]);
}

#[test]
fn refuses_bucket_delete_when_bucket_has_objects() {
    // Arrange
    let mut s = server();
    send(&mut s, Method::Put, "/b/k", &[], b"v");
    // Act
    let r = send(&mut s, Method::Delete, "/b", &[], b"");
    // Assert
    assert_eq!(r.status, 409);
    assert_eq!(
        body_xml(&r).child_text("Code").as_deref(),
        Some("BucketNotEmpty")
    );
}

#[test]
fn routes_to_bucket_when_virtual_host_style_is_used() {
    // Arrange
    let mut s = server();
    send(&mut s, Method::Put, "/b/k", &[], b"vh");
    let url = Url::parse("http://b.s3.test/k").unwrap();
    let mut req = HttpRequest::new(Method::Get, url);
    let secret = crate::Secret::from(SK);
    let p = SigningParams {
        access_key_id: AK,
        secret_access_key: &secret,
        session_token: None,
        region: "us-east-1",
        service: "s3",
        time: crate::time::Timestamp::from_ms(1_700_000_000_000),
    };
    sign(&mut req, &p, PayloadHash::Body).unwrap();
    // Act
    let r = s.send(&req).unwrap();
    // Assert
    assert_eq!(r.body, b"vh");
}

#[test]
fn injects_fault_when_rule_matches_request() {
    // Arrange
    let mut s = server();
    s.fail_next(|r| r.method == Method::Put, Fault::Status(503, "SlowDown"));
    s.fail_next(|r| r.method == Method::Put, Fault::DropAfterApply);
    // Act
    let throttled = send(&mut s, Method::Put, "/b/k", &[], b"v1");
    let url = Url::parse("http://s3.test/b/k").unwrap();
    let mut req = HttpRequest::new(Method::Put, url).with_body(b"v2".to_vec());
    let secret = crate::Secret::from(SK);
    let p = SigningParams {
        access_key_id: AK,
        secret_access_key: &secret,
        session_token: None,
        region: "us-east-1",
        service: "s3",
        time: crate::time::Timestamp::from_ms(1_700_000_000_000),
    };
    sign(&mut req, &p, PayloadHash::Body).unwrap();
    let dropped = s.send(&req);
    // Assert
    assert_eq!(throttled.status, 503);
    assert!(matches!(dropped, Err(crate::Error::Transport { .. })));
    assert_eq!(
        send(&mut s, Method::Get, "/b/k", &[], b"").body,
        b"v2",
        "applied before the drop"
    );
}

#[test]
fn records_requests_when_traffic_flows() {
    // Arrange
    let mut s = server();
    send(&mut s, Method::Put, "/b/k", &[], b"v");
    // Act
    let seen = s.requests();
    // Assert
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, Method::Put);
    assert_eq!(seen[0].path, "/b/k");
}

#[test]
fn serves_object_when_inserted_directly() {
    // Arrange
    let server = server();
    // Act
    server.insert("b", "direct", b"raw".to_vec());
    // Assert
    assert_eq!(server.object("b", "direct").as_deref(), Some(&b"raw"[..]));
}

#[test]
fn encodes_listed_keys_when_url_encoding_is_requested() {
    // Arrange
    let mut s = server();
    send(&mut s, Method::Put, "/b/dir/a%20b%2Bc", &[], b"x");
    // Act
    let plain = send(&mut s, Method::Get, "/b?list-type=2", &[], b"");
    let encoded = send(
        &mut s,
        Method::Get,
        "/b?list-type=2&encoding-type=url",
        &[],
        b"",
    );
    // Assert
    let key = |r: &HttpResponse| {
        body_xml(r)
            .child("Contents")
            .and_then(|c| c.child_text("Key"))
            .unwrap()
    };
    assert_eq!(key(&plain), "dir/a b+c");
    assert_eq!(key(&encoded), "dir/a+b%2Bc");
    assert_eq!(
        body_xml(&encoded).child_text("EncodingType").as_deref(),
        Some("url")
    );
}
