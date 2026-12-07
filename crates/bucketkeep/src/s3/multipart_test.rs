use super::test_support::client;
use super::*;
use crate::s3::GetObject;
use crate::testing::Fault;

#[test]
fn assembles_object_when_parts_are_completed() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(1);
    let id = c
        .create_multipart_upload("big", &UploadOptions::default())
        .unwrap();
    let e1 = c.upload_part("big", &id, 1, b"hello ".to_vec()).unwrap();
    let e2 = c.upload_part("big", &id, 2, b"world".to_vec()).unwrap();
    // Act
    let parts = c.list_parts("big", &id).unwrap();
    let done = c
        .complete_multipart_upload(
            "big",
            &id,
            &[
                CompletedPart {
                    part_number: 1,
                    etag: e1,
                },
                CompletedPart {
                    part_number: 2,
                    etag: e2,
                },
            ],
        )
        .unwrap();
    // Assert
    assert_eq!(parts.len(), 2);
    assert!(!done.etag.is_empty());
    assert_eq!(
        c.get_object(GetObject::new("big")).unwrap().body,
        b"hello world"
    );
}

#[test]
fn copies_ranges_when_upload_part_copy_is_used() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(1);
    c.put_object(crate::s3::PutObject::new("src", b"0123456789".to_vec()))
        .unwrap();
    let id = c
        .create_multipart_upload("dst", &UploadOptions::default())
        .unwrap();
    // Act
    let e1 = c
        .upload_part_copy("dst", &id, 1, "src", Some((5, 9)))
        .unwrap();
    let e2 = c
        .upload_part_copy("dst", &id, 2, "src", Some((0, 4)))
        .unwrap();
    c.complete_multipart_upload(
        "dst",
        &id,
        &[
            CompletedPart {
                part_number: 1,
                etag: e1,
            },
            CompletedPart {
                part_number: 2,
                etag: e2,
            },
        ],
    )
    .unwrap();
    // Assert
    assert_eq!(
        c.get_object(GetObject::new("dst")).unwrap().body,
        b"5678901234"
    );
}

#[test]
fn lists_and_aborts_upload_when_abandoned() {
    // Arrange
    let (mut c, _, _) = client();
    let id = c
        .create_multipart_upload("k", &UploadOptions::default())
        .unwrap();
    // Act
    let listed = c.list_multipart_uploads("").unwrap();
    c.abort_multipart_upload("k", &id).unwrap();
    // Assert
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].upload_id, id);
    assert!(c.list_multipart_uploads("").unwrap().is_empty());
}

#[test]
fn uses_single_put_when_body_fits_one_part() {
    // Arrange
    let (mut c, server, _) = client();
    let opts = UploadOptions {
        part_size: 8,
        ..UploadOptions::default()
    };
    // Act
    c.upload("k", b"small", &opts).unwrap();
    // Assert
    assert_eq!(server.requests().len(), 1);
}

#[test]
fn uses_multipart_when_body_exceeds_part_size() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(4);
    let opts = UploadOptions {
        part_size: 4,
        ..UploadOptions::default()
    };
    // Act
    c.upload("k", b"0123456789", &opts).unwrap();
    // Assert
    assert_eq!(
        c.get_object(GetObject::new("k")).unwrap().body,
        b"0123456789"
    );
    let puts = server
        .requests()
        .iter()
        .filter(|r| r.method == crate::http::Method::Put)
        .count();
    assert_eq!(puts, 3);
}

#[test]
fn aborts_upload_when_a_part_fails() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(4);
    for _ in 0..4 {
        server.fail_next(
            |r| {
                r.url
                    .query
                    .iter()
                    .any(|(k, v)| k == "partNumber" && v == "2")
            },
            Fault::Status(500, "InternalError"),
        );
    }
    let opts = UploadOptions {
        part_size: 4,
        ..UploadOptions::default()
    };
    // Act
    let out = c.upload("k", b"0123456789", &opts);
    // Assert
    assert!(out.is_err());
    assert!(
        c.list_multipart_uploads("").unwrap().is_empty(),
        "the failed upload was aborted"
    );
    assert!(c.head_object("k").unwrap().is_none());
}

#[test]
fn rejects_options_when_part_size_is_below_s3_minimum_for_real_servers() {
    // Arrange
    let opts = UploadOptions {
        part_size: 0,
        ..UploadOptions::default()
    };
    let (mut c, _, _) = client();
    // Act
    let out = c.upload("k", b"x", &opts);
    // Assert
    assert!(out.is_err());
}

#[test]
fn presigns_url_that_server_accepts_when_shared() {
    // Arrange
    let (mut c, mut server, _) = client();
    c.put_object(crate::s3::PutObject::new("shared.txt", b"hi".to_vec()))
        .unwrap();
    // Act
    let url = c
        .presign(crate::http::Method::Get, "shared.txt", 300)
        .unwrap();
    let req = crate::http::HttpRequest::new(
        crate::http::Method::Get,
        crate::http::Url::parse(&url).unwrap(),
    );
    let resp = crate::http::Transport::send(&mut server, &req).unwrap();
    // Assert
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, b"hi");
}

/// The request that completes a multipart upload (`POST ?uploadId=`).
fn is_completion(r: &crate::http::HttpRequest) -> bool {
    r.method == crate::http::Method::Post && r.url.query.iter().any(|(k, _)| k == "uploadId")
}

/// The request that starts a multipart upload (`POST ?uploads`).
fn is_creation(r: &crate::http::HttpRequest) -> bool {
    r.method == crate::http::Method::Post && r.url.query.iter().any(|(k, _)| k == "uploads")
}

fn four_byte_parts() -> UploadOptions {
    UploadOptions {
        part_size: 4,
        ..UploadOptions::default()
    }
}

#[test]
fn completes_upload_when_the_first_completion_attempt_is_dropped() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(4);
    server.fail_next(is_completion, Fault::DropBeforeApply);
    // Act
    let out = c.upload("k", b"0123456789", &four_byte_parts());
    // Assert
    assert!(out.is_ok(), "{out:?}");
    assert_eq!(
        c.get_object(GetObject::new("k")).unwrap().body,
        b"0123456789"
    );
}

#[test]
fn completes_upload_when_the_answer_to_completion_was_lost() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(4);
    server.fail_next(is_completion, Fault::DropAfterApply);
    // Act
    let out = c.upload("k", b"0123456789", &four_byte_parts());
    // Assert
    let head = c.head_object("k").unwrap().unwrap();
    assert_eq!(out.unwrap().etag, head.etag);
    assert_eq!(
        c.get_object(GetObject::new("k")).unwrap().body,
        b"0123456789"
    );
}

#[test]
fn completes_create_only_upload_when_the_answer_to_completion_was_lost() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(4);
    server.fail_next(is_completion, Fault::DropAfterApply);
    let opts = UploadOptions {
        if_none_match: Some("*".into()),
        ..four_byte_parts()
    };
    // Act
    let out = c.upload("k", b"0123456789", &opts);
    // Assert
    assert!(out.is_ok(), "{out:?}");
}

#[test]
fn reports_missing_upload_when_completion_finds_it_gone_on_the_first_attempt() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(1);
    c.put_object(crate::s3::PutObject::new("k", b"other".to_vec()))
        .unwrap();
    let id = c
        .create_multipart_upload("k", &UploadOptions::default())
        .unwrap();
    let etag = c.upload_part("k", &id, 1, b"other".to_vec()).unwrap();
    c.abort_multipart_upload("k", &id).unwrap();
    // Act
    let out = c.complete_multipart_upload(
        "k",
        &id,
        &[CompletedPart {
            part_number: 1,
            etag,
        }],
    );
    // Assert
    assert!(matches!(out, Err(Error::NotFound(_))), "{out:?}");
}

#[test]
fn starts_upload_when_the_answer_to_creation_was_lost() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(4);
    server.fail_next(is_creation, Fault::DropAfterApply);
    // Act
    let out = c.upload("k", b"0123456789", &four_byte_parts());
    // Assert
    assert!(out.is_ok(), "{out:?}");
    assert_eq!(
        c.get_object(GetObject::new("k")).unwrap().body,
        b"0123456789"
    );
}
