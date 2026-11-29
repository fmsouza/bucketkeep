use super::*;
use crate::s3::test_support::client;

#[test]
fn round_trips_object_when_put_then_get() {
    // Arrange
    let (mut c, _, _) = client();
    let mut put = PutObject::new("dir/a.txt", b"hello".to_vec());
    put.content_type = Some("text/plain".into());
    put.metadata = vec![("owner".into(), "me".into())];
    // Act
    let written = c.put_object(put).unwrap();
    let got = c.get_object(GetObject::new("dir/a.txt")).unwrap();
    // Assert
    assert_eq!(got.body, b"hello");
    assert_eq!(got.etag, written.etag);
    assert_eq!(got.content_type.as_deref(), Some("text/plain"));
    assert_eq!(got.metadata, vec![("owner".to_string(), "me".to_string())]);
    assert!(got.last_modified.is_some());
}

#[test]
fn returns_not_found_when_key_is_missing() {
    // Arrange
    let (mut c, _, _) = client();
    // Act
    let got = c.get_object(GetObject::new("missing"));
    let head = c.head_object("missing").unwrap();
    // Assert
    assert!(matches!(got, Err(crate::Error::NotFound(_))));
    assert!(head.is_none());
}

#[test]
fn returns_precondition_when_conditional_put_loses() {
    // Arrange
    let (mut c, _, _) = client();
    c.put_object(PutObject::new("k", b"1".to_vec())).unwrap();
    let mut put = PutObject::new("k", b"2".to_vec());
    put.if_none_match = Some("*".into());
    // Act
    let out = c.put_object(put);
    // Assert
    assert!(matches!(out, Err(crate::Error::Precondition)));
}

#[test]
fn returns_range_when_get_asks_for_bytes() {
    // Arrange
    let (mut c, _, _) = client();
    c.put_object(PutObject::new("k", b"0123456789".to_vec()))
        .unwrap();
    let mut get = GetObject::new("k");
    get.range = Some((3, Some(5)));
    // Act
    let got = c.get_object(get).unwrap();
    // Assert
    assert_eq!(got.body, b"345");
    assert_eq!(got.content_range.as_deref(), Some("bytes 3-5/10"));
}

#[test]
fn returns_not_modified_when_etag_matches() {
    // Arrange
    let (mut c, _, _) = client();
    let etag = c
        .put_object(PutObject::new("k", b"v".to_vec()))
        .unwrap()
        .etag;
    let mut get = GetObject::new("k");
    get.if_none_match = Some(etag);
    // Act
    let out = c.get_object(get);
    // Assert
    assert!(matches!(out, Err(crate::Error::NotModified)));
}

#[test]
fn reports_size_and_metadata_when_head_finds_object() {
    // Arrange
    let (mut c, _, _) = client();
    let mut put = PutObject::new("k", b"abc".to_vec());
    put.metadata = vec![("x".into(), "1".into())];
    c.put_object(put).unwrap();
    // Act
    let head = c.head_object("k").unwrap().unwrap();
    // Assert
    assert_eq!(head.content_length, 3);
    assert_eq!(head.metadata, vec![("x".to_string(), "1".to_string())]);
}

#[test]
fn removes_object_when_deleted() {
    // Arrange
    let (mut c, _, _) = client();
    c.put_object(PutObject::new("k", b"v".to_vec())).unwrap();
    // Act
    c.delete_object("k", None).unwrap();
    // Assert
    assert!(c.head_object("k").unwrap().is_none());
}

#[test]
fn deletes_many_when_batch_delete_is_sent() {
    // Arrange
    let (mut c, server, _) = client();
    for k in ["a", "b & c", "d<e>"] {
        c.put_object(PutObject::new(k, b"v".to_vec())).unwrap();
    }
    // Act
    let out = c.delete_objects(&["a", "b & c", "d<e>"]).unwrap();
    // Assert
    assert_eq!(out.deleted.len(), 3);
    assert!(out.errors.is_empty());
    assert!(server.keys("bkt").is_empty());
}

#[test]
fn splits_batch_when_more_than_a_thousand_keys() {
    // Arrange
    let (mut c, server, _) = client();
    let keys: Vec<String> = (0..1500).map(|i| format!("k{i:04}")).collect();
    let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    // Act
    let out = c.delete_objects(&refs).unwrap();
    // Assert
    assert_eq!(out.deleted.len(), 1500);
    let posts = server
        .requests()
        .iter()
        .filter(|r| r.method == crate::http::Method::Post)
        .count();
    assert_eq!(posts, 2);
}

#[test]
fn copies_object_when_source_exists() {
    // Arrange
    let (mut c, _, _) = client();
    c.put_object(PutObject::new("src key", b"data".to_vec()))
        .unwrap();
    // Act
    let out = c.copy_object(CopyObject::new("src key", "dst")).unwrap();
    // Assert
    assert!(!out.etag.is_empty());
    assert_eq!(c.get_object(GetObject::new("dst")).unwrap().body, b"data");
}

#[test]
fn round_trips_tags_when_tagging_is_put() {
    // Arrange
    let (mut c, _, _) = client();
    c.put_object(PutObject::new("k", b"v".to_vec())).unwrap();
    let tags = vec![("team".to_string(), "a&b".to_string())];
    // Act
    c.put_object_tagging("k", &tags).unwrap();
    let got = c.get_object_tagging("k").unwrap();
    c.delete_object_tagging("k").unwrap();
    // Assert
    assert_eq!(got, tags);
    assert!(c.get_object_tagging("k").unwrap().is_empty());
}

#[test]
fn reports_attributes_when_object_exists() {
    // Arrange
    let (mut c, _, _) = client();
    c.put_object(PutObject::new("k", b"12345".to_vec()))
        .unwrap();
    // Act
    let (etag, size) = c.get_object_attributes("k").unwrap();
    // Assert
    assert_eq!(size, 5);
    assert!(!etag.is_empty());
}
