use super::test_support::client;
use super::*;

#[test]
fn keeps_content_type_and_metadata_when_object_is_put() {
    // Arrange
    let (mut c, _, _) = client();
    let mut put = PutObject::new("dir/a.txt", b"hello".to_vec());
    put.content_type = Some("text/plain".into());
    put.metadata = vec![("owner".into(), "me".into())];
    // Act
    c.put_object(put).unwrap();
    let got = c.get_object(GetObject::new("dir/a.txt")).unwrap();
    let head = c.head_object("dir/a.txt").unwrap().unwrap();
    // Assert
    assert_eq!(got.content_type.as_deref(), Some("text/plain"));
    assert_eq!(got.metadata, vec![("owner".to_string(), "me".to_string())]);
    assert_eq!(head.metadata, vec![("owner".to_string(), "me".to_string())]);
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
