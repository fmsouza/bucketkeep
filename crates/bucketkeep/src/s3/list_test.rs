use super::test_support::client;
use super::*;
use crate::s3::PutObject;

fn put(c: &mut crate::s3::S3Client<Server>, k: &str) {
    c.put_object(PutObject::new(k, b"x".to_vec())).unwrap();
}

#[test]
fn lists_every_key_when_listing_spans_many_pages() {
    // Arrange
    let (mut c, _, _) = client();
    for i in 0..2500 {
        put(&mut c, &format!("p/{i:05}"));
    }
    put(&mut c, "q/outside");
    // Act
    let all = c.list_all("p/", None).unwrap();
    // Assert
    assert_eq!(all.len(), 2500);
    assert_eq!(all[0].key, "p/00000");
    assert_eq!(all[2499].key, "p/02499");
    assert_eq!(all[0].size, 1);
}

#[test]
fn starts_after_key_when_resuming_a_listing() {
    // Arrange
    let (mut c, _, _) = client();
    for k in ["j/1", "j/2", "j/3"] {
        put(&mut c, k);
    }
    // Act
    let rest = c.list_all("j/", Some("j/1")).unwrap();
    // Assert
    let keys: Vec<&str> = rest.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(keys, ["j/2", "j/3"]);
}

#[test]
fn returns_common_prefixes_when_delimiter_is_set() {
    // Arrange
    let (mut c, _, _) = client();
    for k in ["root/a/1", "root/b/1", "root/file"] {
        put(&mut c, k);
    }
    let req = ListObjectsV2 {
        prefix: "root/".into(),
        delimiter: Some("/".into()),
        ..ListObjectsV2::default()
    };
    // Act
    let page = c.list_objects_v2(&req).unwrap();
    // Assert
    assert_eq!(page.common_prefixes, ["root/a/", "root/b/"]);
    assert_eq!(page.objects.len(), 1);
    assert!(!page.is_truncated);
}

#[test]
fn pages_with_marker_when_listing_v1() {
    // Arrange
    let (mut c, _, _) = client();
    for k in ["a", "b", "c"] {
        put(&mut c, k);
    }
    // Act
    let page = c.list_objects_v1("", Some("a"), 10).unwrap();
    // Assert
    let keys: Vec<&str> = page.objects.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(keys, ["b", "c"]);
}

#[test]
fn decodes_keys_when_server_url_encodes_listing() {
    // Arrange
    let doc = b"<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated><Contents><Key>a+b%2Fc%0A.txt</Key><Size>3</Size></Contents><CommonPrefixes><Prefix>dir%20x/</Prefix></CommonPrefixes></ListBucketResult>";
    // Act
    let (page, _, _) = page_of(doc).unwrap();
    // Assert
    assert_eq!(page.objects[0].key, "a b/c\n.txt");
    assert_eq!(page.common_prefixes, ["dir x/"]);
}
