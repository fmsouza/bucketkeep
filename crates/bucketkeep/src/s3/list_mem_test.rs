use super::test_support::client;
use super::*;
use crate::s3::VersioningStatus;

fn put(c: &mut crate::s3::S3Client<Server>, k: &str) {
    c.put_object(crate::s3::PutObject::new(k, b"x".to_vec()))
        .unwrap();
}

#[test]
fn lists_versions_and_markers_when_bucket_is_versioned() {
    // Arrange
    let (mut c, _, _) = client();
    c.put_bucket_versioning(VersioningStatus::Enabled).unwrap();
    put(&mut c, "k");
    put(&mut c, "k");
    c.delete_object("k", None).unwrap();
    // Act
    let page = c.list_object_versions("k", None, None, 100).unwrap();
    // Assert
    assert_eq!(page.versions.len(), 3);
    assert!(page.versions[0].delete_marker);
    assert!(page.versions[0].is_latest);
    assert!(
        page.versions
            .iter()
            .skip(1)
            .all(|v| !v.delete_marker && !v.is_latest)
    );
}
