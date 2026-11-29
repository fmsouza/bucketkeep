use super::test_support::client;

#[test]
fn lists_buckets_when_account_has_some() {
    // Arrange
    let (mut c, server, _) = client();
    server.create_bucket("other");
    // Act
    let buckets = c.list_buckets().unwrap();
    // Assert
    let names: Vec<&str> = buckets.iter().map(|b| b.name.as_str()).collect();
    assert_eq!(names, ["bkt", "other"]);
}

#[test]
fn creates_and_deletes_bucket_when_asked() {
    // Arrange
    let (mut c, _, _) = client();
    // Act
    c.create_bucket("fresh-one").unwrap();
    let exists = c.head_bucket("fresh-one").unwrap();
    c.delete_bucket("fresh-one").unwrap();
    // Assert
    assert!(exists);
    assert!(!c.head_bucket("fresh-one").unwrap());
}

#[test]
fn reports_location_when_asked() {
    // Arrange
    let (mut c, _, _) = client();
    // Act
    let loc = c.get_bucket_location().unwrap();
    // Assert
    assert_eq!(loc, "us-east-1");
}
