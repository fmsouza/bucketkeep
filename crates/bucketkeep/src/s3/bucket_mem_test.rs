use super::test_support::client;
use super::*;

#[test]
fn toggles_versioning_when_configured() {
    // Arrange
    let (mut c, _, _) = client();
    // Act
    let before = c.get_bucket_versioning().unwrap();
    c.put_bucket_versioning(VersioningStatus::Enabled).unwrap();
    let after = c.get_bucket_versioning().unwrap();
    // Assert
    assert_eq!(before, VersioningStatus::Unversioned);
    assert_eq!(after, VersioningStatus::Enabled);
}

#[test]
fn round_trips_policy_when_put_then_get() {
    // Arrange
    let (mut c, _, _) = client();
    let policy = r#"{"Version":"2012-10-17","Statement":[]}"#;
    // Act
    let missing = c.get_bucket_policy().unwrap();
    c.put_bucket_policy(policy).unwrap();
    let got = c.get_bucket_policy().unwrap();
    c.delete_bucket_policy().unwrap();
    // Assert
    assert!(missing.is_none());
    assert_eq!(got.as_deref(), Some(policy));
    assert!(c.get_bucket_policy().unwrap().is_none());
}

#[test]
fn round_trips_config_documents_when_put_then_get() {
    // Arrange
    let (mut c, _, _) = client();
    let cors = "<CORSConfiguration><CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>*</AllowedOrigin></CORSRule></CORSConfiguration>";
    let lifecycle = "<LifecycleConfiguration><Rule><ID>r</ID><Status>Enabled</Status></Rule></LifecycleConfiguration>";
    let sse = "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>";
    // Act
    c.put_bucket_cors(cors).unwrap();
    c.put_bucket_lifecycle(lifecycle).unwrap();
    c.put_bucket_encryption(sse).unwrap();
    // Assert
    assert_eq!(c.get_bucket_cors().unwrap().as_deref(), Some(cors));
    assert_eq!(
        c.get_bucket_lifecycle().unwrap().as_deref(),
        Some(lifecycle)
    );
    assert_eq!(c.get_bucket_encryption().unwrap().as_deref(), Some(sse));
    c.delete_bucket_cors().unwrap();
    assert!(c.get_bucket_cors().unwrap().is_none());
}

#[test]
fn round_trips_bucket_tags_when_put_then_get() {
    // Arrange
    let (mut c, _, _) = client();
    let tags = vec![("env".to_string(), "prod".to_string())];
    // Act
    c.put_bucket_tagging(&tags).unwrap();
    // Assert
    assert_eq!(c.get_bucket_tagging().unwrap(), tags);
}
