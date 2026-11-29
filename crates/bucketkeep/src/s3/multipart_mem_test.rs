use super::test_support::client;
use super::*;

#[test]
fn suffixes_etag_with_part_count_when_multipart_completes() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(1);
    let id = c
        .create_multipart_upload("big", &UploadOptions::default())
        .unwrap();
    let e1 = c.upload_part("big", &id, 1, b"hello ".to_vec()).unwrap();
    let e2 = c.upload_part("big", &id, 2, b"world".to_vec()).unwrap();
    let parts = [
        CompletedPart {
            part_number: 1,
            etag: e1,
        },
        CompletedPart {
            part_number: 2,
            etag: e2,
        },
    ];
    // Act
    let done = c.complete_multipart_upload("big", &id, &parts).unwrap();
    // Assert
    assert!(done.etag.ends_with("-2\""));
}
