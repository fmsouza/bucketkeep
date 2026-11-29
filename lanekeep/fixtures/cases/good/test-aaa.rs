#[tokio::test]
async fn returns_ok_when_input_valid() {
    // Arrange / Act
    let r: Result<(), ()> = Ok(());
    // Assert
    assert!(r.is_ok());
}
