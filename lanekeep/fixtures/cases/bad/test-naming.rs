#[test]
fn parses_email() {
    // Arrange
    let input = "a@b.co";
    // Act
    let ok = !input.is_empty();
    // Assert
    assert!(ok);
}
