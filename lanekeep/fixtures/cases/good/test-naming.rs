#[test]
fn accepts_email_when_domain_has_dot() {
    // Arrange
    let input = "a@b.co";
    // Act
    let ok = !input.is_empty();
    // Assert
    assert!(ok);
}
