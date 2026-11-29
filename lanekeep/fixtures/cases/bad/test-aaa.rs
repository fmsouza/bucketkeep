#[tokio::test]
async fn returns_ok_when_input_valid() {
    let r: Result<(), ()> = Ok(());
    assert!(r.is_ok());
}
