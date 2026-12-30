#[test]
fn available_is_nonzero_and_cached() {
    let available = super::available();
    assert!(available > 0);
    assert_eq!(super::available(), available);
}
