use super::generate_token;

#[test]
fn generates_expected_length_alphanumeric_tokens() {
    let a = generate_token(32);
    let b = generate_token(32);
    assert_eq!(a.len(), 32);
    assert!(a.bytes().all(|c| c.is_ascii_alphanumeric()));
    assert_ne!(a, b);
}
