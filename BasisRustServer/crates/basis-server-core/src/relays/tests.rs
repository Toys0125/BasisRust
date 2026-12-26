use super::*;

#[test]
fn crash_report_hash_matches_current_utf16_fnv_shape() {
    let a = error_report_hash(1, "system", "message", "line one\nline two");
    let b = error_report_hash(1, "system", "message", "line one\ndifferent tail");
    let c = error_report_hash(2, "system", "message", "line one\nline two");
    assert_eq!(a, b);
    assert_ne!(a, c);
}
