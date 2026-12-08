use super::*;

#[test]
fn explicit_strategies_and_invalid_configuration_are_unambiguous() {
    assert_eq!(parse("auto").unwrap(), RowSelectionPolicy::default());
    assert_eq!(parse("selectors").unwrap(), RowSelectionPolicy::Selectors);
    assert_eq!(parse("mask").unwrap(), RowSelectionPolicy::Mask);
    assert!(parse("dense").is_err());
    assert!(parse("").is_err());
}
