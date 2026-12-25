//! Runtime checks of the real `horsies` crate on the definitions that the control build of this crate compiles.

use horsies::{HorsiesError, RetryCondition};
use horsies_surface_tests::fixtures::ChargeError;

#[test]
fn error_codes_match_the_derive_output() {
    let declined = ChargeError::CardDeclined {
        code: "declined".to_owned(),
    };
    assert_eq!(declined.code(), "CARD_DECLINED");
    assert_eq!(ChargeError::GatewayTimeout.code(), "GATEWAY_TIMEOUT");
}

#[test]
fn retry_condition_text_is_stable() {
    assert_eq!(RetryCondition::Later.text(), "LATER");
    assert_eq!(RetryCondition::SameCallAgain.text(), "SAME_CALL_AGAIN");
}

/// A source file that `lib.rs` does not declare is compiled by nothing, so it checks nothing.
#[test]
fn every_source_file_is_a_module_of_the_crate() {
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let root = std::fs::read_to_string(source.join("lib.rs")).expect("the crate root");
    let undeclared: Vec<String> = std::fs::read_dir(&source)
        .expect("the source folder")
        .map(|entry| entry.expect("a source entry").path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "rs"))
        .map(|path| {
            path.file_stem()
                .expect("a name")
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name != "lib" && !root.contains(&format!("pub mod {name};")))
        .collect();
    assert_eq!(undeclared, Vec::<String>::new());
}
