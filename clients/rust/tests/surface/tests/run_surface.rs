//! Runtime checks of the real `perennial` crate on the definitions that the control build of this crate compiles.

use std::path::{Path, PathBuf};

use perennial::{PerennialError, RetryCondition};
use perennial_surface_tests::fixtures::ChargeError;

/// Engine tuning: the client had this many reason sets or more when the value was set. A check that reads nothing fails.
const MINIMUM_REASON_SETS: usize = 100;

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

/// Every `.rs` file in `folder` and in each folder below it.
fn source_files(folder: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut folders = vec![folder.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(&folder).expect("a source folder") {
            let path = entry.expect("a source entry").path();
            if path.is_dir() {
                folders.push(path);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                files.push(path);
            }
        }
    }
    files
}

fn source_folder() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src")
}

/// A source file that no file declares as a module is compiled by nothing, so it checks nothing. A file in a folder is
/// declared by the file that has the name of the folder.
#[test]
fn every_source_file_is_a_module_of_the_crate() {
    let source = source_folder();
    let root = source.join("lib.rs");
    let undeclared: Vec<PathBuf> = source_files(&source)
        .into_iter()
        .filter(|path| *path != root)
        .filter(|path| {
            let folder = path.parent().expect("a folder");
            let parent = match folder == source {
                true => root.clone(),
                false => folder.with_extension("rs"),
            };
            let name = path.file_stem().expect("a name").to_string_lossy();
            let declarations = [format!("mod {name};"), format!("pub mod {name};")];
            let text = std::fs::read_to_string(parent).unwrap_or_default();
            !text
                .lines()
                .any(|line| declarations.contains(&line.trim().to_owned()))
        })
        .collect();
    assert_eq!(undeclared, Vec::<PathBuf>::new());
}

/// Each reason set of the client is matched by a call module, variant by variant (`reasons!`).
#[test]
fn every_reason_set_is_matched_by_a_call_module() {
    let sets = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../perennial/src/code_sets.rs");
    let sets = std::fs::read_to_string(sets).expect("the generated reason sets");
    let names: Vec<&str> = sets
        .lines()
        .filter_map(|line| line.strip_prefix("pub enum ")?.strip_suffix(" {"))
        .filter(|name| name.ends_with("Reason"))
        .collect();
    assert!(
        names.len() >= MINIMUM_REASON_SETS,
        "only {} sets were read",
        names.len()
    );
    let calls: String = source_files(&source_folder())
        .iter()
        .filter(|path| path.to_string_lossy().ends_with("_calls.rs"))
        .map(|path| std::fs::read_to_string(path).expect("a call module"))
        .collect();
    let unmatched: Vec<&str> = names
        .into_iter()
        .filter(|name| !calls.contains(&format!(" {name}::")))
        .collect();
    assert_eq!(unmatched, Vec::<&str>::new());
}
