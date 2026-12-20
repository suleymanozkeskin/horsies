//! Negative compile cases of the surface. Each case is a cargo feature of this crate. The doc line of the case in
//! `src/negative.rs` states the rule and the expected compiler error code, for example `(E0308)`.
//!
//! A case passes when `check` of the crate with that one feature fails and the output holds the expected code.
//! A case whose doc line names a lint (`unused_must_use`) passes when the output holds that lint name. A case whose
//! doc line names no code (a derive error) passes when the check fails with a message that holds `HorsiesError` or
//! `error code`. The control (no feature) must compile with no warning.
//!
//! Every check runs through the program wrapper `p2-cargo`, which holds the Mac build lock. The wrapper reads its
//! target dir from `P2_TARGET_DIR`; this test passes its own environment on and fails when the variable is unset.
//! `P2_CARGO` names another wrapper path. `NEGATIVE_CASES_ONLY` holds a comma separated list of features to run.

use std::path::{Path, PathBuf};
use std::process::Command;

const DEFAULT_WRAPPER: &str = "/Users/suleyman/Desktop/Personal-Projects/task-lib/roadmap/durable-execution/redesign/tools/p2-cargo";

/// The expected refusal of one case.
#[derive(Debug, PartialEq)]
enum Expected {
    /// The output holds this compiler error code, for example `E0308`.
    ErrorCode(String),
    /// The output holds this lint name, for example `unused_must_use`.
    Lint(String),
    /// A derive refusal: the output holds `HorsiesError` or `error code`.
    DeriveMessage,
}

struct Case {
    feature: String,
    expected: Expected,
}

fn expected_of(doc_line: &str) -> Expected {
    let code = find_error_code(doc_line);
    match code {
        Some(code) => Expected::ErrorCode(code),
        None if doc_line.contains("unused_must_use") => {
            Expected::Lint("unused_must_use".to_owned())
        }
        None if doc_line.contains("unused_variables") => {
            Expected::Lint("unused_variables".to_owned())
        }
        None => Expected::DeriveMessage,
    }
}

fn find_error_code(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    (0..bytes.len().saturating_sub(4)).find_map(|start| {
        let window = &bytes[start..start + 5];
        let is_code = window[0] == b'E' && window[1..].iter().all(u8::is_ascii_digit);
        let at_word_start = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        (is_code && at_word_start).then(|| text[start..start + 5].to_owned())
    })
}

/// Reads each `#[cfg(feature = "...")]` of `negative.rs` and the block of `///` lines that follows it.
fn cases_of(source: &str) -> Vec<Case> {
    let mut cases = Vec::new();
    let mut pending: Option<String> = None;
    let mut doc = String::new();
    let mut flush = |pending: &mut Option<String>, doc: &mut String| {
        if let Some(feature) = pending.take()
            && !doc.is_empty()
        {
            cases.push(Case {
                feature,
                expected: expected_of(doc),
            });
        }
        doc.clear();
    };
    for line in source.lines() {
        let trimmed = line.trim();
        if let Some(text) = trimmed.strip_prefix("///") {
            if pending.is_some() {
                doc.push_str(text);
                doc.push(' ');
            }
            continue;
        }
        if !doc.is_empty() {
            flush(&mut pending, &mut doc);
        }
        if let Some(rest) = trimmed.strip_prefix("#[cfg(feature = \"")
            && let Some(name) = rest.strip_suffix("\")]")
        {
            pending = Some(name.to_owned());
        }
    }
    flush(&mut pending, &mut doc);
    cases
}

fn crate_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn wrapper_path() -> Result<String, String> {
    let wrapper = std::env::var("P2_CARGO").unwrap_or_else(|_| DEFAULT_WRAPPER.to_owned());
    if Path::new(&wrapper).is_file() {
        Ok(wrapper)
    } else {
        Err(format!(
            "the wrapper p2-cargo does not exist at {wrapper}; set P2_CARGO to its path"
        ))
    }
}

fn target_dir() -> Result<String, String> {
    match std::env::var("P2_TARGET_DIR") {
        Ok(dir) if !dir.is_empty() => Ok(dir),
        Ok(_) | Err(_) => {
            Err("P2_TARGET_DIR is unset: the wrapper p2-cargo needs your own target dir".to_owned())
        }
    }
}

struct CheckResult {
    exit_code: Option<i32>,
    output: String,
}

fn check(wrapper: &str, target: &str, feature: Option<&str>) -> Result<CheckResult, String> {
    let manifest = crate_dir().join("Cargo.toml");
    let mut command = Command::new(wrapper);
    command
        .current_dir(crate_dir())
        .env("P2_TARGET_DIR", target)
        .args(["check", "--offline", "--manifest-path"])
        .arg(&manifest);
    if let Some(feature) = feature {
        command.args(["--features", feature]);
    }
    let done = command
        .output()
        .map_err(|error| format!("cannot start {wrapper}: {error}"))?;
    let output = format!(
        "{}{}",
        String::from_utf8_lossy(&done.stdout),
        String::from_utf8_lossy(&done.stderr)
    );
    Ok(CheckResult {
        exit_code: done.status.code(),
        output,
    })
}

fn first_line(output: &str, prefix: &str) -> String {
    output
        .lines()
        .find(|line| line.starts_with(prefix))
        .unwrap_or("(none)")
        .to_owned()
}

/// The error line that the compiler prints for a denied lint. The lint name itself is not in the output.
fn lint_message(lint: &str) -> &'static str {
    match lint {
        "unused_must_use" => "that must be used",
        "unused_variables" => "unused variable",
        other => panic!("no message is known for the lint {other}"),
    }
}

fn judge(case: &Case, result: &CheckResult) -> Result<(), String> {
    if result.exit_code == Some(0) {
        return Err("compiled, but must not".to_owned());
    }
    let holds = match &case.expected {
        Expected::ErrorCode(code) => result.output.contains(code.as_str()),
        Expected::Lint(lint) => result.output.contains(lint_message(lint)),
        Expected::DeriveMessage => {
            result.output.contains("HorsiesError") || result.output.contains("error code")
        }
    };
    if holds {
        Ok(())
    } else {
        Err(format!(
            "failed without {:?}; first error: {}",
            case.expected,
            first_line(&result.output, "error")
        ))
    }
}

#[test]
fn every_negative_case_is_refused_and_the_control_compiles() {
    let wrapper = wrapper_path().unwrap_or_else(|message| panic!("{message}"));
    let target = target_dir().unwrap_or_else(|message| panic!("{message}"));
    let source = std::fs::read_to_string(crate_dir().join("src/negative.rs"))
        .expect("src/negative.rs is readable");
    let cases = cases_of(&source);
    assert!(
        cases.len() >= 38,
        "found only {} cases in src/negative.rs",
        cases.len()
    );
    let only: Vec<String> = std::env::var("NEGATIVE_CASES_ONLY")
        .map(|list| list.split(',').map(str::to_owned).collect())
        .unwrap_or_default();

    let mut failures: Vec<String> = Vec::new();
    if only.is_empty() {
        let control = check(&wrapper, &target, None).unwrap_or_else(|message| panic!("{message}"));
        let clean = control.exit_code == Some(0) && !control.output.contains("warning");
        println!(
            "control exit={:?} {}",
            control.exit_code,
            first_line(&control.output, "warning")
        );
        if !clean {
            failures.push(format!(
                "control: exit {:?}; {}",
                control.exit_code, control.output
            ));
        }
    }
    for case in cases
        .iter()
        .filter(|case| only.is_empty() || only.contains(&case.feature))
    {
        let result = check(&wrapper, &target, Some(&case.feature))
            .unwrap_or_else(|message| panic!("{message}"));
        let verdict = judge(case, &result);
        println!(
            "{} {} exit={:?} expected={:?} first error: {}",
            if verdict.is_ok() { "PASS" } else { "FAIL" },
            case.feature,
            result.exit_code,
            case.expected,
            first_line(&result.output, "error"),
        );
        if let Err(why) = verdict {
            failures.push(format!("{}: {why}", case.feature));
        }
    }
    assert!(
        failures.is_empty(),
        "{} case(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[cfg(test)]
mod parser {
    use super::*;

    #[test]
    fn doc_line_with_a_code_names_that_code() {
        assert_eq!(
            expected_of("A match leaves out the answer (E0004)."),
            Expected::ErrorCode("E0004".to_owned())
        );
    }

    #[test]
    fn doc_line_with_a_lint_names_that_lint() {
        assert_eq!(
            expected_of("drops an outcome (`unused_must_use` denied)."),
            Expected::Lint("unused_must_use".to_owned())
        );
    }

    #[test]
    fn doc_line_without_a_code_is_a_derive_case() {
        assert_eq!(
            expected_of("The derive refuses a repeated code."),
            Expected::DeriveMessage
        );
    }

    #[test]
    fn cases_pair_each_feature_with_the_next_doc_line() {
        let source =
            "#[cfg(feature = \"a_case\")]\npub mod a {\n    /// Rule\n    /// (E0308).\n}\n";
        let cases = cases_of(source);
        assert_eq!(cases.len(), 1);
        assert_eq!(cases[0].feature, "a_case");
        assert_eq!(cases[0].expected, Expected::ErrorCode("E0308".to_owned()));
    }
}
