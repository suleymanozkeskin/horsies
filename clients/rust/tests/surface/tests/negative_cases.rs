//! Negative compile cases of the surface. Each case is a cargo feature of this crate. The doc line of the case in
//! `src/negative.rs` states the rule and the expected compiler error code, for example `(E0308)`.
//!
//! A case passes when `check` of the crate with that one feature fails, and one error with the expected code points
//! into the lines of that case. An error with the same code at another place does not pass the case. A case whose doc
//! line names a lint (`unused_must_use`) expects the code of that lint. A case whose doc line names no code (a derive
//! error) expects an error in its lines whose text holds `PerennialError` or `error code`. A case whose doc line names
//! `wait_first!` and no code quotes a part of the message (`says ".."`) and expects the macro to say it. The control (no feature) must
//! compile with no warning.
//!
//! Every check runs through a program wrapper that calls cargo with the target dir `P2_TARGET_DIR`; this test passes
//! its own environment on and fails when the variable is unset. The wrapper is `.github/scripts/surface-cargo.sh`;
//! `P2_CARGO` names another one. `NEGATIVE_CASES_ONLY` holds a comma separated list of features to run.

use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

/// The wrapper of the repository, from the folder of this crate.
const DEFAULT_WRAPPER: &str = "../../../../.github/scripts/surface-cargo.sh";

/// The file of the cases, as the compiler names it.
const CASES_FILE: &str = "src/negative.rs";

/// The expected refusal of one case.
#[derive(Debug, PartialEq)]
enum Expected {
    /// An error with this compiler error code, for example `E0308`.
    ErrorCode(String),
    /// An error of this denied lint, for example `unused_must_use`.
    Lint(String),
    /// A derive refusal: an error whose text holds `PerennialError` or `error code`.
    DeriveMessage,
    /// A refusal of `wait_first!`: an error of the macro whose text holds this part of its message.
    WaitFirstMessage(String),
}

struct Case {
    feature: String,
    expected: Expected,
    /// The lines of the case in the file, from its `cfg` line to the line before the next case.
    lines: RangeInclusive<u64>,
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
        None if doc_line.contains("wait_first!") => {
            Expected::WaitFirstMessage(quoted_message(doc_line).to_owned())
        }
        None => Expected::DeriveMessage,
    }
}

/// The part of the message that the doc line of a `wait_first!` case quotes: `says ".."`.
fn quoted_message(doc_line: &str) -> &str {
    let quoted = doc_line.split_once("says \"");
    quoted
        .and_then(|(_, rest)| rest.split_once('"'))
        .map(|(message, _)| message)
        .unwrap_or_else(|| panic!("the doc line quotes no message: {doc_line}"))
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

/// The feature that a `#[cfg(feature = "...")]` line names.
fn feature_of(line: &str) -> Option<&str> {
    line.trim()
        .strip_prefix("#[cfg(feature = \"")?
        .strip_suffix("\")]")
}

/// The first block of `///` lines of `lines`, as one text.
fn first_doc_of(lines: &[&str]) -> String {
    lines
        .iter()
        .map(|line| line.trim())
        .skip_while(|line| !line.starts_with("///"))
        .map_while(|line| line.strip_prefix("///"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Reads each `#[cfg(feature = "...")]` of `negative.rs`, its lines and its first block of `///` lines.
fn cases_of(source: &str) -> Vec<Case> {
    let lines: Vec<&str> = source.lines().collect();
    let starts: Vec<(usize, &str)> = lines
        .iter()
        .enumerate()
        .filter_map(|(at, line)| feature_of(line).map(|feature| (at, feature)))
        .collect();
    let ends = starts
        .iter()
        .skip(1)
        .map(|(at, _)| *at)
        .chain([lines.len()]);
    starts
        .iter()
        .zip(ends)
        .map(|((start, feature), end)| {
            let doc = first_doc_of(&lines[*start..end]);
            assert!(!doc.is_empty(), "the case {feature} has no doc line");
            Case {
                feature: (*feature).to_owned(),
                expected: expected_of(&doc),
                lines: line_number(start + 1)..=line_number(end),
            }
        })
        .collect()
}

fn line_number(line: usize) -> u64 {
    u64::try_from(line).expect("a line number fits u64")
}

fn crate_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn wrapper_path() -> Result<String, String> {
    let wrapper = std::env::var("P2_CARGO").unwrap_or_else(|_| {
        crate_dir()
            .join(DEFAULT_WRAPPER)
            .to_string_lossy()
            .into_owned()
    });
    if Path::new(&wrapper).is_file() {
        Ok(wrapper)
    } else {
        Err(format!(
            "the cargo wrapper does not exist at {wrapper}; set P2_CARGO to its path"
        ))
    }
}

fn target_dir() -> Result<String, String> {
    match std::env::var("P2_TARGET_DIR") {
        Ok(dir) if !dir.is_empty() => Ok(dir),
        Ok(_) | Err(_) => {
            Err("P2_TARGET_DIR is unset: the cargo wrapper needs a target dir".to_owned())
        }
    }
}

struct CheckResult {
    exit_code: Option<i32>,
    /// The messages of the compiler, in the JSON form of `--message-format=json`.
    diagnostics: Vec<Value>,
    /// The text of cargo itself, for the report of a failed case.
    cargo_text: String,
}

fn check(wrapper: &str, target: &str, feature: Option<&str>) -> Result<CheckResult, String> {
    let manifest = crate_dir().join("Cargo.toml");
    let mut command = Command::new(wrapper);
    command
        .current_dir(crate_dir())
        .env("P2_TARGET_DIR", target)
        .args([
            "check",
            "--offline",
            "--message-format=json",
            "--manifest-path",
        ])
        .arg(&manifest);
    if let Some(feature) = feature {
        command.args(["--features", feature]);
    }
    let done = command
        .output()
        .map_err(|error| format!("cannot start {wrapper}: {error}"))?;
    Ok(CheckResult {
        exit_code: done.status.code(),
        diagnostics: diagnostics_of(&String::from_utf8_lossy(&done.stdout)),
        cargo_text: String::from_utf8_lossy(&done.stderr).into_owned(),
    })
}

/// The compiler messages of the output of cargo. A line that is no JSON is text of the wrapper.
fn diagnostics_of(stdout: &str) -> Vec<Value> {
    stdout
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|line| line["reason"] == "compiler-message")
        .map(|mut line| line["message"].take())
        .collect()
}

/// Whether `span`, or a macro call that it comes from, starts in `lines` of the file of the cases.
fn starts_in(span: &Value, lines: &RangeInclusive<u64>) -> bool {
    let mut at = span;
    while at.is_object() {
        let is_in_case = at["file_name"] == CASES_FILE
            && at["line_start"]
                .as_u64()
                .is_some_and(|line| lines.contains(&line));
        if is_in_case {
            return true;
        }
        at = &at["expansion"]["span"];
    }
    false
}

/// Whether `diagnostic` is an error with a primary place in `lines`.
fn is_error_in(diagnostic: &Value, lines: &RangeInclusive<u64>) -> bool {
    let has_place = diagnostic["spans"].as_array().is_some_and(|spans| {
        spans
            .iter()
            .any(|span| span["is_primary"] == true && starts_in(span, lines))
    });
    diagnostic["level"] == "error" && has_place
}

fn is_expected(diagnostic: &Value, expected: &Expected) -> bool {
    match expected {
        Expected::ErrorCode(code) | Expected::Lint(code) => {
            diagnostic["code"]["code"] == code.as_str()
        }
        Expected::DeriveMessage => {
            let text = text_of(diagnostic);
            text.contains("PerennialError") || text.contains("error code")
        }
        Expected::WaitFirstMessage(message) => {
            let text = text_of(diagnostic);
            text.contains("wait_first!: ") && text.contains(message.as_str())
        }
    }
}

/// The text of `diagnostic` as the compiler prints it.
fn text_of(diagnostic: &Value) -> &str {
    diagnostic["rendered"].as_str().unwrap_or_default()
}

/// The first line of each message of `result` of `level`; the text of cargo when the compiler said nothing.
fn summary_of(result: &CheckResult, level: &str) -> String {
    let lines: Vec<&str> = result
        .diagnostics
        .iter()
        .filter(|diagnostic| diagnostic["level"] == level)
        .filter_map(|diagnostic| text_of(diagnostic).lines().next())
        .collect();
    match (lines.is_empty(), result.diagnostics.is_empty()) {
        (false, _) => lines.join(" | "),
        (true, true) => format!("no compiler message; cargo: {}", result.cargo_text),
        (true, false) => "(none)".to_owned(),
    }
}

fn judge(case: &Case, result: &CheckResult) -> Result<(), String> {
    if result.exit_code == Some(0) {
        return Err("compiled, but must not".to_owned());
    }
    let is_refused = result.diagnostics.iter().any(|diagnostic| {
        is_error_in(diagnostic, &case.lines) && is_expected(diagnostic, &case.expected)
    });
    match is_refused {
        true => Ok(()),
        false => Err(format!(
            "failed without {:?} in the lines {:?} of {CASES_FILE}; errors: {}",
            case.expected,
            case.lines,
            summary_of(result, "error")
        )),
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
        let has_warning = control
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic["level"] == "warning");
        println!("control exit={:?}", control.exit_code);
        if control.exit_code != Some(0) || has_warning {
            failures.push(format!(
                "control: exit {:?}; warnings: {}; errors: {}",
                control.exit_code,
                summary_of(&control, "warning"),
                summary_of(&control, "error")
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
            "{} {} exit={:?} expected={:?} errors: {}",
            if verdict.is_ok() { "PASS" } else { "FAIL" },
            case.feature,
            result.exit_code,
            case.expected,
            summary_of(&result, "error"),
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
    fn doc_line_that_names_the_wait_macro_expects_its_message() {
        assert_eq!(
            expected_of("A `wait_first!` takes 8 members: the message says \"this one has 9\"."),
            Expected::WaitFirstMessage("this one has 9".to_owned())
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
        assert_eq!(cases[0].lines, 1..=5);
    }

    #[test]
    fn a_case_ends_before_the_next_one() {
        let source = "#[cfg(feature = \"a\")]\n/// (E0308).\nmod a {}\n#[cfg(feature = \"b\")]\n/// (E0277).\nmod b {}\n";
        let lines: Vec<_> = cases_of(source)
            .into_iter()
            .map(|case| case.lines)
            .collect();
        assert_eq!(lines, [1..=3, 4..=6]);
    }
}

#[cfg(test)]
mod verdict {
    use super::*;
    use serde_json::json;

    fn case_in_lines_10_to_20() -> Case {
        Case {
            feature: "a".to_owned(),
            expected: Expected::ErrorCode("E0308".to_owned()),
            lines: 10..=20,
        }
    }

    fn refused_with(code: &str, file: &str, line: u64, expansion: &Value) -> CheckResult {
        CheckResult {
            exit_code: Some(101),
            diagnostics: vec![json!({
                "level": "error",
                "code": {"code": code},
                "rendered": "error: a text",
                "spans": [{
                    "is_primary": true, "file_name": file, "line_start": line, "expansion": expansion,
                }],
            })],
            cargo_text: String::new(),
        }
    }

    #[test]
    fn the_expected_code_in_the_lines_of_the_case_passes() {
        let result = refused_with("E0308", CASES_FILE, 12, &Value::Null);
        assert_eq!(judge(&case_in_lines_10_to_20(), &result), Ok(()));
    }

    #[test]
    fn the_expected_code_of_a_macro_call_in_the_lines_passes() {
        let call = json!({"span": {"file_name": CASES_FILE, "line_start": 12, "expansion": null}});
        let result = refused_with("E0308", "/std/macros.rs", 3, &call);
        assert_eq!(judge(&case_in_lines_10_to_20(), &result), Ok(()));
    }

    #[test]
    fn the_expected_code_at_another_place_does_not_pass() {
        for (file, line) in [(CASES_FILE, 21), ("src/fixtures.rs", 12)] {
            let result = refused_with("E0308", file, line, &Value::Null);
            assert!(
                judge(&case_in_lines_10_to_20(), &result).is_err(),
                "{file}:{line}"
            );
        }
    }

    #[test]
    fn another_code_in_the_lines_does_not_pass() {
        let result = refused_with("E0277", CASES_FILE, 12, &Value::Null);
        assert!(judge(&case_in_lines_10_to_20(), &result).is_err());
    }
}
