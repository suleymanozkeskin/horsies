//! Source scan: where a call of the durable context looks for a stop that its run accepted.
//!
//! A call that begins a step looks in the transaction that begins the step, after its last
//! lock (`StopCheck::WithTheLock`), and takes its place in the record with `advance_start`,
//! which does not look. A call with no such transaction looks before it does anything
//! (`StopCheck::BeforeTheCall`, or `advance_with_input`, which looks itself). The record of an
//! answer that the body has already is written also after a stop (`StopCheck::AnswerIsKnown`).
//!
//! Each function of `src/durable/` that names one of these is in a list
//! below. A function that is new there, or that changes its place, makes the scan red, and
//! its author decides: a call that begins a step belongs into [`LOOKS_WITH_THE_LOCK`]; a look
//! before the call needs a reason, because a stop can commit between that look and the lock
//! of the step.
//!
//! What the scan does not see: a function outside that folder, and whether a function that
//! is in a list passes its value on to the transaction.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use crate::core_crates::place_in_the_core;

/// The folder of the durable context, from the source folder of its crate.
const FOLDER: &str = "durable";

/// How deep the scan follows folders below [`FOLDER`]. The folder has 3 levels today. A
/// folder below the bound fails the scan; it is not left out.
const DEEPEST_LEVEL: usize = 8;

/// What a failed scan tells its reader.
const RULE: &str = "A call of the durable context that begins a step looks for an accepted \
     stop with its lock: advance_start and StopCheck::WithTheLock. Put a new function into \
     the list of its place in core/tests/stop_look_places.rs; a look before the call needs a \
     reason there.";

/// The functions that read the value of a check: each of them names every form.
const READS_THE_CHECK: [&str; 3] = [
    "frontier.rs::lock_and_fence_new_step_in_tx",
    "frontier.rs::persist_record",
    "frontier.rs::refusal_of_a_record_in",
];

/// The functions whose transaction looks after its last lock.
const LOOKS_WITH_THE_LOCK: [&str; 10] = [
    "frontier.rs::database_step",
    "frontier.rs::inline_step_attempt",
    "frontier.rs::listed_step_task",
    "frontier.rs::persist_record_of_a_call",
    "frontier.rs::start_child",
    "frontier.rs::start_task",
    "frontier/refused_input.rs::end_step_above_stored_maximum",
    "frontier/refused_input.rs::end_wake_up_step_without_stored_input",
    "frontier/step_batch.rs::prepare_steps",
    "frontier/step_batch.rs::write_group_in",
];

/// The functions that look before the call. `refused_before_the_call` is the refusal of an
/// input of a recorded send, start or signal_or_start: it looks only when the call ends
/// unrecorded, and that look writes nothing (its transaction rolls back) and only chooses the
/// error of the call; a refusal that is recorded is written under the run lock of
/// `fence_with_run_locks`, whose fence refuses a paused or ending run. A step without a body
/// writes no step that a stop could meet between the look and a lock.
const LOOKS_BEFORE_THE_CALL: [&str; 2] = [
    "recorded_calls/send_start.rs::refused_before_the_call",
    "step_without_body.rs::step_without_body",
];

/// The function that writes the record of an answer that the body has already.
const ANSWER_IS_KNOWN: [&str; 1] = ["frontier.rs::write_staged_segment_refusals"];

/// The calls that take their place in the record with a look of their own.
const ADVANCES_WITH_A_LOOK: [&str; 1] = ["frontier.rs::publish"];

/// The Rust files below `folder` that are no tests, each with its path from `folder`.
fn sources(folder: &Path) -> Vec<(String, PathBuf)> {
    let mut found = Vec::new();
    let mut open = vec![(folder.to_path_buf(), String::new(), 0_usize)];
    while let Some((at, prefix, level)) = open.pop() {
        assert!(
            level <= DEEPEST_LEVEL,
            "{} is deeper than the scan follows",
            at.display()
        );
        for entry in fs::read_dir(&at).expect("read a source folder") {
            let path = entry.expect("an entry of a source folder").path();
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .expect("a file name in UTF-8")
                .to_owned();
            if path.is_dir() && name != "tests" {
                open.push((path, format!("{prefix}{name}/"), level + 1));
            } else if name.ends_with(".rs") && !name.ends_with("tests.rs") {
                found.push((format!("{prefix}{name}"), path));
            }
        }
    }
    found.sort();
    found
}

/// The lines of `source` before its first test module that stands in the file itself.
fn production_lines(source: &str) -> Vec<&str> {
    let lines: Vec<&str> = source.lines().collect();
    let end = lines
        .windows(2)
        .position(|pair| {
            matches!(pair, [attribute, module]
                if attribute.trim() == "#[cfg(test)]"
                    && module.starts_with("mod ")
                    && module.trim_end().ends_with('{'))
        })
        .unwrap_or(lines.len());
    lines.into_iter().take(end).collect()
}

/// The name of the function that `line` begins, at the top of a file or of an `impl` block.
/// A function inside another one counts as a part of the outer one.
fn function_begun_by(line: &str) -> Option<&str> {
    let text = line.trim_start();
    if line.len() - text.len() > 4 {
        return None;
    }
    let (before, after) = text.split_once("fn ")?;
    let only_signature_words = before
        .split_whitespace()
        .all(|word| word.starts_with("pub") || matches!(word, "async" | "const" | "unsafe"));
    let name = after
        .split(|letter: char| !(letter.is_ascii_alphanumeric() || letter == '_'))
        .next()
        .unwrap_or_default();
    (only_signature_words && !name.is_empty()).then_some(name)
}

/// The functions of [`FOLDER`] that name `mark` outside a comment, as `<file>::<function>`.
fn functions_that_name(mark: &str) -> BTreeSet<String> {
    let folder = place_in_the_core(FOLDER);
    let mut found = BTreeSet::new();
    for (file, path) in sources(&folder) {
        let source = fs::read_to_string(&path).expect("read a source file");
        let mut function = "";
        for line in production_lines(&source) {
            if let Some(begun) = function_begun_by(line) {
                function = begun;
            }
            if line.contains(mark) && !line.trim_start().starts_with("//") {
                let _new = found.insert(format!("{file}::{function}"));
            }
        }
    }
    found
}

/// What differs between the functions that name `mark` and `listed`, or `None`.
fn fault_of(mark: &str, listed: &[&str]) -> Option<String> {
    let found = functions_that_name(mark);
    let listed: BTreeSet<String> = listed.iter().map(|name| (*name).to_owned()).collect();
    let new: Vec<&String> = found.difference(&listed).collect();
    let gone: Vec<&String> = listed.difference(&found).collect();
    (!new.is_empty() || !gone.is_empty()).then(|| {
        format!("{mark}: not in its list: {new:?}; in its list and not in the sources: {gone:?}")
    })
}

/// `own` and the functions that read the value of a check.
fn with_the_readers(own: &[&'static str]) -> Vec<&'static str> {
    own.iter().chain(&READS_THE_CHECK).copied().collect()
}

#[test]
fn each_function_that_looks_for_a_stop_is_in_the_list_of_its_place() {
    let faults: Vec<String> = [
        fault_of(
            "StopCheck::WithTheLock",
            &with_the_readers(&LOOKS_WITH_THE_LOCK),
        ),
        fault_of(
            "StopCheck::BeforeTheCall",
            &with_the_readers(&LOOKS_BEFORE_THE_CALL),
        ),
        fault_of(
            "StopCheck::AnswerIsKnown",
            &with_the_readers(&ANSWER_IS_KNOWN),
        ),
        fault_of(".advance_with_input(", &ADVANCES_WITH_A_LOOK),
    ]
    .into_iter()
    .flatten()
    .collect();

    assert!(faults.is_empty(), "{RULE}\n{}", faults.join("\n"));
}

#[test]
fn the_scan_names_the_function_of_a_line_and_stops_at_a_test_module() {
    assert_eq!(
        function_begun_by("    pub(super) async fn start_task("),
        Some("start_task")
    );
    assert_eq!(
        function_begun_by("fn sources(folder: &Path) {"),
        Some("sources")
    );
    assert_eq!(function_begun_by("        fn inner() {"), None);
    assert_eq!(
        function_begun_by("    /// The fn that begins a step."),
        None
    );
    assert_eq!(
        function_begun_by("    let stop = StopCheck::BeforeTheCall;"),
        None
    );

    let source = "fn a() {}\n#[cfg(test)]\nmod tests {\n    fn b() {}\n}\n";
    assert_eq!(production_lines(source), ["fn a() {}"]);
    let no_module = "fn a() {}\n#[cfg(test)]\nfn b() {}\n";
    assert_eq!(production_lines(no_module).len(), 3);
}
