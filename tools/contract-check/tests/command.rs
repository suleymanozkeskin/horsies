//! The binary `horsies-contract-snapshot` fails closed: a missing file, an
//! unreadable file, an unreachable database and a malformed argument each
//! end the command with exit code 1 and a message that names the subject.
//! No test connects to a database server: the unreachable address is a
//! closed port on the loopback interface.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const BINARY: &str = env!("CARGO_BIN_EXE_horsies-contract-snapshot");

/// A closed port of the loopback interface: the connection is refused.
const UNREACHABLE_URL: &str = "postgresql://nobody:nothing@127.0.0.1:1/unreachable";

const SNAPSHOT_TEXT: &str = "column t.a text NULL NO DEFAULT\n";

struct Scratch {
    directory: PathBuf,
}

impl Scratch {
    fn new(name: &str) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "horsies_contract_check_{name}_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).expect("create the scratch directory");
        Self { directory }
    }

    fn file(&self, name: &str, text: &str) -> PathBuf {
        let path = self.directory.join(name);
        std::fs::write(&path, text).expect("write a fixture file");
        path
    }

    fn missing(&self, name: &str) -> PathBuf {
        self.directory.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _removed = std::fs::remove_dir_all(&self.directory);
    }
}

fn run(arguments: &[&str], database_url: Option<&str>) -> Output {
    let mut command = Command::new(BINARY);
    command
        .args(arguments)
        .env_remove("HORSIES_CONTRACT_DATABASE_URL");
    if let Some(url) = database_url {
        command.env("HORSIES_CONTRACT_DATABASE_URL", url);
    }
    command.output().expect("run the binary")
}

fn check_arguments<'a>(snapshot: &'a Path, line: &'a Path, base: &'a Path) -> Vec<&'a str> {
    vec![
        "check",
        "--snapshot",
        snapshot.to_str().expect("a UTF-8 path"),
        "--release-line",
        line.to_str().expect("a UTF-8 path"),
        "--base-snapshot",
        base.to_str().expect("a UTF-8 path"),
        "--base-release-line",
        line.to_str().expect("a UTF-8 path"),
    ]
}

fn assert_fails_with(output: &Output, fragment: &str) {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let message = String::from_utf8_lossy(&output.stderr);
    assert!(
        message.contains(fragment),
        "{fragment:?} not in {message:?}"
    );
}

#[test]
fn a_missing_snapshot_file_fails_the_check_by_its_name() {
    let scratch = Scratch::new("missing_snapshot");
    let line = scratch.file("release_line", "1\n");
    let base = scratch.file("base.snapshot", SNAPSHOT_TEXT);
    let missing = scratch.missing("contract.snapshot");
    let arguments = check_arguments(&missing, &line, &base);
    let output = run(&arguments, Some(UNREACHABLE_URL));
    assert_fails_with(&output, "contract.snapshot");
    assert_fails_with(&output, "cannot read");
}

#[test]
fn a_missing_release_line_file_fails_the_check() {
    let scratch = Scratch::new("missing_line");
    let snapshot = scratch.file("contract.snapshot", SNAPSHOT_TEXT);
    let base = scratch.file("base.snapshot", SNAPSHOT_TEXT);
    let missing = scratch.missing("release_line");
    let arguments = check_arguments(&snapshot, &missing, &base);
    assert_fails_with(&run(&arguments, Some(UNREACHABLE_URL)), "release_line");
}

#[test]
fn a_missing_base_file_fails_the_check() {
    let scratch = Scratch::new("missing_base");
    let snapshot = scratch.file("contract.snapshot", SNAPSHOT_TEXT);
    let line = scratch.file("release_line", "1\n");
    let missing = scratch.missing("base.snapshot");
    let arguments = check_arguments(&snapshot, &line, &missing);
    assert_fails_with(&run(&arguments, Some(UNREACHABLE_URL)), "base.snapshot");
}

#[test]
fn a_release_line_that_is_not_an_integer_fails_the_check() {
    let scratch = Scratch::new("bad_line");
    let snapshot = scratch.file("contract.snapshot", SNAPSHOT_TEXT);
    let line = scratch.file("release_line", "one\n");
    let base = scratch.file("base.snapshot", SNAPSHOT_TEXT);
    let arguments = check_arguments(&snapshot, &line, &base);
    assert_fails_with(&run(&arguments, Some(UNREACHABLE_URL)), "not one integer");
}

#[test]
fn an_unreachable_database_fails_the_check_with_valid_files() {
    let scratch = Scratch::new("unreachable");
    let snapshot = scratch.file("contract.snapshot", SNAPSHOT_TEXT);
    let line = scratch.file("release_line", "1\n");
    let base = scratch.file("base.snapshot", SNAPSHOT_TEXT);
    let arguments = check_arguments(&snapshot, &line, &base);
    assert_fails_with(
        &run(&arguments, Some(UNREACHABLE_URL)),
        "connecting to the database failed",
    );
}

#[test]
fn an_unset_database_url_fails_the_check() {
    let scratch = Scratch::new("no_url");
    let snapshot = scratch.file("contract.snapshot", SNAPSHOT_TEXT);
    let line = scratch.file("release_line", "1\n");
    let base = scratch.file("base.snapshot", SNAPSHOT_TEXT);
    let arguments = check_arguments(&snapshot, &line, &base);
    assert_fails_with(&run(&arguments, None), "HORSIES_CONTRACT_DATABASE_URL");
}

#[test]
fn an_unreachable_database_fails_the_generator() {
    let scratch = Scratch::new("generate_unreachable");
    let output = scratch.missing("contract.snapshot");
    let output_text = output.to_str().expect("a UTF-8 path");
    let result = run(
        &["generate", "--output", output_text],
        Some(UNREACHABLE_URL),
    );
    assert_fails_with(&result, "connecting to the database failed");
    assert!(!output.exists(), "a failed generator writes no file");
}

#[test]
fn malformed_arguments_fail() {
    for (arguments, fragment) in [
        (vec![], "no command"),
        (vec!["verify"], "unknown command"),
        (vec!["generate"], "--output is required"),
        (vec!["check", "--bogus"], "unknown argument"),
        (vec!["generate", "--output"], "has no value"),
        (
            vec!["generate", "--output", "a", "--output", "b"],
            "given twice",
        ),
        (
            vec!["check", "--snapshot", "a", "--release-line", "b"],
            "give exactly one of",
        ),
    ] {
        assert_fails_with(&run(&arguments, Some(UNREACHABLE_URL)), fragment);
    }
}

#[test]
fn a_release_version_needs_its_previous_line() {
    let scratch = Scratch::new("release_arguments");
    let snapshot = scratch.file("contract.snapshot", SNAPSHOT_TEXT);
    let line = scratch.file("release_line", "1\n");
    let mut arguments = check_arguments(&snapshot, &line, &line);
    arguments.extend(["--release-version", "0.9.1"]);
    assert_fails_with(
        &run(&arguments, Some(UNREACHABLE_URL)),
        "give exactly one of",
    );
}
