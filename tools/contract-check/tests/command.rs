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

fn check_arguments(snapshot: &Path) -> Vec<&str> {
    vec![
        "check",
        "--snapshot",
        snapshot.to_str().expect("a UTF-8 path"),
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
    let missing = scratch.missing("contract.snapshot");
    let arguments = check_arguments(&missing);
    let output = run(&arguments, Some(UNREACHABLE_URL));
    assert_fails_with(&output, "contract.snapshot");
    assert_fails_with(&output, "cannot read");
}

#[test]
fn an_unreachable_database_fails_the_check_with_valid_files() {
    let scratch = Scratch::new("unreachable");
    let snapshot = scratch.file("contract.snapshot", SNAPSHOT_TEXT);
    let arguments = check_arguments(&snapshot);
    assert_fails_with(
        &run(&arguments, Some(UNREACHABLE_URL)),
        "connecting to the database failed",
    );
}

#[test]
fn an_unset_database_url_fails_the_check() {
    let scratch = Scratch::new("no_url");
    let snapshot = scratch.file("contract.snapshot", SNAPSHOT_TEXT);
    let arguments = check_arguments(&snapshot);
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
        (vec!["check"], "--snapshot is required"),
        (
            vec!["check", "--snapshot", "a", "--previous-snapshot", "b"],
            "--previous-snapshot needs --release-version",
        ),
    ] {
        assert_fails_with(&run(&arguments, Some(UNREACHABLE_URL)), fragment);
    }
}

#[test]
fn a_patch_release_needs_the_snapshot_of_the_previous_release() {
    let scratch = Scratch::new("patch_release");
    let snapshot = scratch.file("contract.snapshot", SNAPSHOT_TEXT);
    let missing = scratch.missing("previous.snapshot");
    let mut arguments = check_arguments(&snapshot);
    arguments.extend(["--release-version", "0.9.1"]);
    assert_fails_with(
        &run(&arguments, Some(UNREACHABLE_URL)),
        "release 0.9.1 is a patch release, so --previous-snapshot is required",
    );
    arguments.extend([
        "--previous-snapshot",
        missing.to_str().expect("a UTF-8 path"),
    ]);
    assert_fails_with(&run(&arguments, Some(UNREACHABLE_URL)), "previous.snapshot");
}

/// The previous release of a minor release can have a snapshot of an earlier form.
#[test]
fn a_minor_release_does_not_read_the_snapshot_of_the_previous_release() {
    let scratch = Scratch::new("minor_release");
    let snapshot = scratch.file("contract.snapshot", SNAPSHOT_TEXT);
    let earlier = scratch.file("previous.snapshot", "migration 1001 EXCLUSIVE\n");
    let mut arguments = check_arguments(&snapshot);
    arguments.extend([
        "--release-version",
        "0.10.0",
        "--previous-snapshot",
        earlier.to_str().expect("a UTF-8 path"),
    ]);
    assert_fails_with(
        &run(&arguments, Some(UNREACHABLE_URL)),
        "connecting to the database failed",
    );
}
