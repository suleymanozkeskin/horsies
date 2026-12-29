//! The binary `perennial-contract-snapshot` fails closed: a missing file, an
//! unreadable file, an unreachable database and a malformed argument each
//! end the command with exit code 1 and a message that names the subject.
//! Their unreachable address is a closed port on the loopback interface.
//!
//! One test compares with the schema of this build. It needs a PostgreSQL
//! server: `PERENNIAL_TEST_DATABASE_URL` names a database of it, and the test
//! creates and drops two databases beside that one.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const BINARY: &str = env!("CARGO_BIN_EXE_perennial-contract-snapshot");

/// A closed port of the loopback interface: the connection is refused.
const UNREACHABLE_URL: &str = "postgresql://nobody:nothing@127.0.0.1:1/unreachable";

/// The variable that names a database of the server for the test databases.
const SERVER_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL";

/// The snapshot that the repository holds.
const COMMITTED_SNAPSHOT: &str = include_str!("../../../core/contract/contract.snapshot");

const SNAPSHOT_TEXT: &str = "column t.a text NULL NO DEFAULT\n";

struct Scratch {
    directory: PathBuf,
}

impl Scratch {
    fn new(name: &str) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "perennial_contract_check_{name}_{}",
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
        .env_remove("PERENNIAL_CONTRACT_DATABASE_URL");
    if let Some(url) = database_url {
        command.env("PERENNIAL_CONTRACT_DATABASE_URL", url);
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
    assert_fails_with(&run(&arguments, None), "PERENNIAL_CONTRACT_DATABASE_URL");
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

/// Runs one statement on the database at `url`.
fn execute(url: &str, statement: &str) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("start the async runtime");
    runtime.block_on(async {
        let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
            .await
            .expect("connect to the test server");
        let driver = tokio::spawn(connection);
        client
            .batch_execute(statement)
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error:?}"));
        drop(client);
        driver
            .await
            .expect("the connection task ends")
            .expect("the connection closes");
    });
}

/// `url` with `database` in place of its database. Its parameters stay. Pure.
fn with_database(url: &str, database: &str) -> String {
    let (address, parameters) = match url.split_once('?') {
        Some((address, parameters)) => (address, format!("?{parameters}")),
        None => (url, String::new()),
    };
    let (server, _database) = address
        .rsplit_once('/')
        .expect("the URL of the test server names a database");
    format!("{server}/{database}{parameters}")
}

/// The output of a check of `snapshot` against the schema of this build, in a
/// new database that is dropped at the end.
fn check_in_a_new_database(server_url: &str, name: &str, snapshot: &Path) -> Output {
    let database = format!("perennial_contract_{name}_{}", std::process::id());
    execute(server_url, &format!("CREATE DATABASE {database}"));
    let output = run(
        &check_arguments(snapshot),
        Some(&with_database(server_url, &database)),
    );
    execute(
        server_url,
        &format!("DROP DATABASE {database} WITH (FORCE)"),
    );
    output
}

#[test]
fn a_snapshot_that_lacks_one_line_fails_the_check_and_the_committed_one_passes() {
    let server_url = std::env::var(SERVER_URL_VARIABLE)
        .unwrap_or_else(|error| panic!("{SERVER_URL_VARIABLE}: {error}"));
    let scratch = Scratch::new("difference");

    let committed = scratch.file("committed.snapshot", COMMITTED_SNAPSHOT);
    let passed = check_in_a_new_database(&server_url, "committed", &committed);
    assert_eq!(passed.status.code(), Some(0), "{passed:?}");

    let first_line = COMMITTED_SNAPSHOT
        .lines()
        .next()
        .expect("the committed snapshot has a line");
    let without_the_first_line = COMMITTED_SNAPSHOT.replacen(&format!("{first_line}\n"), "", 1);
    let changed = scratch.file("changed.snapshot", &without_the_first_line);
    let failed = check_in_a_new_database(&server_url, "changed", &changed);
    assert_fails_with(&failed, first_line);
}
