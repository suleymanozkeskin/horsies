//! Scenario CLI-01: a Rust program that gives its command line to `horsies::cli::run`.
//!
//! The program is the binary `e2e-cli` (one task that names only its timeout, one shared async worker). Each test runs
//! it as a process and reads its exit status, its standard output and its standard error:
//!
//! - `check`: exit 0, the counts and every default that the task uses.
//! - `check --live`: a database with no schema is refused (exit 2); a database that a worker installed is checked (the
//!   exit is 0 for no line, 1 for findings only, 2 for a problem, as the lines on standard error say); a port with no
//!   server is transient (exit 3).
//! - `worker`: a SIGTERM stops it with exit 0 and the stop line; a client with no worker is refused (exit 2).
//! - A command line that names no command is refused (exit 64).

use std::fs::File;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use horsies_program_test_support::database::ScratchDatabase;

const PROGRAM: &str = env!("CARGO_BIN_EXE_e2e-cli");
const UNREACHABLE_URL: &str = "postgresql://postgres:unused@127.0.0.1:1/horsies";
const READY_BOUND: Duration = Duration::from_secs(90);
const STOP_BOUND: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(250);

/// What a run of the program gave.
struct Ran {
    status: i32,
    stdout: String,
    stderr: String,
}

/// A folder for the output files of one test, removed when the test ends.
struct OutputFolder(PathBuf);

impl OutputFolder {
    fn new(label: &str) -> OutputFolder {
        let folder =
            std::env::temp_dir().join(format!("horsies-cli01-{label}-{}", std::process::id()));
        std::fs::create_dir_all(&folder).expect("the output folder");
        OutputFolder(folder)
    }
}

impl Drop for OutputFolder {
    fn drop(&mut self) {
        for name in ["stdout", "stderr"] {
            let _removed = std::fs::remove_file(self.0.join(name));
        }
        let _removed = std::fs::remove_dir(&self.0);
    }
}

fn spawn(folder: &OutputFolder, url: &str, worker: &str, arguments: &[&str]) -> Child {
    let out = File::create(folder.0.join("stdout")).expect("the stdout file");
    let err = File::create(folder.0.join("stderr")).expect("the stderr file");
    Command::new(PROGRAM)
        .args(arguments)
        .env("DATABASE_URL", url)
        .env("E2E_CLI_WORKER", worker)
        .stdin(Stdio::null())
        .stdout(out)
        .stderr(err)
        .spawn()
        .expect("the program starts")
}

fn read(folder: &OutputFolder, name: &str) -> String {
    std::fs::read_to_string(folder.0.join(name)).expect("the output file")
}

/// Waits for `child` to end within `bound`; a child that is still running is killed and the test fails.
fn finish(mut child: Child, folder: &OutputFolder, bound: Duration) -> Ran {
    let started = Instant::now();
    loop {
        match child.try_wait().expect("the wait on the program") {
            Some(status) => {
                return Ran {
                    status: status.code().expect("the program ended with a code"),
                    stdout: read(folder, "stdout"),
                    stderr: read(folder, "stderr"),
                };
            }
            None if started.elapsed() > bound => {
                child.kill().expect("the kill of a program past its bound");
                let _ended = child.wait();
                panic!(
                    "the program ran past {bound:?}: {} {}",
                    read(folder, "stdout"),
                    read(folder, "stderr")
                );
            }
            None => std::thread::sleep(POLL),
        }
    }
}

fn run(label: &str, url: &str, worker: &str, arguments: &[&str]) -> Ran {
    let folder = OutputFolder::new(label);
    let child = spawn(&folder, url, worker, arguments);
    finish(child, &folder, STOP_BOUND)
}

const ALL_DEFAULTS: [&str; 4] = [
    "[DEFAULT] queue (task cli_e2e_ping): default (priority 50)",
    "[DEFAULT] retry (task cli_e2e_ping): none (at most one attempt)",
    "[DEFAULT] retention (task cli_e2e_ping): 7 days",
    "[DEFAULT] cancel_grace (task cli_e2e_ping): 5 s",
];

#[test]
fn check_prints_the_counts_and_every_default_and_exits_0() {
    let ran = run("check", UNREACHABLE_URL, "shared", &["check"]);
    assert_eq!(ran.status, 0, "{}", ran.stderr);
    let mut expected = vec!["check passed: 1 definitions, 0 builders"];
    expected.extend(ALL_DEFAULTS);
    assert_eq!(ran.stdout.lines().collect::<Vec<_>>(), expected);
    assert_eq!(ran.stderr, "");
}

#[test]
fn a_command_line_with_no_command_or_a_wrong_one_prints_the_usage_and_exits_64() {
    for arguments in [&[][..], &["serve"][..], &["check", "--lve"][..]] {
        let ran = run("usage", UNREACHABLE_URL, "shared", arguments);
        assert_eq!(ran.status, 64, "{arguments:?}: {}", ran.stderr);
        assert_eq!(ran.stdout, "", "{arguments:?}");
        assert!(
            ran.stderr.starts_with("usage: "),
            "{arguments:?}: {}",
            ran.stderr
        );
        assert!(
            ran.stderr.contains(": error: "),
            "{arguments:?}: {}",
            ran.stderr
        );
    }
}

#[tokio::test]
async fn a_live_check_of_a_port_with_no_server_is_transient_and_exits_3() {
    let ran = run("unreach", UNREACHABLE_URL, "shared", &["check", "--live"]);
    assert_eq!(ran.status, 3, "{}", ran.stderr);
    assert_eq!(ran.stdout, "");
    assert!(
        ran.stderr
            .starts_with("transient error (DATABASE_UNREACHABLE): "),
        "{}",
        ran.stderr
    );
}

#[tokio::test]
async fn a_live_check_of_a_database_with_no_schema_is_refused_and_exits_2() {
    let database = ScratchDatabase::create("cli_noschema")
        .await
        .expect("the scratch database");
    let ran = run("noschema", database.url(), "shared", &["check", "--live"]);
    assert_eq!(ran.status, 2, "{}", ran.stderr);
    assert_eq!(ran.stdout, "");
    assert!(
        ran.stderr
            .starts_with("deploy error (DATABASE_SCHEMA_OBJECT_MISSING): "),
        "{}",
        ran.stderr
    );
}

#[tokio::test]
async fn a_worker_stops_on_sigterm_with_its_line_and_exit_0_and_then_the_database_is_checked() {
    let database = ScratchDatabase::create("cli_worker")
        .await
        .expect("the scratch database");
    let folder = OutputFolder::new("worker");
    let worker = spawn(&folder, database.url(), "shared", &["worker"]);
    // The worker installs the schema; the live check is refused for the missing schema until it has.
    let started = Instant::now();
    loop {
        let probe = run("probe", database.url(), "shared", &["check", "--live"]);
        if !probe
            .stderr
            .starts_with("deploy error (DATABASE_SCHEMA_OBJECT_MISSING)")
        {
            check_live_output_matches_its_status(&probe);
            break;
        }
        assert!(
            started.elapsed() < READY_BOUND,
            "the worker installed no schema: {}",
            probe.stderr
        );
        std::thread::sleep(POLL);
    }
    let pid = i32::try_from(worker.id()).expect("a process id fits an i32");
    // SAFETY: `kill` takes a process id and a signal number and touches no memory; the id is the id of a child that
    // this test started and has not waited for.
    let sent = unsafe { libc::kill(pid, libc::SIGTERM) };
    assert_eq!(sent, 0, "the SIGTERM to the worker");
    let ran = finish(worker, &folder, STOP_BOUND);
    assert_eq!(ran.status, 0, "{}", ran.stderr);
    assert!(
        ran.stdout.starts_with("worker stopped (STOP_SIGNAL) at "),
        "{}",
        ran.stdout
    );
    assert_eq!(ran.stdout.lines().count(), 1, "{}", ran.stdout);
}

/// The exit status of a live check that read the database follows its output: 2 when a line is a problem, 1 when every
/// line is a finding, 0 when there is no line (and then the passed line is on standard output).
fn check_live_output_matches_its_status(ran: &Ran) {
    assert!(
        ran.stdout.starts_with("installation id: "),
        "{}",
        ran.stdout
    );
    let problems = ran
        .stderr
        .lines()
        .filter(|line| line.starts_with("[PROBLEM] "))
        .count();
    let findings = ran
        .stderr
        .lines()
        .filter(|line| line.starts_with("[FINDING] "))
        .count();
    assert_eq!(
        problems + findings,
        ran.stderr.lines().count(),
        "a line that is neither: {}",
        ran.stderr
    );
    let expected = match (problems, findings) {
        (0, 0) => 0,
        (0, _) => 1,
        (_, _) => 2,
    };
    assert_eq!(ran.status, expected, "{} {}", ran.stdout, ran.stderr);
    assert_eq!(
        ran.stdout.ends_with("live check passed\n"),
        expected == 0,
        "{}",
        ran.stdout
    );
}

#[tokio::test]
async fn a_client_with_no_worker_is_refused_by_the_worker_command_and_exits_2() {
    let database = ScratchDatabase::create("cli_noworker")
        .await
        .expect("the scratch database");
    let ran = run("noworker", database.url(), "none", &["worker"]);
    assert_eq!(ran.status, 2, "{}", ran.stderr);
    assert_eq!(ran.stdout, "");
    assert!(
        ran.stderr
            .starts_with("worker refused (WORKER_CONFIG_MISSING): "),
        "{}",
        ran.stderr
    );
}
