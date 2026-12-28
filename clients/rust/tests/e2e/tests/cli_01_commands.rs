//! Scenario CLI-01: a Rust program that gives its command line to `perennial::cli::create_and_run`.
//!
//! The program is the binary `e2e-cli` (one task that names only its timeout, one shared async worker). Each test runs
//! it as a process and reads its exit status, its standard output and its standard error:
//!
//! - `check`: exit 0, the counts and every default that the task uses.
//! - `check --live`: a database with no schema is refused (exit 3); a database that a worker installed is checked (the
//!   exit is 0 for no line, 7 for findings only, 8 for a problem, as the lines on standard error say); a port with no
//!   server is transient (exit 4).
//! - `worker`: a SIGTERM stops it with exit 0 and the stop line; a client with no worker is refused (exit 2).
//! - `worker` runs tasks: its child processes start the same binary, `cli::run` serves them, and a shared task and an
//!   isolated task each end completed.
//! - A command line that names no command is refused (exit 64).
//! - `worker` with a URL with no password, on a server that asks for one: refused (exit 3).

use std::ffi::OsStr;
use std::fs::File;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use perennial::{NoError, SendOutcome, Task, TaskCall, TaskRunRef, WaitAnswer};
use perennial_e2e::harness::{live_worker_id, producer, when_range_open};
use perennial_e2e::programs::command_line::{
    self, IsolatedPing, Ping, REPEATED_TASK_NAME, SHARED_AND_ISOLATED, WorkerChoice,
};
use perennial_e2e::programs::schedule_sets::SetBuild;
use perennial_program_test_support::database::ScratchDatabase;

const PROGRAM: &str = env!("CARGO_BIN_EXE_e2e-cli");
const UNREACHABLE_URL: &str = "postgresql://postgres:unused@127.0.0.1:1/perennial";
const READY_BOUND: Duration = Duration::from_secs(90);
const STOP_BOUND: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(250);
/// How long a sent task may take to end once its worker is live: the worker boots its child processes, then claims and
/// runs the task. The bound of a booting worker on a loaded machine, as for the schema install.
const TASK_END_BOUND: Duration = READY_BOUND;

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
            std::env::temp_dir().join(format!("perennial-cli01-{label}-{}", std::process::id()));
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

fn spawn(folder: &OutputFolder, url: &str, worker: &str, arguments: &[impl AsRef<OsStr>]) -> Child {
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

fn run(label: &str, url: &str, worker: &str, arguments: &[impl AsRef<OsStr>]) -> Ran {
    let folder = OutputFolder::new(label);
    let child = spawn(&folder, url, worker, arguments);
    finish(child, &folder, STOP_BOUND)
}

const ALL_DEFAULTS: [&str; 5] = [
    "[DEFAULT] queue (task cli_e2e_ping): default (priority 50)",
    "[DEFAULT] retry (task cli_e2e_ping): none (at most one attempt)",
    "[DEFAULT] retention (task cli_e2e_ping): 7 days",
    "[DEFAULT] cancel_grace (task cli_e2e_ping): 5 s",
    "[DEFAULT] output_limit (task cli_e2e_ping): 1 GiB",
];

/// The worker of the program has short times: beat 1 s, self-stop 3 s, margin 1 s.
const LOST_WORKER: &str = "[WORKER] a lost worker is declared dead after 10 s (self_stop_after 3 s + beat_interval 1 s \
     + kill of the children 5 s + liveness_margin 1 s); its running work is recovered within 19 s \
     (+ beat_interval 1 s + kill of the children 5 s + 3 recovery turns of 1 s)";

#[test]
fn check_prints_the_counts_every_default_and_the_times_of_a_lost_worker_and_exits_0() {
    let ran = run("check", UNREACHABLE_URL, "shared", &["check"]);
    assert_eq!(ran.status, 0, "{}", ran.stderr);
    let mut expected = vec!["check passed: 1 definitions, 0 builders"];
    expected.extend(ALL_DEFAULTS);
    expected.push(LOST_WORKER);
    assert_eq!(ran.stdout.lines().collect::<Vec<_>>(), expected);
    assert_eq!(ran.stderr, "");
}

#[test]
fn check_of_a_client_with_no_worker_prints_no_line_of_a_worker() {
    let ran = run("check-none", UNREACHABLE_URL, "none", &["check"]);
    assert_eq!(ran.status, 0, "{}", ran.stderr);
    assert!(!ran.stdout.contains("[WORKER]"), "{}", ran.stdout);
}

/// The command creates the client first, so a check that comes to its end proves that `create` took the config.
#[test]
fn check_names_a_worker_that_lists_schedules_and_has_no_scheduler_and_exits_7() {
    let without = SetBuild::BillingNoScheduler.program_name();
    let ran = run("check-no-scheduler", UNREACHABLE_URL, without, &["check"]);
    assert_eq!(ran.status, 7, "{}", ran.stderr);
    let lines: Vec<&str> = ran.stderr.lines().collect();
    assert_eq!(lines.len(), 3, "{}", ran.stderr);
    assert_eq!(
        lines[0],
        "[FINDING] WORKER_HAS_NO_SCHEDULER (worker profile sch03-worker): the schedule set billing lists 1 \
         schedule(s), and the app has no scheduler: they do not fire on this worker"
    );
    let with = SetBuild::Billing.program_name();
    let ran = run("check-scheduler", UNREACHABLE_URL, with, &["check"]);
    assert_eq!((ran.status, ran.stderr.as_str()), (0, ""));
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

#[test]
fn an_argument_that_is_not_utf_8_prints_the_usage_and_exits_64() {
    let argument = OsStr::from_bytes(b"\xff\xfe");
    let ran = run("not-utf-8", UNREACHABLE_URL, "shared", &[argument]);
    assert_eq!(ran.status, 64, "{}", ran.stderr);
    assert_eq!(ran.stdout, "");
    assert!(ran.stderr.starts_with("usage: "), "{}", ran.stderr);
}

/// The program gives its definitions to `perennial::cli::create_and_run`, so a refused `Client::create` is an answer of
/// the command.
#[test]
fn a_check_of_definitions_with_a_problem_exits_8() {
    let ran = run(
        "check-problem",
        UNREACHABLE_URL,
        REPEATED_TASK_NAME,
        &["check"],
    );
    assert_eq!(
        ran.status, 8,
        "the exit of a check that found a problem: {}",
        ran.stderr
    );
    assert!(
        ran.stderr.starts_with("[PROBLEM] "),
        "the problem: {}",
        ran.stderr
    );
}

#[test]
fn a_worker_of_definitions_with_a_problem_prints_it_and_exits_1() {
    let ran = run(
        "worker-problem",
        UNREACHABLE_URL,
        REPEATED_TASK_NAME,
        &["worker"],
    );
    assert_eq!(ran.status, 1, "{}", ran.stderr);
    assert!(ran.stderr.starts_with("[PROBLEM] "), "{}", ran.stderr);
}

#[tokio::test]
async fn a_live_check_of_a_port_with_no_server_is_transient_and_exits_4() {
    let ran = run("unreach", UNREACHABLE_URL, "shared", &["check", "--live"]);
    assert_eq!(ran.status, 4, "{}", ran.stderr);
    assert_eq!(ran.stdout, "");
    assert!(
        ran.stderr
            .starts_with("transient error (DATABASE_UNREACHABLE): "),
        "{}",
        ran.stderr
    );
}

/// `AuthenticationCleartextPassword` of the PostgreSQL protocol.
const ASKS_FOR_CLEARTEXT_PASSWORD: [u8; 9] = [b'R', 0, 0, 0, 8, 0, 0, 0, 3];

/// Serves on a local port that answers every startup message with a request for a cleartext password, and gives the
/// port. Its threads end with the test process.
fn password_asking_server() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the server");
    let port = listener.local_addr().expect("the address").port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            std::thread::spawn(move || {
                let mut buffer = [0_u8; 1024];
                if stream.read(&mut buffer).is_ok_and(|read| read > 0)
                    && stream.write_all(&ASKS_FOR_CLEARTEXT_PASSWORD).is_ok()
                {
                    while stream.read(&mut buffer).is_ok_and(|read| read > 0) {}
                }
            });
        }
    });
    port
}

/// The test database trusts every login, so a server on a local socket asks for the password.
#[test]
fn a_worker_with_no_password_on_a_server_that_asks_for_one_exits_3() {
    let port = password_asking_server();
    let url = format!("postgresql://alice@127.0.0.1:{port}/jobs?sslmode=disable");
    let folder = OutputFolder::new("password");
    let out = File::create(folder.0.join("stdout")).expect("the stdout file");
    let err = File::create(folder.0.join("stderr")).expect("the stderr file");
    // No password from the URL, from PGPASSWORD or from a ~/.pgpass.
    let worker = Command::new(PROGRAM)
        .arg("worker")
        .env("DATABASE_URL", &url)
        .env("E2E_CLI_WORKER", "shared")
        .env_remove("PGPASSWORD")
        .env("HOME", &folder.0)
        .stdin(Stdio::null())
        .stdout(out)
        .stderr(err)
        .spawn()
        .expect("the program starts");
    let ran = finish(worker, &folder, STOP_BOUND);
    assert_eq!(ran.status, 3, "{}", ran.stderr);
    // The log lines of the boot stand before the refusal.
    assert!(
        ran.stderr
            .lines()
            .any(|line| line.starts_with("worker refused (DATABASE_PASSWORD_MISSING): ")),
        "{}",
        ran.stderr
    );
    assert!(
        ran.stderr.contains(&format!("@127.0.0.1:{port}/jobs")),
        "{}",
        ran.stderr
    );
}

#[tokio::test]
async fn a_live_check_of_a_database_with_no_schema_is_refused_and_exits_3() {
    let database = ScratchDatabase::create("cli_noschema")
        .await
        .expect("the scratch database");
    let ran = run("noschema", database.url(), "shared", &["check", "--live"]);
    assert_eq!(ran.status, 3, "{}", ran.stderr);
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

/// How many problems and findings the live check wrote. Each one is three lines: the problem or finding, its place in the
/// source, and the suggested fix.
fn reported_problems_and_findings(stderr: &str) -> (usize, usize) {
    let lines: Vec<&str> = stderr.lines().collect();
    let (entries, rest) = lines.as_chunks::<3>();
    assert!(
        rest.is_empty(),
        "lines after the last whole entry: {stderr}"
    );
    let mut problems = 0;
    let mut findings = 0;
    for [first, place, fix] in entries {
        if first.starts_with("[PROBLEM] ") {
            problems += 1;
        } else if first.starts_with("[FINDING] ") {
            findings += 1;
        } else {
            panic!("a line that is neither a problem nor a finding: {first}");
        }
        assert!(place.starts_with("  --> "), "the place of {first}: {place}");
        assert!(
            fix.starts_with("  = fix: "),
            "the suggested fix of {first}: {fix}"
        );
    }
    (problems, findings)
}

/// The exit status of a live check that read the database follows its output: 8 when it names a problem, 7 when it names
/// findings only, 0 when it names neither (and then the passed line is on standard output).
fn check_live_output_matches_its_status(ran: &Ran) {
    assert!(
        ran.stdout.starts_with("installation id: "),
        "{}",
        ran.stdout
    );
    let fact = ran.stdout.lines().nth(1).unwrap_or_default();
    assert!(
        fact.starts_with("[TRANSACTION] ") && !fact.contains("could not be read"),
        "{}",
        ran.stdout
    );
    let (problems, findings) = reported_problems_and_findings(&ran.stderr);
    let expected = match (problems, findings) {
        (0, 0) => 0,
        (0, _) => 7,
        (_, _) => 8,
    };
    assert_eq!(ran.status, expected, "{} {}", ran.stdout, ran.stderr);
    assert_eq!(
        ran.stdout.ends_with("live check passed\n"),
        expected == 0,
        "{}",
        ran.stdout
    );
}

/// Sends the task call that `call` makes, again while the id range of the fresh database is not open, and gives its
/// outcome.
async fn sent(
    app: &perennial::Client,
    call: fn(()) -> TaskCall<(), (), NoError>,
) -> SendOutcome<TaskRunRef<(), (), NoError>> {
    when_range_open(async || app.send(call(())).await).await
}

/// A worker process that a test started. Dropped while it runs (a check failed before the stop), it is killed and
/// waited for, so a failed test leaves no process.
struct WorkerProcess(Option<Child>);

impl WorkerProcess {
    fn pid(&self) -> u32 {
        self.0.as_ref().map(Child::id).expect("a running worker")
    }

    /// Stops the worker with a SIGTERM and waits for its end within `STOP_BOUND`.
    fn stop_with_sigterm(mut self, folder: &OutputFolder) -> Ran {
        let worker = self.0.take().expect("a running worker");
        let pid = i32::try_from(worker.id()).expect("a process id fits an i32");
        // SAFETY: `kill` takes a process id and a signal number and touches no memory; the id is the id of a child
        // that this test started and has not waited for.
        let sent = unsafe { libc::kill(pid, libc::SIGTERM) };
        assert_eq!(sent, 0, "the SIGTERM to the worker");
        finish(worker, folder, STOP_BOUND)
    }
}

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        if let Some(mut worker) = self.0.take() {
            let _killed = worker.kill();
            let _ended = worker.wait();
        }
    }
}

/// The worker of `cli::run` starts its child processes as the same binary with `--perennial-child <fd> <pid>`; `run`
/// serves them, so a shared task and an isolated task end completed within `TASK_END_BOUND`.
#[tokio::test]
async fn a_worker_of_the_command_runs_a_shared_and_an_isolated_task_in_its_child_processes() {
    let database = ScratchDatabase::create("cli_tasks")
        .await
        .expect("the scratch database");
    let folder = OutputFolder::new("tasks");
    let worker = WorkerProcess(Some(spawn(
        &folder,
        database.url(),
        SHARED_AND_ISOLATED,
        &["worker"],
    )));
    let app = producer(
        command_line::definitions(WorkerChoice::SharedAndIsolated),
        database.url(),
    )
    .expect("the producer");
    let _worker_id = live_worker_id(&app, worker.pid()).await;
    let shared = match sent(&app, Ping::call).await {
        SendOutcome::Sent(accepted) => accepted.run,
        other => panic!("send cli_e2e_ping: {other:?}"),
    };
    let isolated = match sent(&app, IsolatedPing::call).await {
        SendOutcome::Sent(accepted) => accepted.run,
        other => panic!("send cli_e2e_isolated_ping: {other:?}"),
    };
    let (shared_end, isolated_end) = tokio::join!(
        app.wait(&shared, TASK_END_BOUND),
        app.wait(&isolated, TASK_END_BOUND),
    );
    app.close().await;
    let ran = worker.stop_with_sigterm(&folder);
    assert!(
        matches!(shared_end, Ok(WaitAnswer::Completed(()))),
        "the shared task: {shared_end:?}; worker: {}",
        ran.stderr
    );
    assert!(
        matches!(isolated_end, Ok(WaitAnswer::Completed(()))),
        "the isolated task: {isolated_end:?}; worker: {}",
        ran.stderr
    );
    assert!(
        !ran.stderr.contains("unknown command"),
        "a child process read the command line: {}",
        ran.stderr
    );
    assert_eq!(ran.status, 0, "{}", ran.stderr);
    assert!(
        ran.stdout.starts_with("worker stopped (STOP_SIGNAL) at "),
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
