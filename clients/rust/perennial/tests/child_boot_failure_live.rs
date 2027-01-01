//! Live worker tests of a child whose program ends before it serves: a real worker process with its child processes on
//! real PostgreSQL. The worker names the cause of each failed boot in its log and in its refusal.
//!
//! The test program is also the worker and its children: it does what `PERENNIAL_CHILD_BOOT_LIVE_PROGRAM` names when that
//! variable is set.

use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, Execution, InvalidConfig, NoError,
    Reason, Retry, SendOutcome, SharedAsyncProcesses, SharedProcessSpec, Task, TaskRunRef,
    TaskSpec, WaitAnswer, Worker, WorkerExitCode,
};
use perennial_test_support::checks::Checks;
use perennial_test_support::database::TestDatabase;
use perennial_test_support::process::{StopEnd, TestProcess};

/// The program of the worker process and of its children. Not set: this process runs the tests.
const PROGRAM_VARIABLE: &str = "PERENNIAL_CHILD_BOOT_LIVE_PROGRAM";
/// The database of the worker process and of its children.
const URL_VARIABLE: &str = "PERENNIAL_CHILD_BOOT_LIVE_URL";
/// The bound of each wait of a test.
const WAIT: Duration = Duration::from_secs(60);
/// The failed boots after which a worker with one child process stops (`CHILD_BOOT_ATTEMPTS` of the core).
const BOOT_ATTEMPTS: usize = 3;
/// The log line of each failed boot.
const FAILED_BOOT: &str = "Child boot attempt";
const PANIC_TEXT: &str = "planned in the program of a child";
/// The password in the URL that `create` refuses.
const PASSWORD: &str = "planned_secret";

struct Answer;

#[perennial::task]
impl Task for Answer {
    const NAME: &'static str = "child_boot_live_answer";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("answer to {input}"))
    }
}

/// A task that only the program of a child serves.
struct TaskOfAnotherApp;

#[perennial::task]
impl Task for TaskOfAnotherApp {
    const NAME: &'static str = "child_boot_live_other";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// What the program of the worker does before it serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Program {
    /// In a child, `main` returns after its `create`.
    ChildReturns,
    /// In a child, the program calls `std::process::exit` after its `create`.
    ChildExits,
    /// In a child, the program panics after its `create`.
    ChildPanics,
    /// In a child, a signal ends the process after its `create` (`std::process::abort`): no exit handler runs.
    ChildAborts,
    /// In a child, `create` refuses the settings, and the program panics with the refusal.
    ChildSettingsRefused,
    /// In a child, the program serves other definitions, as a program that serves two apps does.
    ChildServesAnotherApp,
    /// In each process, the worker name, the pool size and the seats hold the process id.
    SettingsHoldTheProcessId,
    /// In each process, a first client is dropped before the second one serves.
    DropsAClient,
    /// In each process, a first `create` is refused before the second one passes.
    CreatesAgain,
    /// In each process, `cli::create_and_run` refuses the settings.
    CommandRefusesTheSettings,
    /// In each process, the program serves on its one thread.
    ServesOnOneThread,
    /// As [`Program::ServesOnOneThread`], and the log of the program panics at the first error of the child host.
    LogPanicsInTheHost,
}

impl Program {
    const ALL: [Program; 12] = [
        Program::ChildReturns,
        Program::ChildExits,
        Program::ChildPanics,
        Program::ChildAborts,
        Program::ChildSettingsRefused,
        Program::ChildServesAnotherApp,
        Program::SettingsHoldTheProcessId,
        Program::DropsAClient,
        Program::CreatesAgain,
        Program::CommandRefusesTheSettings,
        Program::ServesOnOneThread,
        Program::LogPanicsInTheHost,
    ];

    /// The value of [`PROGRAM_VARIABLE`].
    fn name(self) -> &'static str {
        match self {
            Program::ChildReturns => "child_returns",
            Program::ChildExits => "child_exits",
            Program::ChildPanics => "child_panics",
            Program::ChildAborts => "child_aborts",
            Program::ChildSettingsRefused => "child_settings_refused",
            Program::ChildServesAnotherApp => "child_serves_another_app",
            Program::SettingsHoldTheProcessId => "settings_hold_the_process_id",
            Program::DropsAClient => "drops_a_client",
            Program::CreatesAgain => "creates_again",
            Program::CommandRefusesTheSettings => "command_refuses_the_settings",
            Program::ServesOnOneThread => "serves_on_one_thread",
            Program::LogPanicsInTheHost => "log_panics_in_the_host",
        }
    }

    fn named(name: &str) -> Program {
        Program::ALL
            .into_iter()
            .find(|program| program.name() == name)
            .unwrap_or_else(|| panic!("{PROGRAM_VARIABLE}={name:?} names no program"))
    }
}

/// The name of the worker of [`create`].
const WORKER_NAME: &str = "child_boot_live";

fn create(url: &str) -> Result<Client, InvalidConfig> {
    let worker = worker_with(WORKER_NAME, 2);
    let config = Config::new(Database::new(url)).worker(worker);
    Client::create(Definitions::new().task::<Answer>(), config)
}

fn worker_with(name: &str, seats_per_process: u32) -> Worker {
    Worker::new(name).shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process,
        max_drain_time: Duration::from_secs(5),
    }))
}

/// The app of [`create`] with settings that each process makes again.
fn create_from_process_id(url: &str) -> Result<Client, InvalidConfig> {
    let process_id = std::process::id();
    let worker = worker_with(&format!("host-{process_id}"), 2 + process_id % 3);
    let database = Database::new(url).pool_size(5 + process_id % 3);
    Client::create(
        Definitions::new().task::<Answer>(),
        Config::new(database).worker(worker),
    )
}

fn create_another_app(url: &str) -> Result<Client, InvalidConfig> {
    Client::create(
        Definitions::new().task::<TaskOfAnotherApp>(),
        Config::new(Database::new(url)).worker(worker_with(WORKER_NAME, 2)),
    )
}

fn created(url: &str) -> Client {
    create(url).expect("the settings are valid")
}

/// The refusal of a URL that holds a password and whose scheme Perennial does not read.
fn refused() -> InvalidConfig {
    create(&format!("mysql://user:{PASSWORD}@db.example/app")).expect_err("the scheme is refused")
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a tokio runtime")
}

fn main() -> ExitCode {
    match std::env::var(PROGRAM_VARIABLE) {
        Ok(name) => {
            let url = std::env::var(URL_VARIABLE).expect("the database of the worker");
            run_program(Program::named(&name), &url)
        }
        Err(_no_worker) => {
            run_tests();
            ExitCode::SUCCESS
        }
    }
}

/// The program of the worker process and of its children.
fn run_program(program: Program, url: &str) -> ExitCode {
    let in_child = std::env::args().any(|argument| argument == "--perennial-child");
    match (program, in_child) {
        (Program::ChildReturns, true) => {
            let _client = created(url);
            return ExitCode::from(7);
        }
        (Program::ChildExits, true) => {
            let _client = created(url);
            std::process::exit(9)
        }
        (Program::ChildPanics, true) => {
            let _client = created(url);
            panic!("{PANIC_TEXT}")
        }
        (Program::ChildAborts, true) => {
            let _client = created(url);
            std::process::abort()
        }
        (Program::ChildSettingsRefused, true) => panic!("the program of the child: {}", refused()),
        (Program::ChildServesAnotherApp, true) => {
            let another = create_another_app(url).expect("the settings are valid");
            return serve(&another);
        }
        (Program::SettingsHoldTheProcessId, _) => {
            let client = create_from_process_id(url).expect("the settings are valid");
            return serve(&client);
        }
        (Program::CommandRefusesTheSettings, _) => {
            let refused = Config::new(Database::new("mysql://db.example/app"));
            return perennial::cli::create_and_run(Definitions::new().task::<Answer>(), refused);
        }
        (Program::ServesOnOneThread, _) => return serve_on_one_thread(url),
        (Program::LogPanicsInTheHost, _) => {
            tracing::subscriber::set_global_default(PanicsInTheHost(AtomicBool::new(false)))
                .expect("the one log of the program");
            return serve_on_one_thread(url);
        }
        (Program::DropsAClient, _) => drop(created(url)),
        (Program::CreatesAgain, _) => {
            let _refused = refused();
        }
        (
            Program::ChildReturns
            | Program::ChildExits
            | Program::ChildPanics
            | Program::ChildAborts
            | Program::ChildSettingsRefused
            | Program::ChildServesAnotherApp,
            false,
        ) => {}
    }
    serve(&created(url))
}

/// Serves until the worker stops. A worker that is refused writes the refusal in one line.
fn serve(client: &Client) -> ExitCode {
    match runtime().block_on(client.serve()) {
        Ok(_stopped) => ExitCode::SUCCESS,
        Err(reason) => {
            let detail = reason.detail().unwrap_or("no detail");
            eprintln!("worker refused ({}): {detail}", reason.code());
            ExitCode::from(WorkerExitCode::of_serve_reason(&reason).number())
        }
    }
}

fn run_tests() {
    let panicked = format!(
        "the app or a task module could not be imported: ProgramEnded: the program ended before it served; its last panic: {PANIC_TEXT} (at "
    );
    let names_the_cause = [
        (
            "the_worker_names_the_end_of_a_child_whose_main_returns_before_it_serves",
            Program::ChildReturns,
            "the app or a task module could not be imported: ProgramEnded: the program ended before it served: ",
        ),
        (
            "the_worker_names_the_end_of_a_child_that_exits_before_it_serves",
            Program::ChildExits,
            "the app or a task module could not be imported: ProgramEnded: the program ended before it served: ",
        ),
        (
            "the_worker_names_the_panic_of_a_child_before_it_serves",
            Program::ChildPanics,
            panicked.as_str(),
        ),
        (
            "the_worker_names_the_refused_settings_of_a_child_and_no_password",
            Program::ChildSettingsRefused,
            "the app or a task module could not be imported: InvalidConfig: Client::create was refused (1 problem(s)): DATABASE_URL_MALFORMED [database]: ",
        ),
        (
            "the_worker_names_the_tasks_that_differ_in_a_child_that_serves_another_app",
            Program::ChildServesAnotherApp,
            "the program of the child serves another app than the worker: AnotherAppServed: this child has other definitions than its worker process: the task \"child_boot_live_answer\" is not in the child; the task \"child_boot_live_other\" is not in the worker process.",
        ),
    ];
    let serves = [
        (
            "a_program_whose_worker_name_and_counts_hold_the_process_id_has_no_failed_boot",
            Program::SettingsHoldTheProcessId,
        ),
        (
            "a_program_that_drops_a_client_before_another_one_serves_has_no_failed_boot",
            Program::DropsAClient,
        ),
        (
            "a_program_whose_first_create_is_refused_and_whose_second_one_serves_has_no_failed_boot",
            Program::CreatesAgain,
        ),
    ];
    let mut asked = Checks::of_command_line();
    for (name, program, cause) in names_the_cause {
        asked.run(name, || {
            runtime().block_on(the_worker_names_the_cause(program, cause))
        });
    }
    asked.run(
        "the_worker_names_the_signal_of_a_child_that_aborts_before_it_serves",
        || runtime().block_on(the_worker_names_the_signal_only()),
    );
    for (name, program) in serves {
        asked.run(name, || runtime().block_on(the_worker_serves(program)));
    }
    run_exit_code_tests(&mut asked);
    asked.finish();
}

/// The tests of the exit code of one child, with no worker and no database.
fn run_exit_code_tests(asked: &mut Checks) {
    asked.run(
        "a_child_whose_arguments_are_refused_ends_with_the_code_of_the_core_for_them",
        refused_child_arguments_end_with_the_code_of_the_core,
    );
    asked.run(
        "a_child_whose_host_thread_is_refused_ends_with_boot_failed",
        || {
            child_ends_with(
                Program::ServesOnOneThread,
                &[("RUST_MIN_STACK", STACK_THAT_NO_SYSTEM_GIVES)],
                75,
            )
        },
    );
    asked.run(
        "a_child_whose_host_panics_before_any_body_ends_with_the_code_of_such_a_defect",
        || child_ends_with(Program::LogPanicsInTheHost, &[], 86),
    );
}

/// 64 TiB: the system refuses a thread with such a stack. The standard library reads it from `RUST_MIN_STACK`.
const STACK_THAT_NO_SYSTEM_GIVES: &str = "70368744177664";

/// A descriptor number that the child does not have open: its host writes one error, and then ends.
const SOCKET_THAT_IS_NOT_OPEN: &str = "987";

/// A log that panics at the first event that the thread of the child host gives it.
struct PanicsInTheHost(AtomicBool);

impl tracing::Subscriber for PanicsInTheHost {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    fn event(&self, _event: &tracing::Event<'_>) {
        let in_the_host = std::thread::current().name() == Some("perennial-child-host");
        if in_the_host && !self.0.swap(true, Ordering::SeqCst) {
            panic!("{PANIC_TEXT}");
        }
    }
    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

fn serve_on_one_thread(url: &str) -> ExitCode {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime");
    match runtime.block_on(created(url).serve()) {
        Ok(_stopped) => ExitCode::SUCCESS,
        Err(reason) => panic!("the program is no child: {}", reason.code()),
    }
}

/// `program`, started as a child of this process, ends with `code`. It needs no database.
fn child_ends_with(
    program: Program,
    environment: &[(&str, &str)],
    code: i32,
) -> Result<(), String> {
    let binary = std::env::current_exe().expect("the path of the test program");
    let ended = std::process::Command::new(&binary)
        .args([
            "--perennial-child",
            SOCKET_THAT_IS_NOT_OPEN,
            &std::process::id().to_string(),
        ])
        .env(PROGRAM_VARIABLE, program.name())
        .env(URL_VARIABLE, "postgresql://nobody@127.0.0.1:1/none")
        .envs(environment.iter().copied())
        .output()
        .map_err(|error| format!("the program does not start: {error}"))?;
    match ended.status.code() == Some(code) {
        true => Ok(()),
        false => Err(format!(
            "{program:?}: {}\n{}",
            ended.status,
            String::from_utf8_lossy(&ended.stderr)
        )),
    }
}

/// The exit code 73 is `BAD_ARGUMENTS` of the child protocol. The program ends in its `create`, so it needs no database.
fn refused_child_arguments_end_with_the_code_of_the_core() -> Result<(), String> {
    let binary = std::env::current_exe().expect("the path of the test program");
    for program in [Program::ChildReturns, Program::CommandRefusesTheSettings] {
        for arguments in [
            &["--perennial-child"][..],
            &["--perennial-child", "3"],
            &["--perennial-child", "3", "no-pid"],
        ] {
            let ended = std::process::Command::new(&binary)
                .args(arguments)
                .env(PROGRAM_VARIABLE, program.name())
                .env(URL_VARIABLE, "postgresql://nobody@127.0.0.1:1/none")
                .output()
                .map_err(|error| format!("the program does not start: {error}"))?;
            let lines = String::from_utf8_lossy(&ended.stderr);
            if ended.status.code() != Some(73)
                || !lines.contains("the child arguments are refused: ")
            {
                return Err(format!(
                    "{program:?} {arguments:?}: {}\n{lines}",
                    ended.status
                ));
            }
        }
    }
    Ok(())
}

/// The worker process of `program` on `database`; it ends with the value.
fn worker_of(program: Program, database: &TestDatabase) -> TestProcess {
    let binary = std::env::current_exe().expect("the path of the test program");
    let no_arguments: [&str; 0] = [];
    let environment = [
        (PROGRAM_VARIABLE, program.name()),
        (URL_VARIABLE, database.url()),
    ];
    TestProcess::spawn(program.name(), &binary, no_arguments, &environment)
}

/// Each failed boot and the refusal of the worker name `named`. No line of the worker and of its children holds the
/// password of a refused URL.
async fn the_worker_names_the_cause(program: Program, named: &str) -> Result<(), String> {
    let database = TestDatabase::create().await;
    let mut worker = worker_of(program, &database);
    let Some(status) = worker.wait_exit_with_output(WAIT).await else {
        return Err(format!("no end within {WAIT:?}\n{}", worker.report()));
    };
    let lines = worker.logs();
    let boots: Vec<bool> = lines
        .iter()
        .filter(|line| line.contains(FAILED_BOOT))
        .map(|line| line.contains(named))
        .collect();
    let refusal_is_named = lines.iter().any(|line| {
        line.starts_with("worker refused (CHILD_BOOT_ATTEMPTS_EXHAUSTED): ") && line.contains(named)
    });
    let code = i32::from(WorkerExitCode::DeploymentProblemMayClear.number());
    // guarantee: X13
    let holds = boots == [true; BOOT_ATTEMPTS]
        && refusal_is_named
        && status.code() == Some(code)
        && !worker.logs_contain(PASSWORD);
    match holds {
        true => Ok(()),
        false => Err(format!(
            "the boots that name the cause: {boots:?}, the refusal does: {refusal_is_named}, the end: {status}\n{}",
            worker.report()
        )),
    }
}

/// A child that a signal ended told the worker nothing: each failed boot names the signal, and none names an end of the
/// program.
async fn the_worker_names_the_signal_only() -> Result<(), String> {
    let database = TestDatabase::create().await;
    let mut worker = worker_of(Program::ChildAborts, &database);
    let Some(_status) = worker.wait_exit_with_output(WAIT).await else {
        return Err(format!("no end within {WAIT:?}\n{}", worker.report()));
    };
    let lines = worker.logs();
    let boots: Vec<bool> = lines
        .iter()
        .filter(|line| line.contains(FAILED_BOOT))
        .map(|line| line.contains("signal") && !line.contains("ProgramEnded"))
        .collect();
    match boots == [true; BOOT_ATTEMPTS] {
        true => Ok(()),
        false => Err(format!(
            "the boots that name the signal only: {boots:?}\n{}",
            worker.report()
        )),
    }
}

/// Sends a run. The worker installs the schema and registers the task when it starts, so a refused send is made again
/// until then.
async fn sent(client: &Client) -> Result<TaskRunRef<String, String, NoError>, String> {
    let started = Instant::now();
    let mut last = "no send was made".to_owned();
    while started.elapsed() < WAIT {
        match client.send(Answer::call("a send".to_owned())).await {
            SendOutcome::Sent(sent) => return Ok(sent.run),
            SendOutcome::NotSent(refused) => last = format!("{refused:?}"),
            SendOutcome::MaybeSent(maybe) => return Err(format!("a lost reply: {maybe:?}")),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(format!("the send was refused for {WAIT:?}: {last}"))
}

/// The worker runs a task and stops. No child of it reported a failed boot, at its start or at its end.
async fn the_worker_serves(program: Program) -> Result<(), String> {
    let database = TestDatabase::create().await;
    let client = created(database.url());
    let mut worker = worker_of(program, &database);
    let run = match sent(&client).await {
        Ok(run) => run,
        Err(cause) => return Err(format!("{cause}\n{}", worker.report())),
    };
    let ended = client.wait(&run, WAIT).await;
    client.close().await;
    let stopped = worker.stop().await;
    let output_read = worker.wait_exit_with_output(WAIT).await.is_some();
    let reported = worker.log_count(FAILED_BOOT) + worker.log_count("boot_failed");
    match (&ended, &stopped, output_read, reported) {
        (Ok(WaitAnswer::Completed(answer)), StopEnd::Exited(status), true, 0)
            if answer == "answer to a send" && status.success() =>
        {
            Ok(())
        }
        (ended, stopped, output_read, reported) => Err(format!(
            "the run: {ended:?}, the stop: {stopped:?}, all output read: {output_read}, reported boots: {reported}\n{}",
            worker.report()
        )),
    }
}
