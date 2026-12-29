//! The Rust side of the cross-language boundary tests.
//!
//! Commands (the database URL comes from `PERENNIAL_XLANG_DATABASE_URL`):
//! - `worker`: serve the worker and scheduler until a stop signal. A refusal exits 3 and prints
//!   `REFUSAL <code> <detail>`.
//! - `send`: send `xlang_task` and print `RUN_ID <id>`.
//! - `start`: start `xlang_workflow` and print `RUN_ID <id>`.
//! - `read <task run id>`: call `app.state` and `app.wait` on the run and print `STATE ...` and
//!   `WAIT ...` with the refusal code when the call is refused.

use std::process::ExitCode;
use std::time::Duration;

use chrono_tz::Tz;
use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, NoError, Reason, Retention, Retry, RunStop, Schedule,
    SchedulePattern, ScheduleSet, Scheduler, SendOutcome, SharedAsyncProcesses, SharedProcessSpec,
    StartOutcome, Task, TaskRunId, TaskSpec, WaitAnswer, WaitError, Worker, WorkflowContext,
    WorkflowPolicy,
};

const DATABASE_URL_ENV: &str = "PERENNIAL_XLANG_DATABASE_URL";

struct XlangTask;

#[perennial::task]
impl Task for XlangTask {
    const NAME: &'static str = "xlang_task";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .retry(Retry::none())
            .retention(Retention::days(1))
    }

    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

struct XlangWorkflow;

#[perennial::workflow]
impl DurableFunction for XlangWorkflow {
    const NAME: &'static str = "xlang_workflow";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(300))
            .retention(Retention::days(1))
    }

    async fn run(_ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        Ok(input)
    }
}

fn definitions() -> Definitions {
    let schedule = Schedule::new(
        "xlang_schedule",
        XlangTask::call(10),
        SchedulePattern::interval(Duration::from_secs(3600)),
        Tz::UTC,
        1,
    );

    Definitions::new()
        .task::<XlangTask>()
        .durable_function::<XlangWorkflow>()
        .schedules(ScheduleSet::new("test").schedule(schedule))
}

fn database_url() -> Result<String, String> {
    std::env::var(DATABASE_URL_ENV)
        .ok()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("{DATABASE_URL_ENV} is not set"))
}

fn worker_client(url: &str) -> Result<Client, String> {
    let worker = Worker::new("xlang-worker")
        .shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
            count: 1,
            seats_per_process: 1,
            max_drain_time: Duration::from_secs(5),
        }))
        .workflows(WorkflowPolicy::new(3))
        .shutdown_wait_limit(Duration::from_secs(10));
    let config = Config::new(Database::new(url).pool_size(5))
        .worker(worker)
        .scheduler(Scheduler::new().check_interval(Duration::from_secs(1)));
    Client::create(definitions(), config).map_err(|error| error.to_string())
}

fn sender_client(url: &str) -> Result<Client, String> {
    let config = Config::new(Database::new(url).pool_size(5));
    Client::create(definitions(), config).map_err(|error| error.to_string())
}

fn runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("the tokio runtime did not start: {error}"))
}

fn reason_text<R: Reason>(reason: &R) -> String {
    let code = Reason::code(reason);
    match Reason::detail(reason) {
        Some(detail) => format!("{code} {detail}"),
        None => code.to_string(),
    }
}

fn print_refusal<R: Reason>(reason: &R) -> ExitCode {
    println!("REFUSAL {}", reason_text(reason));
    ExitCode::from(3)
}

async fn worker(url: &str) -> ExitCode {
    let Ok(client) = worker_client(url) else {
        return ExitCode::from(2);
    };
    match client.serve().await {
        Ok(_stopped) => {
            println!("SERVE_OK");
            ExitCode::SUCCESS
        }
        Err(reason) => {
            let code = print_refusal(&reason);
            client.close().await;
            code
        }
    }
}

async fn send(url: &str) -> ExitCode {
    let Ok(client) = sender_client(url) else {
        return ExitCode::from(2);
    };
    let code = match client.send(XlangTask::call(10)).await {
        SendOutcome::Sent(sent) => {
            println!("RUN_ID {}", sent.run.id());
            ExitCode::SUCCESS
        }
        SendOutcome::NotSent(reason) => print_refusal(&reason),
        SendOutcome::MaybeSent(_) => {
            eprintln!("send may have happened");
            ExitCode::from(3)
        }
    };
    client.close().await;
    code
}

async fn start(url: &str) -> ExitCode {
    let Ok(client) = sender_client(url) else {
        return ExitCode::from(2);
    };
    let code = match client.start(XlangWorkflow::call(10)).await {
        StartOutcome::Started(started) => {
            println!("RUN_ID {}", started.run.id());
            ExitCode::SUCCESS
        }
        StartOutcome::NotStarted(reason) => print_refusal(&reason),
        StartOutcome::MaybeStarted(_) => {
            eprintln!("start may have happened");
            ExitCode::from(3)
        }
    };
    client.close().await;
    code
}

async fn read(url: &str, run_text: &str) -> ExitCode {
    let Ok(id) = run_text.parse::<TaskRunId>() else {
        eprintln!("run id refused: {run_text}");
        return ExitCode::from(2);
    };
    let Ok(client) = sender_client(url) else {
        return ExitCode::from(2);
    };
    let run = XlangTask::ref_of(id);
    match client.state(&run).await {
        Ok(_state) => println!("STATE FOUND"),
        Err(reason) => println!("STATE {}", reason_text(&reason)),
    }
    match client.wait(&run, Duration::from_secs(1)).await {
        Ok(WaitAnswer::Completed(_)) => println!("WAIT OK_COMPLETED"),
        Ok(WaitAnswer::StillOpen(_)) => println!("WAIT OK_STILL_OPEN"),
        Err(WaitError::NotRead(reason)) => {
            println!("WAIT {}", reason_text(&reason));
        }
        Err(WaitError::Failed(_)) => println!("WAIT OK_FAILED"),
        Err(WaitError::NotCompleted(not_completed)) => {
            println!("WAIT OK_NOT_COMPLETED {}", not_completed.reason);
        }
    }
    client.close().await;
    ExitCode::SUCCESS
}

fn main() -> ExitCode {
    let url = match database_url() {
        Ok(url) => url,
        Err(cause) => {
            eprintln!("perennial-xlang: {cause}");
            return ExitCode::from(2);
        }
    };
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let child = arguments
        .iter()
        .any(|argument| argument == "--perennial-child");
    let command = match arguments.first().map(String::as_str) {
        Some(command) => command.to_owned(),
        None => String::new(),
    };
    let runtime = match runtime() {
        Ok(runtime) => runtime,
        Err(cause) => {
            eprintln!("perennial-xlang: {cause}");
            return ExitCode::from(2);
        }
    };
    if child || command == "worker" {
        return runtime.block_on(worker(&url));
    }
    match command.as_str() {
        "send" => runtime.block_on(send(&url)),
        "start" => runtime.block_on(start(&url)),
        "read" if arguments.len() == 2 => runtime.block_on(read(&url, &arguments[1])),
        _ => {
            eprintln!("usage: perennial-xlang worker|send|start|read <id>");
            ExitCode::from(2)
        }
    }
}
