//! The parity of a test runtime and a live worker: each program of one table runs
//! on both, and the rows that it leaves must be equal.
//!
//! Both sides have one app ([`parity_app`]): the bodies are the same code, and the
//! live worker registers the definitions that the test runtime checked. The live
//! worker runs in this test process, and its children are real processes of the
//! core test child. A program and its event are the same on both sides, and time is
//! real time on both.
//!
//! A difference that is meant stands in [`MEANT_DIFFERENCES`]. Every other
//! difference fails the test, and so does a meant one that is gone.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod rows;

use std::path::{Path, PathBuf};
use std::time::Duration;

use uuid::Uuid;

use super::tests::idle;
use super::*;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::owed_notices::{drain_run, DrainRunEnd, RunDeadline};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::task_run_cancel::{cancel_task_run, CancelScope, TaskRunCancel};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandIssuer, WorkflowRunCommand, WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_worker::worker::from_manifest::parity_app;
use perennial_core_worker::worker::from_manifest::parity_app::{
    calls_input, task_input, Act, Call, QueuedTask, CALLS_FLOW, JOIN_GRAPH, SIGNAL,
};
use perennial_core_worker::worker::from_manifest::parity_worker::{
    registered_classes, send_task, start_run, ClassIds, LiveWorker,
};
use rows::{Fact, Rows};

/// The longest run of a program on one side, with its event.
const END_WAIT: Duration = Duration::from_secs(60);
/// The pause between two reads of a state that a program reaches.
const POLL: Duration = Duration::from_millis(20);

/// What runs.
enum Program {
    /// One task run of `task` with at most `attempts` attempts.
    Task {
        task: QueuedTask,
        act: Act,
        attempts: i16,
    },
    /// A durable function that makes these calls.
    Calls(Vec<Call>),
    /// A graph with a join, whose first task does this.
    Graph(Act),
}

/// What happens to the run of a program from outside.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Nothing,
    /// An operator cancels the task run while its body runs.
    CancelOfTheTaskRun,
    /// An operator cancels the workflow run while the body of its step runs.
    CancelOfTheWorkflowRun,
    /// The signal comes while the run waits for it.
    Signal,
    /// The signal comes, and the server refuses the end of the run each time, for
    /// a cause that stays.
    SignalAndRefusedEnds,
    /// The child process dies in the task body, or in each wake-up. On the live
    /// worker the body kills it. On the test runtime a crash point stands for it.
    DeathOfTheChildProcess,
}

/// One row of the table.
struct Case {
    name: String,
    program: Program,
    event: Event,
    /// How the run ends on the live worker. It shows that the program did what its
    /// name says.
    end: &'static str,
}

fn case(name: impl Into<String>, program: Program, event: Event, end: &'static str) -> Case {
    Case {
        name: name.into(),
        program,
        event,
        end,
    }
}

/// A task run of one attempt.
fn once(task: QueuedTask, act: Act) -> Program {
    Program::Task {
        task,
        act,
        attempts: 1,
    }
}

/// A task run of at most two attempts.
fn twice(task: QueuedTask, act: Act) -> Program {
    Program::Task {
        task,
        act,
        attempts: 2,
    }
}

const TELLS_ITS_PLACE: &str = "a body asks where it runs";
const DIES_IN_ITS_BODY: &str = "the child process dies in the body of a task";
const DIES_IN_EACH_WAKE_UP: &str = "the child process dies in each wake-up";

/// A difference between the two sides that is meant.
struct MeantDifference {
    shown_by: ShownBy,
    reason: &'static str,
}

/// What shows a meant difference.
enum ShownBy {
    /// These facts of this case differ.
    Rows {
        case: &'static str,
        facts: &'static [Fact],
    },
    /// No case, for this cause.
    NoCase(&'static str),
}

/// Every difference that is meant.
const MEANT_DIFFERENCES: [MeantDifference; 6] = [
    MeantDifference {
        shown_by: ShownBy::Rows {
            case: TELLS_ITS_PLACE,
            facts: &[Fact::Bodies],
        },
        reason: "a test run names itself, so that a body and its test can tell it from a claim of \
                 a worker",
    },
    MeantDifference {
        shown_by: ShownBy::NoCase("the body of the case makes no effect after its child dies"),
        reason: "the child of the runtime dies after its body ran to its end, and a child process \
                 of a worker dies in the middle of its body",
    },
    MeantDifference {
        shown_by: ShownBy::Rows {
            case: DIES_IN_EACH_WAKE_UP,
            facts: &[Fact::End, Fact::WorkflowRuns, Fact::WakeUps, Fact::Events],
        },
        reason:
            "a crash point in a wake-up is the loss of the worker of the runtime, which blames \
                 no wake-up, so no crash limit counts it",
    },
    MeantDifference {
        shown_by: ShownBy::NoCase("the runtime waits 60 seconds for it"),
        reason: "a wake-up of the runtime runs in the step of the test, so its time limit is an \
                 error of the step and not an end of the wake-up",
    },
    MeantDifference {
        shown_by: ShownBy::NoCase("the row of the attempt is equal"),
        reason: "the child of the runtime is no process, so a body that holds its thread runs on \
                 after its attempt ended",
    },
    MeantDifference {
        shown_by: ShownBy::NoCase("the core test child has no client of its app"),
        reason: "a body of the runtime can call the client of its app, which a child process of a \
                 worker refuses, because the test and its bodies are one process",
    },
];

/// The reason of the meant difference of `fact` in the case `name`, when there is
/// one.
fn meant(name: &str, fact: Fact) -> Option<&'static str> {
    MEANT_DIFFERENCES
        .iter()
        .find(|difference| match &difference.shown_by {
            ShownBy::Rows { case, facts } => *case == name && facts.contains(&fact),
            ShownBy::NoCase(_) => false,
        })
        .map(|difference| difference.reason)
}

const ISOLATED: ExecutionMode = ExecutionMode::Isolated;
const SHARED_ASYNC: ExecutionMode = ExecutionMode::SharedAsync;
const SHARED_THREAD: ExecutionMode = ExecutionMode::SharedThread;

/// The table.
fn cases() -> Vec<Case> {
    let mut cases = vec![case(
        DIES_IN_ITS_BODY,
        once(QueuedTask::on(ISOLATED), Act::KillItsProcess),
        Event::DeathOfTheChildProcess,
        "FAILED ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
    )];
    for seat in [ISOLATED, SHARED_ASYNC, SHARED_THREAD] {
        cases.extend(bodies_that_end(seat));
    }
    for seat in [ISOLATED, SHARED_ASYNC] {
        cases.extend(bodies_with_a_grace(seat));
    }
    cases.extend(bodies_that_hold_their_thread());
    cases.extend(durable_functions());
    cases.extend(graphs());
    cases
}

/// The bodies that end by themselves or at a cancel, on `seat`.
fn bodies_that_end(seat: ExecutionMode) -> Vec<Case> {
    let task = QueuedTask::on(seat);
    let on = |what: &str| format!("{what}, on a {seat:?} seat");
    vec![
        case(
            on("a body returns"),
            once(task, Act::Return),
            Event::Nothing,
            "COMPLETED",
        ),
        case(
            on("a body fails with its own code"),
            once(task, Act::FailWithOwnCode),
            Event::Nothing,
            "FAILED PARITY_FAILED",
        ),
        case(
            on("a body panics"),
            once(task, Act::Panic),
            Event::Nothing,
            "FAILED UNHANDLED_EXCEPTION",
        ),
        case(
            on("a body fails and is retried"),
            twice(task, Act::FailOnce),
            Event::Nothing,
            "COMPLETED",
        ),
        case(
            on("a body fails and has no attempt left"),
            once(task, Act::FailOnce),
            Event::Nothing,
            "FAILED PARITY_AGAIN",
        ),
        case(
            on("a body stops at the cancel of its run"),
            once(task, Act::WaitForItsStop),
            Event::CancelOfTheTaskRun,
            "CANCELLED TASK_CANCELLED",
        ),
    ]
}

/// The bodies that meet a timeout, a cancel grace, or the grace of the work that
/// they left, on `seat`.
fn bodies_with_a_grace(seat: ExecutionMode) -> Vec<Case> {
    let task = QueuedTask::on(seat);
    let short = QueuedTask::for_a_second_on(seat);
    let on = |what: &str| format!("{what}, on a {seat:?} seat");
    vec![
        case(
            on("a body that waits for its stop is over its timeout"),
            once(short, Act::WaitForItsStop),
            Event::Nothing,
            "FAILED TASK_TIMEOUT",
        ),
        case(
            on("a body is over its timeout and is retried"),
            twice(short, Act::WaitForItsStopOnce),
            Event::Nothing,
            "COMPLETED",
        ),
        case(
            on("a body does not stop at the cancel of its run"),
            once(task, Act::HoldItsThread),
            Event::CancelOfTheTaskRun,
            "CANCELLED TASK_CANCELLED",
        ),
        case(
            on("a body leaves work that ends"),
            once(task, Act::LeaveWork),
            Event::Nothing,
            "COMPLETED",
        ),
        case(
            on("a body leaves work that does not end"),
            once(task, Act::LeaveEndlessWork),
            Event::Nothing,
            "COMPLETED",
        ),
    ]
}

/// The bodies that hold their thread past a limit of their seat, and the body that
/// asks where it runs.
fn bodies_that_hold_their_thread() -> Vec<Case> {
    vec![
        case(
            "an isolated body holds its thread over its timeout",
            once(QueuedTask::for_a_second_on(ISOLATED), Act::HoldItsThread),
            Event::Nothing,
            "FAILED TASK_TIMEOUT",
        ),
        case(
            "a shared async body holds its thread over its timeout",
            once(
                QueuedTask::for_a_second_on(SHARED_ASYNC),
                Act::HoldItsThread,
            ),
            Event::Nothing,
            "FAILED TASK_STUCK",
        ),
        case(
            "a shared thread body holds its thread over its timeout",
            once(
                QueuedTask::for_a_second_on(SHARED_THREAD),
                Act::HoldItsThread,
            ),
            Event::Nothing,
            "FAILED TASK_STUCK",
        ),
        case(
            "a shared async body holds the thread of its loop",
            once(QueuedTask::on(SHARED_ASYNC), Act::HoldItsThread),
            Event::Nothing,
            "FAILED TASK_BLOCKED_EVENT_LOOP",
        ),
        case(
            TELLS_ITS_PLACE,
            once(QueuedTask::on(SHARED_ASYNC), Act::TellItsPlace),
            Event::Nothing,
            "COMPLETED",
        ),
    ]
}

fn durable_functions() -> Vec<Case> {
    vec![
        case(
            "a durable function makes each kind of call",
            Program::Calls(vec![
                Call::QueuedStep(Act::Return),
                Call::InlineStep(Act::Return),
                Call::DatabaseStep,
                Call::Child,
                Call::Sleep,
                Call::WaitForTheSignal,
            ]),
            Event::Signal,
            "COMPLETED",
        ),
        case(
            "the steps of a durable function are retried",
            Program::Calls(vec![
                Call::QueuedStep(Act::FailOnce),
                Call::InlineStep(Act::FailOnce),
            ]),
            Event::Nothing,
            "COMPLETED",
        ),
        case(
            "a durable function fails after its steps failed",
            Program::Calls(vec![
                Call::QueuedStep(Act::FailWithOwnCode),
                Call::InlineStep(Act::Panic),
                Call::FailWithOwnCode,
            ]),
            Event::Nothing,
            "FAILED",
        ),
        case(
            "a durable function raises",
            Program::Calls(vec![Call::QueuedStep(Act::Return), Call::Panic]),
            Event::Nothing,
            "QUARANTINED WORKFLOW_CODE_RAISED",
        ),
        case(
            "a workflow run is cancelled while the body of its step runs",
            Program::Calls(vec![Call::QueuedStep(Act::WaitForItsStop)]),
            Event::CancelOfTheWorkflowRun,
            "CANCELLED",
        ),
        case(
            "the server refuses the end of a workflow run each time",
            Program::Calls(vec![Call::WaitForTheSignal]),
            Event::SignalAndRefusedEnds,
            "QUARANTINED DATABASE_STATEMENT_REFUSED",
        ),
        case(
            DIES_IN_EACH_WAKE_UP,
            Program::Calls(vec![Call::KillItsProcess]),
            Event::DeathOfTheChildProcess,
            "QUARANTINED WAKE_UP_CRASH_LIMIT_REACHED",
        ),
    ]
}

fn graphs() -> Vec<Case> {
    vec![
        case(
            "a graph joins two tasks and runs a child",
            Program::Graph(Act::FailOnce),
            Event::Nothing,
            "COMPLETED",
        ),
        case(
            "the first task of a graph fails",
            Program::Graph(Act::FailWithOwnCode),
            Event::Nothing,
            "FAILED",
        ),
    ]
}

/// What runs the programs of a side.
enum Engine {
    TestRuntime(Box<TestRuntime>),
    LiveWorker(LiveWorker),
}

/// One side of the comparison, on a database of its own.
struct Side {
    name: &'static str,
    engine: Engine,
    database: TestDatabase,
    /// The pool of the test, which gives the same calls to both sides.
    pool: CorePool,
    classes: ClassIds,
    logs: TestDir,
}

impl Side {
    async fn with(name: &'static str, engine: Engine, database: TestDatabase) -> Self {
        Self {
            name,
            engine,
            pool: session_core_pool_for_test_url(database.url(), 2),
            classes: registered_classes(&database).await,
            database,
            logs: TestDir::new(),
        }
    }

    /// Both sides of one app: the live worker registers the definitions that the
    /// test runtime checked.
    async fn both() -> (Self, Self) {
        let database = TestDatabase::create_empty().await;
        let inputs = TestRuntimeInputs::new(
            ClientFamily::Rust,
            parity_app::definitions(),
            parity_app::code(),
        );
        let runtime = match TestRuntime::create(inputs, database.url()).await {
            Ok(runtime) => runtime,
            Err(refused) => panic!("the test runtime was refused: {refused}: {refused:?}"),
        };
        let definitions = AppDefinitions::clone(&runtime.definitions);
        let engine = Engine::TestRuntime(Box::new(runtime));
        let on_runtime = Self::with("the test runtime", engine, database).await;

        let database = TestDatabase::create_empty().await;
        let worker = LiveWorker::start(&database, definitions, DEFAULT_WAKE_UP_CRASH_LIMIT);
        let on_worker = Self::with("the live worker", Engine::LiveWorker(worker), database).await;
        (on_runtime, on_worker)
    }

    /// Runs the program of `case` for at most [`END_WAIT`], and reads the rows that
    /// it left. A run with no end is a row too, so the later cases run on.
    async fn rows_of(&self, case: &Case) -> Rows {
        let log = PathBuf::from(self.logs.file(&case.name));
        let run = self.start(&case.program, &log).await;
        // Boxed: the calls of the events are large futures.
        let whole_run = Box::pin(async {
            if case.event == Event::DeathOfTheChildProcess {
                self.crash_at_the_points_of(&case.program).await;
            }
            tokio::join!(self.run_until_ended(run), self.cause(case.event, run, &log))
        });
        let in_time = tokio::time::timeout(END_WAIT, whole_run).await.is_ok();
        let mut rows = rows::read(self.database.client(), run, &log).await;
        if !in_time {
            let no_end = format!("no end on {} in {END_WAIT:?}", self.name);
            let _what_it_was = rows.insert(Fact::End, vec![no_end]);
        }
        rows
    }

    async fn start(&self, program: &Program, log: &Path) -> Uuid {
        let run = match program {
            Program::Task {
                task,
                act,
                attempts,
            } => {
                let input = task_input(*act, log);
                send_task(&self.pool, self.classes, task.name(), &input, *attempts).await
            }
            Program::Calls(calls) => {
                let input = calls_input(calls, log);
                start_run(&self.pool, self.classes, CALLS_FLOW, &input).await
            }
            Program::Graph(first) => {
                let input = task_input(*first, log);
                start_run(&self.pool, self.classes, JOIN_GRAPH, &input).await
            }
        };
        self.send_the_owed_notices().await;
        run
    }

    /// Runs until `run` ended. The live worker runs by itself.
    async fn run_until_ended(&self, run: Uuid) {
        loop {
            match &self.engine {
                Engine::TestRuntime(runtime) => {
                    let _steps = idle(runtime).await;
                }
                Engine::LiveWorker(_) => {}
            }
            if rows::has_ended(self.database.client(), run).await {
                return;
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// Sends the notices that the writes of the test owe, as the pump of a client
    /// does.
    async fn send_the_owed_notices(&self) {
        let sent = drain_run(&self.pool, RunDeadline::EachDrain).await;
        assert!(matches!(sent, DrainRunEnd::Emptied { .. }), "{sent:?}");
    }

    async fn close(self) {
        self.pool.close();
        match self.engine {
            Engine::TestRuntime(runtime) => runtime.close().await.expect("close"),
            Engine::LiveWorker(worker) => worker.stop(&self.database).await,
        }
        self.database.drop().await;
    }
}

/// The events of the cases.
impl Side {
    /// Causes `event` for the run `run`, whose bodies write to `log`.
    async fn cause(&self, event: Event, run: Uuid, log: &Path) {
        match event {
            Event::Nothing | Event::DeathOfTheChildProcess => return,
            Event::CancelOfTheTaskRun => {
                a_body_began(log).await;
                self.cancel_the_task_run(run).await;
            }
            Event::CancelOfTheWorkflowRun => {
                a_body_began(log).await;
                self.cancel_the_workflow_run(run).await;
            }
            Event::Signal => {
                self.waits_for_the_signal(run).await;
                self.signal(run).await;
            }
            Event::SignalAndRefusedEnds => {
                self.waits_for_the_signal(run).await;
                self.refuse_each_end_of(run).await;
                self.signal(run).await;
            }
        }
        self.send_the_owed_notices().await;
    }

    /// On the test runtime: a crash in place of the task body of `program`, or in
    /// as many wake-ups as the crash limit. The bodies of the live worker kill
    /// their child themselves.
    async fn crash_at_the_points_of(&self, program: &Program) {
        let runtime = match &self.engine {
            Engine::TestRuntime(runtime) => runtime,
            Engine::LiveWorker(_) => return,
        };
        match program {
            Program::Task { .. } => runtime.crash_at(CrashPoint::ChildProcessDiesInBody),
            Program::Calls(_) | Program::Graph(_) => {
                for _wake_up in 0..DEFAULT_WAKE_UP_CRASH_LIMIT {
                    runtime.crash_at(CrashPoint::AfterWakeUpBeginCommit);
                    while runtime.crash_armed().is_some() {
                        // Boxed: the future of a step is large.
                        let ran = Box::pin(runtime.step()).await;
                        let _did_work = ran.expect("a step up to the crash");
                    }
                }
            }
        }
    }

    async fn cancel_the_task_run(&self, run: Uuid) {
        let cancel = TaskRunCancel {
            task_run_id: run,
            retention_class_id: Some(self.classes.task),
            scope: CancelScope::StopIfRunning,
            command_id: mint_workflow_id().expect("a command id"),
            operator_reason: "the test cancels it".to_owned(),
            issuer: CommandIssuer::Operator,
        };
        let _requested = cancel_task_run(&self.pool, StatementLog::Off, &cancel, None)
            .await
            .expect("the cancel is written");
    }

    async fn cancel_the_workflow_run(&self, run: Uuid) {
        let command = WorkflowRunCommand {
            target: self.workflow_run(run),
            command_id: mint_workflow_id().expect("a command id"),
            operator_reason: "the test cancels it".to_owned(),
            issuer: CommandIssuer::Operator,
            action: WorkflowRunCommandAction::Cancel {
                running_steps: EndingTaskPolicy::IncludeRunning,
            },
        };
        let _applied = run_workflow_run_command(&self.pool, StatementLog::Off, None, &command)
            .await
            .expect("the cancel is written");
    }

    async fn signal(&self, run: Uuid) {
        let request = SignalSendRequest {
            target: self.workflow_run(run),
            expected:
                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                    CALLS_FLOW.to_owned(),
                ),
            signal_name: SIGNAL.to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByRequestId,
            request_id: mint_workflow_id().expect("a request id"),
        };
        let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
        let _accepted = send_signal(&self.pool, StatementLog::Off, None, None, &prepared)
            .await
            .expect("the signal is sent");
    }

    fn workflow_run(&self, run: Uuid) -> WorkflowRunLocation {
        WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: self.classes.workflow,
        }
    }

    /// Returns once the run `run` has an open wait.
    async fn waits_for_the_signal(&self, run: Uuid) {
        loop {
            let waits: bool = self
                .database
                .client()
                .query_one(
                    "SELECT EXISTS (SELECT FROM perennial.perennial_workflow_run_open_waits \
                                    WHERE workflow_run_id = $1 AND kind = 13)",
                    &[&run],
                )
                .await
                .expect("read the open waits")
                .get(0);
            if waits {
                return;
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// Makes the server refuse each wake-up end that ends the run `run`.
    async fn refuse_each_end_of(&self, run: Uuid) {
        self.database
            .client()
            .batch_execute(&format!(
                "CREATE FUNCTION public.test_refuse_the_end() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN \
                     RAISE EXCEPTION 'the test refuses this end' USING ERRCODE = '23514'; \
                 END $$; \
                 CREATE TRIGGER test_refuse_the_end \
                     BEFORE INSERT ON perennial.perennial_workflow_run_wake_ups FOR EACH ROW \
                     WHEN (NEW.ended_how = 4 AND NEW.workflow_run_id = '{run}') \
                     EXECUTE FUNCTION public.test_refuse_the_end()"
            ))
            .await
            .expect("install the trigger that refuses the end");
    }
}

/// Returns once a task body wrote its line to `log`.
async fn a_body_began(log: &Path) {
    while rows::lines_of(log).is_empty() {
        tokio::time::sleep(POLL).await;
    }
}

/// What is wrong with the rows of `case`: each difference that is not meant, and
/// each meant one that is gone. Pure.
fn wrong_differences(case: &Case, on_runtime: &Rows, on_worker: &Rows) -> Vec<String> {
    let mut wrong = Vec::new();
    if on_worker[&Fact::End] != [case.end] {
        wrong.push(format!(
            "{}: the live worker ends the run {:?}, and the case says {:?}",
            case.name,
            on_worker[&Fact::End],
            case.end
        ));
    }
    for (fact, worker_rows) in on_worker {
        let runtime_rows = &on_runtime[fact];
        match (runtime_rows == worker_rows, meant(&case.name, *fact)) {
            (true, None) | (false, Some(_)) => {}
            (false, None) => wrong.push(format!(
                "{}: {fact:?}\n  on the test runtime: {runtime_rows:#?}\n  on the live worker: \
                 {worker_rows:#?}",
                case.name
            )),
            (true, Some(reason)) => wrong.push(format!(
                "{}: {fact:?} are equal, and the list of meant differences says: {reason}",
                case.name
            )),
        }
    }
    wrong
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_program_leaves_equal_rows_on_the_test_runtime_and_on_a_live_worker() {
    let (runtime, worker) = Side::both().await;
    let mut wrong = Vec::new();
    for case in cases() {
        let (on_runtime, on_worker) = tokio::join!(runtime.rows_of(&case), worker.rows_of(&case));
        wrong.extend(wrong_differences(&case, &on_runtime, &on_worker));
    }
    tokio::join!(runtime.close(), worker.close());
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Each meant difference of the list that names a case names one of the table.
#[test]
fn each_meant_difference_names_a_case_of_the_table() {
    let names: Vec<String> = cases().into_iter().map(|case| case.name).collect();
    for difference in &MEANT_DIFFERENCES {
        match &difference.shown_by {
            ShownBy::Rows { case, .. } => {
                assert!(names.iter().any(|name| name == case), "{case}");
            }
            ShownBy::NoCase(cause) => assert!(!cause.is_empty(), "{}", difference.reason),
        }
    }
}
