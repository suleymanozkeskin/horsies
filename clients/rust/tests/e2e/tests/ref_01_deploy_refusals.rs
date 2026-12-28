//! Scenario REF-01 deployment refusals: calls to unregistered targets answer their exact `DeployError` code and write
//! nothing; a conflicting build is refused at registration.

use std::collections::BTreeMap;

use chrono_tz::Tz;
use perennial::{
    CommandOutcome, LimitSetMaxOpenOutcome, PageRequest, Reason, ReasonCode, Schedule,
    ScheduleCreateOutcome, SendOutcome, StartOutcome,
};
use perennial_e2e::harness::{
    Scenario, WORKER_BOOT_BOUND, WorkerExit, live_worker_id, producer, try_wait_until,
};
use perennial_e2e::ledger;
use perennial_e2e::programs::deploy_refusals as program;
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const SUBSET_LOCATOR: &str = "deploy_refusals_subset";
const CONFLICT_LOCATOR: &str = "deploy_refusals_conflict";
const DEPLOYMENT_PROBLEM_EXIT_CODE: i32 = 3;

async fn counts(url: &str) -> BTreeMap<String, i64> {
    let tables = [
        "perennial_task_runs",
        "perennial_workflow_runs",
        "perennial_schedule_definitions",
        "perennial_schedule_names",
        "perennial_workers",
    ];
    let client = ledger::connect(url).await.expect("connect for the counts");
    let mut result = BTreeMap::new();
    for table in tables {
        let row = client
            .query_one(&format!("SELECT count(*) FROM perennial.{table}"), &[])
            .await
            .expect("count a table");
        let count: i64 = row.get(0);
        let _previous = result.insert(table.to_owned(), count);
    }
    result
}

fn send_code<R>(outcome: &SendOutcome<R>) -> Option<ReasonCode> {
    match outcome {
        SendOutcome::NotSent(reason) => Some(reason.code()),
        other => {
            let _ = other;
            None
        }
    }
}

fn start_code<R>(outcome: &StartOutcome<R>) -> Option<ReasonCode> {
    match outcome {
        StartOutcome::NotStarted(reason) => Some(reason.code()),
        other => {
            let _ = other;
            None
        }
    }
}

fn error_code<T, N: Reason>(result: &Result<T, N>) -> Option<ReasonCode> {
    match result {
        Err(reason) => Some(reason.code()),
        Ok(_) => None,
    }
}

fn command_code<N: Reason>(outcome: &CommandOutcome<N>) -> Option<ReasonCode> {
    match outcome {
        CommandOutcome::NotApplied(reason) => Some(reason.code()),
        other => {
            let _ = other;
            None
        }
    }
}

fn set_max_open_code(outcome: &LimitSetMaxOpenOutcome) -> Option<ReasonCode> {
    match outcome {
        LimitSetMaxOpenOutcome::NotApplied(reason) => Some(reason.code()),
        other => {
            let _ = other;
            None
        }
    }
}

fn schedule_create_code(outcome: &ScheduleCreateOutcome) -> Option<ReasonCode> {
    match outcome {
        ScheduleCreateOutcome::ScheduleNotCreated(reason) => Some(reason.code()),
        other => {
            let _ = other;
            None
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ref_01_calls_to_unregistered_targets_answer_their_exact_code_and_write_nothing() {
    let mut scenario = Scenario::start(WORKER, "ref01_deploy")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let subset_selection = Selection {
        program: Program::DeployRefusalsSubset,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(subset_selection, SUBSET_LOCATOR, &[])
        .expect("the subset worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::full_definitions(), &url).expect("the full producer");
    let _worker = live_worker_id(&app, worker_pid).await;
    let before = counts(&url).await;

    // An unregistered task, queue and retention class.
    let absent_task = app.send(program::absent_task_call("absent-task")).await;
    assert_eq!(
        send_code(&absent_task),
        Some(ReasonCode::TaskNotRegistered),
        "send absent task: {absent_task:?}"
    );
    let absent_queue = app
        .send(program::known_task_call("absent-queue").queue(program::ABSENT_QUEUE))
        .await;
    assert_eq!(
        send_code(&absent_queue),
        Some(ReasonCode::QueueNotRegistered),
        "send to absent queue: {absent_queue:?}"
    );
    let absent_retention = app
        .send(program::known_task_call("absent-retention").retention(program::ABSENT_RETENTION))
        .await;
    assert_eq!(
        send_code(&absent_retention),
        Some(ReasonCode::RetentionClassNotRegistered),
        "send absent retention: {absent_retention:?}"
    );

    // An unregistered workflow version and an unregistered retention class of a run.
    let absent_workflow = app.start(program::absent_flow_call("absent-flow")).await;
    // guarantee: D40p
    assert_eq!(
        start_code(&absent_workflow),
        Some(ReasonCode::WorkflowVersionNotRegistered),
        "start absent workflow: {absent_workflow:?}"
    );
    let flow_retention = app
        .start(program::known_flow_call("flow-retention").retention(program::ABSENT_RETENTION))
        .await;
    assert_eq!(
        start_code(&flow_retention),
        Some(ReasonCode::RetentionClassNotRegistered),
        "start absent retention: {flow_retention:?}"
    );

    // The state read and the pause command of an unregistered queue.
    let queue_state = app.queues().state(program::ABSENT_QUEUE_NAME).await;
    assert_eq!(
        error_code(&queue_state),
        Some(ReasonCode::QueueNotRegistered),
        "queue state: {queue_state:?}"
    );
    let queue_pause = app
        .queues()
        .pause(program::ABSENT_QUEUE_NAME, "ref01")
        .await;
    assert_eq!(
        command_code(&queue_pause),
        Some(ReasonCode::QueueNotRegistered),
        "queue pause: {queue_pause:?}"
    );

    // The state read, the bound command and the run list of an unregistered limit.
    let limit_state = app.limits().state(program::ABSENT_LIMIT).await;
    assert_eq!(
        error_code(&limit_state),
        Some(ReasonCode::RunLimitNotRegistered),
        "limit state: {limit_state:?}"
    );
    let limit_set = app
        .limits()
        .set_max_open(program::ABSENT_LIMIT, 2, "ref01")
        .await;
    assert_eq!(
        set_max_open_code(&limit_set),
        Some(ReasonCode::RunLimitNotRegistered),
        "limit set_max_open: {limit_set:?}"
    );
    let limit_runs = app
        .limits()
        .list_runs(
            program::ABSENT_LIMIT,
            perennial::LimitKey::All,
            None,
            PageRequest::first(10),
        )
        .await;
    assert_eq!(
        error_code(&limit_runs),
        Some(ReasonCode::RunLimitNotRegistered),
        "limit list_runs: {limit_runs:?}"
    );

    // The state read and the pause command of an absent schedule, and a create for an absent task.
    let schedule_state = app.schedules().state(program::ABSENT_SCHEDULE).await;
    assert_eq!(
        error_code(&schedule_state),
        Some(ReasonCode::ScheduleNotRegistered),
        "schedule state: {schedule_state:?}"
    );
    let schedule_pause = app
        .schedules()
        .pause(program::ABSENT_SCHEDULE, "ref01")
        .await;
    assert_eq!(
        command_code(&schedule_pause),
        Some(ReasonCode::ScheduleNotRegistered),
        "schedule pause: {schedule_pause:?}"
    );
    let schedule = Schedule::new(
        program::SCHEDULE_NAME,
        program::absent_task_call("absent-target"),
        program::pattern(),
        Tz::UTC,
        1,
    );
    let schedule_create = app.schedules().create(schedule, "ref01").await;
    // guarantee: SC12
    assert_eq!(
        schedule_create_code(&schedule_create),
        Some(ReasonCode::ScheduleTargetNotRegistered),
        "schedule create: {schedule_create:?}"
    );

    // An unregistered workflow name and an unregistered version of a known workflow.
    let absent_name = app
        .ops()
        .registered_workflow(program::ABSENT_WORKFLOW_NAME, None)
        .await;
    assert_eq!(
        error_code(&absent_name),
        Some(ReasonCode::NameNeverRegistered),
        "registered workflow name: {absent_name:?}"
    );
    let absent_version = app
        .ops()
        .registered_workflow(program::KNOWN_WORKFLOW_NAME, Some(2))
        .await;
    assert_eq!(
        error_code(&absent_version),
        Some(ReasonCode::WorkflowVersionNotRegistered),
        "registered workflow version: {absent_version:?}"
    );
    let found = app
        .ops()
        .registered_workflow(program::KNOWN_WORKFLOW_NAME, None)
        .await
        .expect("the registered workflow");
    let versions: Vec<u16> = found
        .versions
        .iter()
        .map(|version| version.version)
        .collect();
    assert_eq!(versions, vec![1], "{found:?}");
    // The registered target is still readable and no call wrote a run or a schedule.
    let after = counts(&url).await;
    // guarantee: S19
    assert_eq!(after, before, "{after:?} != {before:?}");

    // A worker whose build conflicts with the registered version is refused at registration.
    let before_conflict = counts(&url).await;
    let conflict_selection = Selection {
        program: Program::DeployRefusalsConflict,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let conflict = scenario
        .workers
        .start(conflict_selection, CONFLICT_LOCATOR, &[])
        .expect("the conflict worker starts");
    let stopped = try_wait_until(
        async || {
            let alive = scenario
                .workers
                .get(conflict)
                .alive()
                .expect("poll the conflict worker");
            (!alive).then_some(())
        },
        WORKER_BOOT_BOUND,
    )
    .await;
    assert!(
        stopped.is_some(),
        "the conflict worker did not stop: {}",
        scenario.workers.get(conflict).log_tail()
    );
    let exit = scenario
        .workers
        .get(conflict)
        .terminate()
        .expect("the conflict worker exits");
    assert!(
        matches!(exit, WorkerExit::Code(DEPLOYMENT_PROBLEM_EXIT_CODE)),
        "{exit:?}: {}",
        scenario.workers.get(conflict).log_tail()
    );
    let lines: Vec<String> = scenario
        .workers
        .get(conflict)
        .log_tail()
        .lines()
        .map(str::to_owned)
        .collect();
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("worker refused (VERSION_DEFINITION_CONFLICT)")),
        "{lines:?}"
    );
    assert_eq!(counts(&url).await, before_conflict);
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
