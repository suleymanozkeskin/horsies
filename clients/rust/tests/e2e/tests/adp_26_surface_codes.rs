//! Feature codes on live runs: context refusals, oversized values, serialization refusal, pause timers and limit
//! waits.
//!
//! Every call runs against a real worker and a real PostgreSQL server through the public Rust API.

use std::fmt::Debug;
use std::time::Duration;

use perennial::sets::OutboxCallReason;
use perennial::{
    AttemptEnd, AttemptEndCode, AttemptFacts, BuiltInCode, CheckProblemCode, Client, CodecContext,
    CodecFailure, CommandOutcome, Config, Database, Decoded, DurableFunction, DurableFunctionCall,
    DurableRunRef, EndHooksReadAnswer, Graph, HeldAnswer, LimitPlace, LiveCheckAnswer, NoError,
    OutboxInstallOutcome, PublishedWaitAnswer, QuarantineReason, Reason, ReasonCode, RefFact,
    RequestEndOutcome, RunningSteps, Schedule, ScheduleChangeOutcome, ScheduleCreateOutcome,
    ScheduleFireOutcome, SchedulePattern, SendOutcome, SignalOutcome, StartOutcome, StepError,
    StepFacts, StepKind, Task, TaskRunId, ValueCodec, WaitError, WorkflowRunOpenCode,
    WorkflowRunState,
    sets::{
        DurableRunEndReason, NodeEndReason, ScheduleCreateReason, SendReason, StartReason,
        TaskRunEndReason, WaitReadReason,
    },
};
use perennial_core::text_forms::TaskRunIdText;
use perennial_e2e::flt_helpers::start_run;
use perennial_e2e::harness::{Scenario, WorkerExit, live_worker_id, producer, wait_until};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants;
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mod_helpers::send_task;
use perennial_e2e::obs_ver_helpers::wait_quarantined;
use perennial_e2e::programs::surface_codes::{self as program, BULK, Done, GO, Go, Label, label};
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::wrk_txn_helpers::{answer_of, wait_for_task_end};
use perennial_program_test_support::database::ScratchDatabase;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

fn selection(program: Program) -> Selection {
    Selection::standard(program, Mode::SharedAsync)
}

#[track_caller]
fn assert_code(reason: &impl Reason, code: ReasonCode, what: &str) {
    assert_eq!(reason.code(), code, "{what} {reason:?}");
}

#[track_caller]
fn assert_send_deploy<R: Debug>(outcome: SendOutcome<R>, code: ReasonCode, what: &str) {
    match outcome {
        SendOutcome::NotSent(SendReason::DeployError(reason)) => assert_code(&reason, code, what),
        other => panic!("the send was not refused by the deployment: {other:?}"),
    }
}

#[track_caller]
fn assert_start_deploy<R: Debug>(outcome: StartOutcome<R>, code: ReasonCode, what: &str) {
    match outcome {
        StartOutcome::NotStarted(StartReason::DeployError(reason)) => {
            assert_code(&reason, code, what)
        }
        other => panic!("the start was not refused by the deployment: {other:?}"),
    }
}

#[track_caller]
fn assert_schedule_deploy(outcome: ScheduleCreateOutcome, code: ReasonCode, what: &str) {
    match outcome {
        ScheduleCreateOutcome::ScheduleNotCreated(ScheduleCreateReason::DeployError(reason)) => {
            assert_code(&reason, code, what);
        }
        other => panic!("the schedule was not refused by the deployment: {other:?}"),
    }
}

async fn cancel_run(app: &Client, run: &DurableRunRef<Label, Done, NoError>) {
    let cancelled = app
        .cancel(run, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let end = wait_for_end(app, run, STEP_BOUND).await;
    assert!(matches!(end, Err(WaitError::NotCompleted(_))), "{end:?}");
}

/// The numbers of the steps of `run` of one kind.
async fn steps_of_kind(
    app: &Client,
    run: &DurableRunRef<Label, Done, NoError>,
    kind: StepKind,
) -> Vec<u32> {
    invariants::steps(app, run)
        .await
        .iter()
        .filter(|step| step.kind() == kind)
        .map(StepFacts::number)
        .collect()
}

/// Asserts that step `number` of `run`, read as a step of the task `D`, ended with the system failure `code`.
async fn assert_step_failed<D>(
    app: &Client,
    run: &DurableRunRef<Label, Done, NoError>,
    number: u32,
    code: ReasonCode,
    what: &str,
) where
    D: Task<Output = Done, Error = NoError>,
{
    let read = app
        .step(run, number, D::definition())
        .await
        .unwrap_or_else(|reason| panic!("step {number}: {reason}"));
    assert!(
        matches!(
            &read.outcome,
            Some(Err(StepError::NotCompleted(not_completed)))
                if matches!(not_completed.reason, NodeEndReason::BuiltInFailure(_))
                    && Reason::code(&not_completed.reason) == code
        ),
        "{what} step {number} is not {code:?}: {:?}",
        read.facts
    );
}

/// Asserts that `app.step` refuses step `number` of `run`: it runs no task and no workflow. The refusal names `code`, the
/// failure of the step.
async fn assert_failed_with_no_definition(
    app: &Client,
    run: &DurableRunRef<Label, Done, NoError>,
    number: u32,
    code: ReasonCode,
    what: &str,
) {
    let read = app.step(run, number, program::Echo::definition()).await;
    let refused = match read {
        Ok(step) => panic!("{what} step {number} runs no definition: {:?}", step.facts),
        Err(reason) => format!("{reason:?}"),
    };
    assert!(
        refused.contains("StepOfAnotherDefinition") && refused.contains(code.text()),
        "{what} step {number} is not {code:?}: {refused}"
    );
}

async fn wait_body_started(url: &str, body: &str, key: &str, what: &str) {
    wait_until(
        async || {
            ledger::body_starts(url, Some(body))
                .await
                .expect("the body starts")
                .iter()
                .any(|start| start.key == key)
                .then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_step_refusals_and_oversized_values() {
    let mut scenario = Scenario::start(WORKER, "codes_steps")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::SurfaceCodes), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;

    let run = start_run(&app, || program::RefusedSend::call(label("send"))).await;
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    assert!(matches!(&end, Ok(done) if done.label == "send"), "{end:?}");
    let steps = steps_of_kind(&app, &run, StepKind::Send).await;
    assert_eq!(steps.len(), 1, "{steps:?}");
    assert_failed_with_no_definition(
        &app,
        &run,
        steps[0],
        ReasonCode::StepInputRefused,
        "reason of the step:",
    )
    .await;

    let run = start_run(&app, || program::RecordBig::call(label("record"))).await;
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    assert!(
        matches!(&end, Ok(done) if done.label == "record"),
        "{end:?}"
    );
    let steps = steps_of_kind(&app, &run, StepKind::RecordedValue).await;
    assert_eq!(steps.len(), 1, "{steps:?}");
    assert_failed_with_no_definition(
        &app,
        &run,
        steps[0],
        ReasonCode::ValueTooLargeToRecord,
        "reason of the oversized record:",
    )
    .await;

    let run = start_run(&app, || program::PublishBig::call(label("publish"))).await;
    let held = wait_quarantined(&app, &run, "the oversize publish quarantined its run").await;
    assert_eq!(
        held.reason,
        QuarantineReason::WorkflowCodeRaised,
        "{held:?}"
    );
    assert!(
        held.detail.contains("VALUE_TOO_LARGE_TO_PUBLISH"),
        "{held:?}"
    );
    let steps = steps_of_kind(&app, &run, StepKind::PublishedValue).await;
    assert!(steps.is_empty(), "{steps:?}");
    cancel_run(&app, &run).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

struct RefusingCodec;

impl ValueCodec for RefusingCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Result<Vec<u8>, CodecFailure> {
        match data.windows(9).any(|window| window == b"REFUSE_ME") {
            true => Err(CodecFailure {
                message: "the test codec refuses the value".to_owned(),
            }),
            false => Ok(data.to_vec()),
        }
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Result<Decoded, CodecFailure> {
        Ok(Decoded::Bytes(data.to_vec()))
    }
}

/// Writes `stored` as the result of the ended `run`, and gives the bytes that stood there.
async fn overwrite_result(url: &str, run: &TaskRunId, stored: &[u8]) -> Vec<u8> {
    let uuid = TaskRunIdText::parse(&run.to_string())
        .expect("the task run id text")
        .0;
    let connection = ledger::connect(url).await.expect("the database connection");
    let earlier: Vec<u8> = connection
        .query_one(
            "SELECT result FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&uuid],
        )
        .await
        .expect("read the stored result")
        .get(0);
    let rows = connection
        .execute(
            "UPDATE perennial.perennial_task_run_ends SET result = $1 WHERE task_run_id = $2",
            &[&stored, &uuid],
        )
        .await
        .expect("overwrite the stored result");
    assert_eq!(rows, 1, "the rows of the end of {run}");
    earlier
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_deploy_refusals_read_codes_and_schedule_store() {
    let mut scenario = Scenario::start(WORKER, "codes_deploy")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::SurfaceCodes), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let app_alt = producer(program::alternate_definitions(), &url).expect("the alternate app");
    let _id = live_worker_id(&app, pid).await;
    let pattern = || SchedulePattern::interval(program::SCHEDULE_EVERY);

    // `app.send` takes no database step call, so a build that declares its name as a queued task sends it.
    let outcome = app_alt
        .send(program::DatabaseStepAsTask::call(label("db-step")))
        .await;
    assert_send_deploy(outcome, ReasonCode::TaskNotQueued, "deployment refusal:");

    let outcome = app
        .send(program::SharedTask::call(label("wrong-mode")).queue(program::ISOLATED_QUEUE))
        .await;
    assert_send_deploy(
        outcome,
        ReasonCode::QueueNotServedForTaskMode,
        "deployment refusal:",
    );

    let outcome = app_alt
        .send(program::OtherLimitedTask::call(label("limit-task")))
        .await;
    assert_send_deploy(
        outcome,
        ReasonCode::RunLimitOfDefinitionDiffers,
        "deployment refusal:",
    );

    let outcome = app_alt
        .start(program::OtherLimitedFlow::call(label("limit-flow")))
        .await;
    assert_start_deploy(
        outcome,
        ReasonCode::RunLimitOfDefinitionDiffers,
        "deployment refusal:",
    );

    let absent = app
        .schedules()
        .create(
            Schedule::new(
                "surface_codes_absent_retention",
                program::ScheduleTask::call(label("absent-retention")),
                pattern(),
                chrono_tz::UTC,
                1,
            )
            .retention(program::ABSENT_RETENTION),
            "test",
        )
        .await;
    // guarantee: S19
    assert!(
        matches!(&absent, ScheduleCreateOutcome::ScheduleNotCreated(ScheduleCreateReason::DeployError(reason)) if Reason::code(reason) == ReasonCode::RetentionClassNotRegistered),
        "reason of the absent retention: {absent:?}"
    );

    let oversize = app
        .schedules()
        .create(
            Schedule::new(
                "surface_codes_oversize_schedule",
                program::ScheduleTask::call(label("x".repeat(program::OVERSIZE_BYTES))),
                pattern(),
                chrono_tz::UTC,
                1,
            ),
            "test",
        )
        .await;
    assert_schedule_deploy(
        oversize,
        ReasonCode::ValueOverRegisteredLimit,
        "deployment refusal:",
    );

    let app_codec = Client::create(
        program::definitions(),
        Config::new(Database::new(&url)).value_codec(RefusingCodec),
    )
    .expect("the app with the refusing codec");
    let outcome = app_codec
        .send(program::Echo::call(label("REFUSE_ME")))
        .await;
    assert_send_deploy(
        outcome,
        ReasonCode::ValueCodecRefused,
        "deployment refusal:",
    );
    let codec_schedule = app_codec
        .schedules()
        .create(
            Schedule::new(
                "surface_codes_codec_schedule",
                program::ScheduleTask::call(label("REFUSE_ME")),
                pattern(),
                chrono_tz::UTC,
                1,
            ),
            "test",
        )
        .await;
    assert_schedule_deploy(
        codec_schedule,
        ReasonCode::ValueCodecRefused,
        "deployment refusal:",
    );
    app_codec.close().await;

    let unreadable: [(&str, &[u8], ReasonCode); 2] = [
        (
            "malformed-result",
            b"\x00[1,",
            ReasonCode::RunValueUnreadable,
        ),
        (
            "bad-codec-header",
            b"\x07123",
            ReasonCode::ValueCodecRefused,
        ),
    ];
    for (text, stored, code) in unreadable {
        let run = send_task(&app, || program::Echo::call(label(text))).await;
        let end = wait_for_task_end(&app, &run, STEP_BOUND).await;
        assert!(matches!(&end, Ok(done) if done.label == text), "{end:?}");
        let earlier = overwrite_result(&url, run.id(), stored).await;
        let read = app.wait(&run, Duration::ZERO).await;
        // The checks at the end of the scenario read every run, so the readable result stands again.
        let _unreadable = overwrite_result(&url, run.id(), &earlier).await;
        match &read {
            Err(WaitError::NotRead(WaitReadReason::DeployError(reason))) => {
                assert_code(reason, code, "deployment refusal:");
            }
            other => panic!("{text}: the read was not refused: {other:?}"),
        }
    }

    app.close().await;
    app_alt.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_definition_options_on_live_runs() {
    let mut scenario = Scenario::start(WORKER, "codes_options")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::SurfaceCodes), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;

    let first = start_run(&app, || program::LimitedGraph::call(label("graph-1"))).await;
    wait_body_started(
        &url,
        "gate",
        "graph-1",
        "the graph node standing at its gate",
    )
    .await;
    let refused = app
        .start(program::LimitedGraph::call(label("graph-2")))
        .await;
    assert!(
        matches!(
            refused,
            StartOutcome::NotStarted(StartReason::RunLimitFull(_))
        ),
        "{refused:?}"
    );
    ledger::open_gate(&url, program::GATE)
        .await
        .expect("the gate opens");
    let end = wait_for_end(&app, &first, STEP_BOUND).await;
    assert!(
        matches!(&end, Ok(done) if done.label == "graph-1"),
        "{end:?}"
    );

    check_schedule_options(&app, &url).await;
    check_end_hook_deadline(&app).await;

    let run = send_task(&app, || program::RetryTask::call(label("retry"))).await;
    let end = wait_for_task_end(&app, &run, Duration::from_secs(30)).await;
    assert!(matches!(&end, Ok(done) if done.label == "retry"), "{end:?}");
    let attempts = invariants::attempts(&app, &run).await;
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    assert!(
        matches!(
            &attempts[0],
            AttemptFacts::Ended(ended) if matches!(
                ended.end,
                AttemptEnd::EndedByEngine {
                    code: AttemptEndCode::BuiltIn(BuiltInCode::TaskTimeout),
                    ..
                }
            )
        ),
        "{attempts:?}"
    );
    assert!(
        matches!(
            &attempts[1],
            AttemptFacts::Ended(ended) if matches!(ended.end, AttemptEnd::Completed { .. })
        ),
        "{attempts:?}"
    );
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// A schedule with its own retention, priority and deadline: the run that a fire makes has all three.
async fn check_schedule_options(app: &Client, url: &str) {
    let name = "surface_codes_options";
    let schedule = Schedule::new(
        name,
        program::ScheduleTask::call(label("scheduled")),
        SchedulePattern::interval(program::SCHEDULE_EVERY),
        chrono_tz::UTC,
        1,
    )
    .retention(program::SCHEDULE_RETENTION)
    .priority(program::SCHEDULE_PRIORITY)
    .start_within(program::SCHEDULE_DEADLINE_AFTER);
    let created = app.schedules().create(schedule, "test").await;
    assert!(
        matches!(created, ScheduleCreateOutcome::ScheduleCreated { .. }),
        "{created:?}"
    );
    let state = app.schedules().state(name).await.expect("the schedule");
    let next = state.next_fire_at.expect("the next fire time");
    let fired = app.schedules().fire(name, next, "test").await;
    let (fire_time, run) = match fired {
        ScheduleFireOutcome::Fired { fire_time, run, .. } => (fire_time, run),
        other => panic!("the fire made no run: {other:?}"),
    };
    let scheduled = match run {
        perennial::AnyRunRef::Task(run) => {
            assert_eq!(
                run.task_name(),
                RefFact::Known(program::ScheduleTask::NAME),
                "{run:?}"
            );
            program::ScheduleTask::ref_of(run.id().clone())
        }
        other => panic!("the fire made no task run: {other:?}"),
    };
    let state = app.state(&scheduled).await.expect("the scheduled run");
    assert_eq!(state.priority, program::SCHEDULE_PRIORITY, "{state:?}");
    let start_within =
        chrono::Duration::from_std(program::SCHEDULE_DEADLINE_AFTER).expect("the deadline fits");
    assert_eq!(state.start_by, Some(fire_time + start_within), "{state:?}");
    let uuid = TaskRunIdText::parse(&scheduled.id().to_string())
        .expect("the task run id text")
        .0;
    let connection = ledger::connect(url).await.expect("the database connection");
    let row = connection
        .query_one(
            "SELECT c.kind::int4, c.period_days::int4 FROM perennial.perennial_task_runs r \
             JOIN perennial.perennial_retention_classes c USING (retention_class_id) WHERE r.id = $1",
            &[&uuid],
        )
        .await
        .expect("read the retention class");
    let class: (i32, i32) = (row.get(0), row.get(1));
    assert_eq!(class, (1, 2), "the retention class of the scheduled run");
    let end = wait_for_task_end(app, &scheduled, STEP_BOUND).await;
    assert!(
        matches!(&end, Ok(done) if done.label == "scheduled"),
        "{end:?}"
    );
    let removed = app.schedules().remove(name, "test end").await;
    assert!(
        matches!(removed, ScheduleChangeOutcome::Applied { .. }),
        "{removed:?}"
    );
}

/// A run end hook with a deadline: the hook run has that deadline after its due time.
async fn check_end_hook_deadline(app: &Client) {
    let run = start_run(app, || program::EndHookFlow::call(label("hook"))).await;
    let end = wait_for_end(app, &run, STEP_BOUND).await;
    assert!(matches!(&end, Ok(done) if done.label == "hook"), "{end:?}");
    let found = app.end_hooks(&run).await.expect("the end hooks");
    let hook_id = match &found {
        EndHooksReadAnswer::Found(runs) if runs.len() == 1 => runs[0].clone(),
        other => panic!("not one end hook run: {other:?}"),
    };
    let hook = program::HookTask::ref_of(invariants::task_id(hook_id, "the end hook run"));
    let end = wait_for_task_end(app, &hook, STEP_BOUND).await;
    assert!(matches!(&end, Ok(done) if done.label == "hook"), "{end:?}");
    let state = app.state(&hook).await.expect("the hook run");
    let deadline = chrono::Duration::from_std(program::HOOK_DEADLINE).expect("the deadline fits");
    assert_eq!(
        state.start_by,
        Some(state.due_at + deadline),
        "deadline of the end hook run: {state:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_pool_acquire_timeout_and_cluster_settings() {
    let mut scenario = Scenario::start(WORKER, "codes_cluster")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::SurfaceCodesCluster), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    let checked = app.ops().check_live().await.expect("the live check");
    let problems = match &checked {
        LiveCheckAnswer::LiveCheckReport {
            problems, findings, ..
        } => [problems.as_slice(), findings.as_slice()].concat(),
        other => panic!("the live check found no problem: {other:?}"),
    };
    let mismatch: Vec<_> = problems
        .iter()
        .filter(|problem| problem.code == CheckProblemCode::WorkersDisagreeOnClusterSettings)
        .collect();
    assert!(
        mismatch.len() == 1 && mismatch[0].detail.contains("batches_at_once"),
        "cluster settings disagreement: {mismatch:?}"
    );
    app.close().await;

    let cluster_app = Client::create(
        program::definitions_with_other_cluster_settings(),
        Config::new(Database::new(&url)).worker(program::cluster_worker("checker")),
    )
    .expect("the checking app");
    let checked = cluster_app
        .ops()
        .check_live()
        .await
        .expect("the live check");
    let problems = match &checked {
        LiveCheckAnswer::LiveCheckReport {
            problems, findings, ..
        } => [problems.as_slice(), findings.as_slice()].concat(),
        other => panic!("the live check found no problem: {other:?}"),
    };
    assert!(
        !problems
            .iter()
            .any(|problem| problem.code == CheckProblemCode::WorkersDisagreeOnClusterSettings),
        "{problems:?}"
    );
    let lock_small = problems
        .iter()
        .find(|problem| problem.code == CheckProblemCode::SharedLockTableSmallForBatches);
    assert!(
        matches!(lock_small, Some(problem) if problem.detail.contains("margin for other apps 1000000")),
        "{problems:?}"
    );
    cluster_app.close().await;

    check_bounded_waits(&url).await;
    scenario.finish().expect("the scenario finishes clean");
}

/// The advisory lock of the schema install: the first 8 bytes of the SHA-256 of its name, as a signed number.
const TAKE_INSTALL_LOCK: &str = "SELECT pg_advisory_lock(('x' || substr(encode(sha256(convert_to(\
    'perennial:schema:v1', 'UTF8')), 'hex'), 1, 16))::bit(64)::bigint)";
const RELEASE_INSTALL_LOCK: &str = "SELECT pg_advisory_unlock(('x' || substr(encode(sha256(convert_to(\
    'perennial:schema:v1', 'UTF8')), 'hex'), 1, 16))::bit(64)::bigint)";

/// A send that waits for the install lock, and a read that waits for a place in a pool of one connection.
async fn check_bounded_waits(url: &str) {
    let holder = ledger::connect(url).await.expect("the lock connection");
    holder
        .batch_execute(TAKE_INSTALL_LOCK)
        .await
        .expect("take the install lock");

    let locked = Client::create(
        program::definitions(),
        Config::new(Database::new(url).acquire_timeout(Duration::from_millis(200)))
            .give_up_after(Duration::ZERO),
    )
    .expect("the locked app");
    let outcome = locked
        .send(program::Echo::call(label("install-lock")))
        .await;
    match &outcome {
        SendOutcome::NotSent(SendReason::TransientError(reason)) => {
            assert_code(
                reason,
                ReasonCode::DatabaseLockWaitTimedOut,
                "deployment refusal:",
            );
        }
        other => panic!("the send did not wait for the install lock: {other:?}"),
    }
    locked.close().await;

    let waiting = Client::create(
        program::definitions(),
        Config::new(
            Database::new(url)
                .pool_size(1)
                .acquire_timeout(Duration::from_secs(10)),
        )
        .give_up_after(Duration::from_secs(2)),
    )
    .expect("the waiting app");
    let unknown: TaskRunId = TaskRunIdText(uuid::Uuid::new_v4())
        .to_text()
        .expect("a uuid has a text form")
        .parse()
        .expect("a task run id");
    let waited = waiting
        .wait(&program::Echo::ref_of(unknown), Duration::from_millis(200))
        .await;
    match &waited {
        Err(WaitError::NotRead(WaitReadReason::TransientError(reason))) => {
            assert_code(
                reason,
                ReasonCode::DatabasePoolWaitTimedOut,
                "deployment refusal:",
            );
        }
        other => panic!("the wait did not wait for the pool: {other:?}"),
    }
    holder
        .batch_execute(RELEASE_INSTALL_LOCK)
        .await
        .expect("release the install lock");
    let health = waiting.ops().health().await;
    assert!(health.is_ok(), "{health:?}");
    waiting.close().await;
}

async fn wait_ending(app: &Client, run: &DurableRunRef<Label, Done, NoError>, what: &str) {
    wait_until(
        async || {
            let state = app.state(run).await.expect("the run state");
            matches!(
                &state.state,
                WorkflowRunState::Open(open) if open.code == WorkflowRunOpenCode::Ending
            )
            .then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn wait_limit_place(
    app: &Client,
    run: &DurableRunRef<Label, Done, NoError>,
    expected: LimitPlace,
    what: &str,
) {
    wait_until(
        async || {
            let state = app.state(run).await.expect("the run state");
            (state.limit_place == expected).then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn pause_queue(app: &Client, name: &str, reason: &str) {
    let paused = app.queues().pause(name, reason).await;
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );
}

async fn resume_queue(app: &Client, name: &str, reason: &str) {
    let resumed = app.queues().resume(name, reason).await;
    assert!(
        matches!(resumed, CommandOutcome::Applied { .. }),
        "{resumed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_serialization_and_paused_timer_causes() {
    let mut scenario = Scenario::start(WORKER, "codes_timers")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::SurfaceCodes), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;

    pause_queue(&app, program::SERIALIZE_QUEUE.name(), "hold the claim").await;
    let sent = app
        .send(program::Serialized::call(label("serialize")))
        .await;
    let run = match sent {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send: {other:?}"),
    };
    let connection = ledger::connect(&url)
        .await
        .expect("the database connection");
    let rows = connection
        .execute(
            "UPDATE perennial.perennial_task_options o SET options = convert_to(\
             regexp_replace(convert_from(o.options, 'UTF8'), '\"timeout_micros\":[0-9]+', \
             '\"timeout_micros\":null'), 'UTF8') \
             FROM perennial.perennial_task_names n WHERE n.options_id = o.options_id AND n.name = $1",
            &[&program::Serialized::NAME],
        )
        .await
        .expect("damage the stored options");
    assert_eq!(rows, 1, "the stored options of the task");
    resume_queue(
        &app,
        program::SERIALIZE_QUEUE.name(),
        "claim the stored options",
    )
    .await;
    let end = wait_for_task_end(&app, &run, STEP_BOUND).await;
    // guarantee: X4
    assert!(
        matches!(&end, Err(WaitError::NotCompleted(failed)) if matches!(failed.reason, TaskRunEndReason::BuiltInFailure(_)) && Reason::code(&failed.reason) == ReasonCode::TaskRunRecordUnreadable),
        "cause of the damaged stored options: {end:?}"
    );

    pause_queue(&app, program::PAUSED_QUEUE.name(), "hold the wake-up").await;
    let sleeper = start_run(&app, || program::PausedSleep::call(label("window"))).await;
    let requested = app
        .request_end(&sleeper, Duration::from_secs(2), "shutdown")
        .await;
    assert!(
        matches!(requested, RequestEndOutcome::EndRequestRecorded { .. }),
        "{requested:?}"
    );
    wait_ending(&app, &sleeper, "the end window entered ending").await;
    resume_queue(&app, program::PAUSED_QUEUE.name(), "drain the ending").await;
    let end = wait_for_end(&app, &sleeper, STEP_BOUND).await;
    assert!(
        matches!(
            &end,
            Err(WaitError::NotCompleted(ended))
                if matches!(ended.reason, DurableRunEndReason::Cancelled(_))
                    && Reason::code(&ended.reason) == ReasonCode::EndWindowPassedWhileQueuePaused
        ),
        "{end:?}"
    );

    pause_queue(
        &app,
        program::PAUSED_DEADLINE_QUEUE.name(),
        "hold the deadline run",
    )
    .await;
    let expiring = start_run(&app, || program::PausedDeadline::call(label("deadline"))).await;
    wait_ending(&app, &expiring, "the run deadline entered ending").await;
    resume_queue(
        &app,
        program::PAUSED_DEADLINE_QUEUE.name(),
        "drain the expired run",
    )
    .await;
    let end = wait_for_end(&app, &expiring, STEP_BOUND).await;
    // guarantee: R52p
    assert!(
        matches!(&end, Err(WaitError::NotCompleted(expired)) if matches!(expired.reason, DurableRunEndReason::DeadlinePassed(_)) && Reason::code(&expired.reason) == ReasonCode::WorkflowRunDeadlinePassedWhileQueuePaused),
        "cause of the run deadline in a paused queue: {end:?}"
    );

    let holder = start_run(&app, || program::LimitedHolder::call(label("holder"))).await;
    let waiter = start_run(&app, || program::LimitedWaiter::call(label("waiter"))).await;
    wait_limit_place(
        &app,
        &holder,
        LimitPlace::HoldsPlace,
        "the holder holds the place",
    )
    .await;
    wait_limit_place(&app, &waiter, LimitPlace::WaitsForPlace, "the waiter waits").await;
    let requested = app
        .request_end(&waiter, Duration::from_secs(2), "end the waiter")
        .await;
    assert!(
        matches!(requested, RequestEndOutcome::EndRequestRecorded { .. }),
        "{requested:?}"
    );
    let end = wait_for_end(&app, &waiter, STEP_BOUND).await;
    assert!(
        matches!(
            &end,
            Err(WaitError::NotCompleted(ended))
                if matches!(ended.reason, DurableRunEndReason::Cancelled(_))
                    && Reason::code(&ended.reason)
                        == ReasonCode::EndWindowPassedWaitingForLimitPlace
        ),
        "{end:?}"
    );
    let cancelled = app
        .cancel(&holder, RunningSteps::StopRunningSteps, "scenario end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let end = app.wait(&holder, STEP_BOUND).await;
    assert!(matches!(end, Err(WaitError::NotCompleted(_))), "{end:?}");
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

type LabelFlow = fn(Label) -> DurableFunctionCall<Label, Done, NoError>;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_quarantine_reasons_from_missing_definitions_and_deployment() {
    let mut scenario = Scenario::start(WORKER, "codes_quar")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::SurfaceCodes), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;

    let cases: [(LabelFlow, &str, QuarantineReason, Option<&str>); 3] = [
        (
            program::MissingHookFlow::call,
            "missing-hook",
            QuarantineReason::EndHookTargetNotInDefinitions,
            None,
        ),
        (
            program::MissingRetentionFlow::call,
            "missing-retention",
            QuarantineReason::StepStartDeploymentProblem,
            Some("RETENTION_CLASS_NOT_REGISTERED"),
        ),
        (
            program::MissingSegmentFlow::call,
            "missing-segment",
            QuarantineReason::NewSegmentVersionNotRegistered,
            None,
        ),
    ];
    for (call, text, reason, detail) in cases {
        let run = start_run(&app, || call(label(text))).await;
        let held = wait_quarantined(&app, &run, &format!("{text} quarantined its run")).await;
        assert_eq!(held.reason, reason, "quarantine reason of {text}: {held:?}");
        if let Some(detail) = detail {
            assert!(held.detail.contains(detail), "{text}: {held:?}");
        }
        cancel_run(&app, &run).await;
    }
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_wake_up_time_limit_stops_inline_step() {
    let mut scenario = Scenario::start(WORKER, "codes_inline")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::SurfaceCodesInline), "w-inline", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;

    let run = start_run(&app, || program::InlineFlow::call(label("inline-stop"))).await;
    let end = wait_for_end(&app, &run, Duration::from_secs(30)).await;
    // guarantee: D68p
    assert!(
        matches!(&end, Ok(done) if done.label == ReasonCode::InlineStepStoppedByWakeUpTimeLimit.text()),
        "end of the inline step over the wake-up limit: {end:?}"
    );
    let steps = steps_of_kind(&app, &run, StepKind::InlineTask).await;
    assert_eq!(steps.len(), 2, "{steps:?}");
    assert_step_failed::<program::InlineProbe>(
        &app,
        &run,
        steps[1],
        ReasonCode::InlineStepStoppedByWakeUpTimeLimit,
        "reason of the step:",
    )
    .await;
    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the worker stops");
    assert_eq!(exit, WorkerExit::Code(0), "the inline worker");

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_drain_stop_request_releases_attempt() {
    let mut scenario = Scenario::start(WORKER, "codes_drain")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::SurfaceCodes), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let worker_id = live_worker_id(&app, pid).await;

    let run = send_task(&app, || program::DrainTask::call(label("drain-stop"))).await;
    wait_body_started(&url, "drain", "drain-stop", "drain-stop task body started").await;
    let drained = app.ops().drain_worker(&worker_id, "stop cause drain").await;
    assert!(
        matches!(drained, CommandOutcome::Applied { .. }),
        "{drained:?}"
    );
    let process = scenario.workers.get(worker);
    wait_until(
        async || (!process.alive().expect("read the drained worker")).then_some(()),
        perennial_e2e::harness::WORKER_STOP_BOUND,
        "the drained worker to stop",
    )
    .await;
    let exit = process.terminate().expect("the exit of the drained worker");
    assert_eq!(exit, WorkerExit::Code(0), "the drained worker");
    wait_until(
        async || {
            ledger::effects(&url)
                .await
                .expect("the effects")
                .iter()
                .any(|effect| {
                    effect.effect == "stop_cause" && effect.key == "drain-stop:WORKER_DRAINING"
                })
                .then_some(())
        },
        STEP_BOUND,
        "worker draining stop cause recorded",
    )
    .await;
    let attempts = invariants::attempts(&app, &run).await;
    assert!(
        attempts
            .iter()
            .any(|attempt| matches!(attempt, AttemptFacts::ReleasedAtDrain(_))),
        "{attempts:?}"
    );

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_cancel_by_run_reports_cancel_by_run_stop_cause() {
    let mut scenario = Scenario::start(WORKER, "codes_byrun")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::SurfaceCodes), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;

    let run = start_run(&app, || program::CancelTaskByRunFlow::call(label("by-run"))).await;
    wait_body_started(&url, "drain", "by-run", "by-run drain task body started").await;
    let signaled = app
        .signal(
            &run,
            GO.with_match_key(
                Go {
                    note: "cancel".to_owned(),
                },
                "by-run",
            ),
        )
        .await;
    assert!(
        matches!(signaled, SignalOutcome::Signaled(_)),
        "{signaled:?}"
    );
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    assert!(
        matches!(&end, Ok(done) if done.label == ReasonCode::CancelledByRun.text()),
        "{end:?}"
    );
    let recorded: Vec<String> = ledger::effects(&url)
        .await
        .expect("the effects")
        .into_iter()
        .filter(|effect| effect.effect == "stop_cause")
        .map(|effect| effect.key)
        .collect();
    assert!(
        recorded
            .iter()
            .any(|key| key == "by-run:TASK_RUN_CANCEL_BY_RUN"),
        "stop cause of the cancel by run: {recorded:?}"
    );

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// Sends `text` in a transaction of the app database, expects the refusal `code` and rolls the transaction back.
async fn assert_outbox_refusal(
    app: &Client,
    app_url: &str,
    text: String,
    code: ReasonCode,
    what: &str,
) {
    let (mut pg_client, connection) = tokio_postgres::connect(app_url, tokio_postgres::NoTls)
        .await
        .expect("connect to the app database");
    let connection_task = tokio::spawn(async move {
        let _ended = connection.await;
    });
    let mut pg_tx = pg_client.transaction().await.expect("begin");
    {
        let mut tx = app.transaction_in(&mut pg_tx, program::APP_DATABASE_NAME);
        match tx
            .after_commit()
            .send(program::Echo::call(label(text)))
            .await
        {
            Err(OutboxCallReason::DeployError(reason)) => assert_code(&reason, code, what),
            other => panic!("the outbox send was not refused by the deployment: {other:?}"),
        }
    }
    pg_tx.rollback().await.expect("roll back");
    drop(pg_client);
    connection_task.abort();
}

/// Commits one held send of the app database and waits for the run that the relay makes.
async fn check_relayed_send(app: &Client, app_url: &str) {
    let (mut pg_client, connection) = tokio_postgres::connect(app_url, tokio_postgres::NoTls)
        .await
        .expect("connect to the app database");
    let connection_task = tokio::spawn(async move {
        let _ended = connection.await;
    });
    let mut pg_tx = pg_client.transaction().await.expect("begin");
    let held = {
        let mut tx = app.transaction_in(&mut pg_tx, program::APP_DATABASE_NAME);
        tx.after_commit()
            .send(program::Echo::call(label("schema-outbox")))
            .await
            .expect("the held send")
    };
    pg_tx.commit().await.expect("commit");
    drop(pg_client);
    connection_task.abort();

    let answer = answer_of(
        app,
        &held.call,
        |answer| matches!(answer, HeldAnswer::Resolved(SendOutcome::Sent(_))),
        "the custom-schema outbox send relayed",
    )
    .await;
    let run = match answer {
        HeldAnswer::Resolved(SendOutcome::Sent(sent)) => sent.run,
        other => panic!("the outbox send was not relayed: {other:?}"),
    };
    let end = wait_for_task_end(app, &run, STEP_BOUND).await;
    assert!(
        matches!(&end, Ok(done) if done.label == "schema-outbox"),
        "{end:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_app_database_outbox_schema_and_value_refusals() {
    let app_database = ScratchDatabase::create("scodesapp")
        .await
        .expect("the app database");
    let app_url = app_database.url().to_owned();
    let app_connection = ledger::connect(&app_url)
        .await
        .expect("the app database connection");
    app_connection
        .batch_execute(&format!("CREATE SCHEMA {}", program::OUTBOX_SCHEMA))
        .await
        .expect("create the outbox schema");

    let mut scenario = Scenario::start(WORKER, "codes_outbox")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            selection(Program::SurfaceCodesOutbox),
            "w-outbox",
            &[(program::APP_DATABASE_URL_VARIABLE, app_url.as_str())],
        )
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = Client::create(
        program::definitions(),
        program::outbox_config(&url, &app_url, "surface-codes-outbox-client"),
    )
    .expect("the outbox app");
    let _id = live_worker_id(&app, pid).await;
    let installed = app.ops().install_outbox(program::APP_DATABASE_NAME).await;
    assert!(
        matches!(installed, OutboxInstallOutcome::OutboxInstalled),
        "{installed:?}"
    );
    let custom: bool = app_connection
        .query_one(
            "SELECT to_regclass($1::text) IS NOT NULL",
            &[&format!("{}.perennial_app_outbox", program::OUTBOX_SCHEMA)],
        )
        .await
        .expect("read the custom schema")
        .get(0);
    assert!(custom, "no outbox table in the custom schema");
    let public: bool = app_connection
        .query_one(
            "SELECT to_regclass('public.perennial_app_outbox') IS NOT NULL",
            &[],
        )
        .await
        .expect("read the public schema")
        .get(0);
    assert!(!public, "an outbox table is in the public schema");

    assert_outbox_refusal(
        &app,
        &app_url,
        "x".repeat(program::OVERSIZE_BYTES),
        ReasonCode::ValueOverRegisteredLimit,
        "reason of the oversized outbox send:",
    )
    .await;

    let app_codec = Client::create(
        program::definitions(),
        program::outbox_config(&url, &app_url, "surface-codes-outbox-codec")
            .value_codec(RefusingCodec),
    )
    .expect("the outbox app with the refusing codec");
    assert_outbox_refusal(
        &app_codec,
        &app_url,
        "REFUSE_ME".to_owned(),
        ReasonCode::ValueCodecRefused,
        "deployment refusal:",
    )
    .await;
    app_codec.close().await;

    check_relayed_send(&app, &app_url).await;
    app.close().await;
    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the worker stops");
    assert_eq!(exit, WorkerExit::Code(0), "the outbox worker");
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_absent_cluster_settings_refuses_send() {
    let mut scenario = Scenario::start(WORKER, "codes_settings")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(selection(Program::SurfaceCodes), "w-schema", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    app.close().await;
    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the worker stops");
    assert_eq!(exit, WorkerExit::Code(0), "the worker that registered");

    let connection = ledger::connect(&url)
        .await
        .expect("the database connection");
    connection
        .batch_execute("DELETE FROM perennial.perennial_cluster_settings")
        .await
        .expect("delete the cluster settings");

    let app = producer(program::definitions(), &url).expect("the app");
    let outcome = app
        .send(program::Echo::call(label("no-cluster-settings")))
        .await;
    assert_send_deploy(
        outcome,
        ReasonCode::ClusterSettingsNotRegistered,
        "reason of the send with no cluster settings:",
    );

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_codes_graph_published_value_and_reused_child_loss() {
    let mut scenario = Scenario::start(WORKER, "codes_reused")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            selection(Program::SurfaceCodesIsolatedOne),
            "w-iso-one",
            &[],
        )
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;

    let graph = start_run(&app, || program::PublishedGraph::call(label("pub"))).await;
    let end = wait_for_end(&app, &graph, STEP_BOUND).await;
    assert!(matches!(&end, Ok(value) if value == "graph:pub"), "{end:?}");
    let seen = app.wait_published(&graph, BULK, STEP_BOUND).await;
    assert!(
        matches!(&seen, Ok(PublishedWaitAnswer::Seen(seen)) if seen.value == "graph:pub"),
        "{seen:?}"
    );

    let warm = send_task(&app, || program::ReusedWarm::call(label("warm"))).await;
    let end = wait_for_task_end(&app, &warm, STEP_BOUND).await;
    assert!(matches!(&end, Ok(done) if done.label == "warm"), "{end:?}");
    let warm_starts: Vec<_> = ledger::body_starts(&url, Some("reused_warm"))
        .await
        .expect("the warm starts")
        .into_iter()
        .filter(|start| start.key == "warm")
        .collect();
    assert_eq!(warm_starts.len(), 1, "{warm_starts:?}");

    let victim = send_task(&app, || program::ReusedIsolated::call(label("victim"))).await;
    let child_pid = wait_until(
        async || {
            ledger::body_starts(&url, Some("reused_isolated"))
                .await
                .expect("the victim starts")
                .iter()
                .find(|start| start.key == "victim")
                .map(|start| start.pid)
        },
        STEP_BOUND,
        "the reused isolated child running",
    )
    .await;
    assert_eq!(child_pid, warm_starts[0].pid, "the child is not reused");
    let target = libc::pid_t::try_from(child_pid).expect("the child pid");
    // SAFETY: `kill` reads no memory; the target is the child process that runs the body of this scenario.
    let killed = unsafe { libc::kill(target, libc::SIGKILL) };
    assert_eq!(killed, 0, "SIGKILL of the child {child_pid}");

    let end = wait_for_task_end(&app, &victim, STEP_BOUND).await;
    assert!(
        matches!(
            &end,
            Err(WaitError::NotCompleted(lost))
                if matches!(lost.reason, TaskRunEndReason::BuiltInFailure(_))
                    && Reason::code(&lost.reason)
                        == ReasonCode::AttemptLostWhenReusedChildProcessDied
        ),
        "end of the attempt in a dead reused child: {end:?}"
    );
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
