//! A step that fails, or that its caller drops, holds no work back: the attempt
//! or the wake-up that it began ends or runs again at the next steps, as on a
//! live worker. A failure that an attempt or a wake-up owns is no error of the
//! step.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;
use uuid::Uuid;

use super::seat_tests::{end_of, AsyncBody, End, LONG_TIMEOUT};
use super::stepping::{StepWork, Stepper};
use super::tests::{
    code_of, definitions, definitions_with_echo, durable, idle, registered_async, runtime_on,
    runtime_with, send_echo, start_flow, workflow_state, FLOW_OUTPUT, GRAPH_FLOW, TASK_FLOW,
};
use super::*;
use perennial_core_durable::durable::DurableBodyResult;
use perennial_core_durable::host::DurableBody;
use perennial_core_model::catalog::{QuarantineReason, SeatEndCode, WorkflowRunState};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::TestDatabase;

/// The input of each task run.
const INPUT: &[u8] = b"1";
/// The most steps of a run that a test expects to fail at a step.
const STEPS: u32 = 200;
/// Longer than the delay after the second failed wake-up in a row (1 s) and
/// than the delay of a claim that is given back (5 s), and shorter than the
/// claim lease of the runtime (60 s).
const PAST_THE_DELAYS: Duration = Duration::from_secs(10);
/// The reply of a begin that began one attempt.
const ONE_BEGUN: &[u8] = b"UPDATE 1\0";

/// The writes that the server refuses for a test: an `event` on `table` whose
/// new row meets `when`.
struct Refused {
    table: &'static str,
    event: &'static str,
    when: &'static str,
}

/// A wake-up suspends its run.
const SUSPEND: Refused = Refused {
    table: "perennial_workflow_run_wake_ups",
    event: "INSERT",
    when: "NEW.ended_how = 1",
};
/// A wake-up ends its run.
const RUN_END: Refused = Refused {
    table: "perennial_workflow_run_wake_ups",
    event: "INSERT",
    when: "NEW.ended_how = 4",
};
/// The worker begins an attempt.
const BEGIN: Refused = Refused {
    table: "perennial_attempt_queue",
    event: "UPDATE",
    when: "NEW.state = 3",
};
/// The worker begins a workflow wake-up.
const WAKE_UP_BEGIN: Refused = Refused {
    table: "perennial_workflow_runs",
    event: "UPDATE",
    when: "NEW.wake_up_state = 2",
};
/// The worker ends a task run. The recovery writes another `ended_by`.
const END_BY_THE_WORKER: Refused = Refused {
    table: "perennial_task_run_ends",
    event: "INSERT",
    when: "NEW.ended_by = 1",
};

/// Which of the writes the server refuses.
#[derive(Debug, Clone, Copy)]
enum Refusals {
    First,
    Each,
}

impl Refused {
    /// Makes the server refuse these writes with the SQLSTATE `sqlstate`. A
    /// sequence counts them, because a refused write is rolled back.
    async fn install(&self, database: &TestDatabase, sqlstate: &str, refusals: Refusals) {
        let Self { table, event, when } = self;
        let last = match refusals {
            Refusals::First => 1,
            Refusals::Each => i64::MAX,
        };
        database
            .client()
            .batch_execute(&format!(
                "CREATE SEQUENCE public.test_refusals; \
                 CREATE FUNCTION public.test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN \
                     IF nextval('public.test_refusals') <= {last} THEN \
                         RAISE EXCEPTION 'the test refuses this write' USING ERRCODE = '{sqlstate}'; \
                     END IF; \
                     RETURN NEW; \
                 END $$; \
                 CREATE TRIGGER test_refuse BEFORE {event} ON perennial.{table} \
                     FOR EACH ROW WHEN ({when}) EXECUTE FUNCTION public.test_refuse()"
            ))
            .await
            .expect("install the trigger that refuses the writes");
    }
}

/// How the wake-ups of `run` ended, the first one first.
async fn wake_up_ends(database: &TestDatabase, run: Uuid) -> Vec<i16> {
    database
        .client()
        .query(
            "SELECT ended_how FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1 ORDER BY wake_up_generation",
            &[&run],
        )
        .await
        .expect("read the wake-ups")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

async fn quarantine_reason(database: &TestDatabase, run: Uuid) -> Option<i16> {
    database
        .client()
        .query_one(
            "SELECT quarantine_reason FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the run")
        .get(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_that_meets_a_deadlock_runs_again_and_its_run_completes() {
    for flow in [TASK_FLOW, GRAPH_FLOW] {
        let database = TestDatabase::create_empty().await;
        let runtime = runtime_on(&database).await;
        let run = start_flow(&runtime, flow).await;
        SUSPEND.install(&database, "40P01", Refusals::First).await;
        idle(&runtime).await;
        assert_eq!(
            workflow_state(&database, run).await,
            WorkflowRunState::Completed,
            "{flow}"
        );
        assert_eq!(
            wake_up_ends(&database, run).await.first(),
            Some(&SeatEndCode::DatabaseCallFailed.to_db_code()),
            "{flow}"
        );
        runtime.close().await.expect("close");
    }
}

/// The server refuses the end of the run in each wake-up, for a cause that
/// stays: the run is quarantined at the crash limit, which is three.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_whose_end_the_server_refuses_is_quarantined_at_the_crash_limit() {
    for flow in [TASK_FLOW, GRAPH_FLOW] {
        let database = TestDatabase::create_empty().await;
        let runtime = runtime_on(&database).await;
        let run = start_flow(&runtime, flow).await;
        RUN_END.install(&database, "23514", Refusals::Each).await;
        idle(&runtime).await;
        let _now = runtime
            .clock()
            .advance(PAST_THE_DELAYS)
            .await
            .expect("the clock moves over the delay after the second failure");
        idle(&runtime).await;
        assert_eq!(
            workflow_state(&database, run).await,
            WorkflowRunState::Quarantined,
            "{flow}"
        );
        assert_eq!(
            quarantine_reason(&database, run).await,
            Some(QuarantineReason::DatabaseStatementRefused.to_db_code()),
            "{flow}"
        );
        let ends = wake_up_ends(&database, run).await;
        let last_three = [
            SeatEndCode::DatabaseStatementRefused,
            SeatEndCode::DatabaseStatementRefused,
            SeatEndCode::QuarantinedWorkflowRun,
        ]
        .map(SeatEndCode::to_db_code);
        assert!(ends.ends_with(&last_three), "{flow}: {ends:?}");
        runtime.close().await.expect("close");
    }
}

/// Runs `runtime` until `began` is told, and drops the step that runs then.
async fn drop_the_step_after(runtime: &TestRuntime, began: &Notify) {
    tokio::select! {
        steps = idle(runtime) => panic!("the runtime went idle after {steps} steps"),
        () = began.notified() => {}
    }
}

/// A durable body whose first run tells `began` and does not end. Each run
/// counts in `runs`.
fn hangs_at_first(began: &Arc<Notify>, runs: &Arc<AtomicUsize>) -> Arc<dyn DurableBody> {
    let (began, runs) = (Arc::clone(began), Arc::clone(runs));
    durable(move |_ctx| {
        let (began, runs) = (Arc::clone(&began), Arc::clone(&runs));
        Box::pin(async move {
            if runs.fetch_add(1, Ordering::SeqCst) == 0 {
                began.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// A test can bound a run of the runtime with a timeout, which drops the step.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_whose_step_was_dropped_runs_again_at_the_next_step() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let (began, runs) = (Arc::new(Notify::new()), Arc::new(AtomicUsize::new(0)));
    runtime.deploy(code_of(TASK_FLOW, hangs_at_first(&began, &runs)));
    let run = start_flow(&runtime, TASK_FLOW).await;
    drop_the_step_after(&runtime, &began).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    runtime.close().await.expect("close");
}

/// The end of an attempt whose worker lost sight of it.
fn lost_with_its_worker() -> End {
    End::failed(SeatEndCode::WorkerLost, "ATTEMPT_LOST_WITH_WORKER")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attempt_whose_step_was_dropped_ends_as_lost_with_its_worker() {
    let database = TestDatabase::create_empty().await;
    let began = Arc::new(Notify::new());
    let told = Arc::clone(&began);
    let body = registered_async(AsyncBody(move || {
        let told = Arc::clone(&told);
        async move {
            told.notify_one();
            std::future::pending::<()>().await;
        }
    }));
    let inputs = definitions_with_echo(ExecutionMode::SharedAsync, LONG_TIMEOUT, body);
    let runtime = runtime_with(inputs, &database).await;
    let run = send_echo(&runtime, INPUT).await;
    drop_the_step_after(&runtime, &began).await;
    idle(&runtime).await;
    assert_eq!(end_of(&database, run).await, lost_with_its_worker());
    runtime.close().await.expect("close");
}

/// No send clears the refusal of the end, so the worker writes no end. It does
/// not fail the step, and the next one ends the attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attempt_whose_end_the_server_refuses_is_ended_by_the_next_step() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    END_BY_THE_WORKER
        .install(&database, "42501", Refusals::Each)
        .await;
    let run = send_echo(&runtime, INPUT).await;
    idle(&runtime).await;
    assert_eq!(end_of(&database, run).await, lost_with_its_worker());
    runtime.close().await.expect("close");
}

/// Whether `failure` is a failed claim turn whose cause may clear.
fn is_a_claim_that_may_clear(failure: &StepError) -> bool {
    matches!(
        failure,
        StepError::Engine {
            stage: "attempt claim",
            retryable: true,
            ..
        }
    )
}

/// The claim turn owns the failure of a begin, so the step answers it. The
/// claim is given back, and its attempt runs after the release delay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_whose_begin_is_refused_is_given_back_and_its_attempt_runs() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let run = send_echo(&runtime, INPUT).await;
    BEGIN.install(&database, "55P03", Refusals::First).await;
    let failed = runtime.run_until_idle(STEPS).await;
    assert!(
        matches!(
            &failed,
            Err(RunUntilIdleError::Step { cause: StepFailure::Engine(failure), .. })
                if is_a_claim_that_may_clear(failure)
        ),
        "{failed:?}"
    );
    let _now = runtime
        .clock()
        .advance(PAST_THE_DELAYS)
        .await
        .expect("the clock moves over the release delay");
    idle(&runtime).await;
    assert_eq!(end_of(&database, run).await, End::completed());
    runtime.close().await.expect("close");
}

/// The attempt turn of a step alone, so that an armed wire fault meets the
/// begin and no statement of another turn.
async fn attempt_turn(runtime: &TestRuntime) -> Result<StepWork, StepError> {
    let state = runtime.shared.engine.lock().await;
    let code = runtime.current_code();
    let stepper = Stepper {
        worker: &state.worker,
        code: &code,
        shared: &runtime.shared,
        app_facts: runtime.app.attempt_app_facts(),
    };
    stepper.attempt_turn().await
}

/// The begin commits, and its reply is lost. The next step sends the same begin
/// again, which gives the attempt to its body: no attempt is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attempt_whose_begin_lost_its_reply_runs_at_the_next_step() {
    let database = TestDatabase::create_empty().await;
    let proxy = TaskFaultProxy::start_for_url(database.url()).await;
    let runtime = TestRuntime::create(definitions(), &proxy.proxy_url_for(database.url()))
        .await
        .expect("the runtime opens through the proxy");
    let run = send_echo(&runtime, INPUT).await;
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(ONE_BEGUN));
    let failed = attempt_turn(&runtime).await;
    assert!(
        matches!(&failed, Err(failure) if is_a_claim_that_may_clear(failure)),
        "{failed:?}"
    );
    assert_eq!(proxy.fired().0, 1, "the begin lost its reply");
    idle(&runtime).await;
    assert_eq!(end_of(&database, run).await, End::completed());
    runtime.close().await.expect("close");
}

/// A clearable wake-up begin failure surfaces as a step error instead of
/// reporting idle while the wake-up stays claimed and unbegun; the next step
/// reconciles the claim and completes the workflow run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_whose_begin_fails_does_not_report_idle_and_completes_on_the_next_step() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let run = start_flow(&runtime, TASK_FLOW).await;
    WAKE_UP_BEGIN
        .install(&database, "40P01", Refusals::First)
        .await;
    let failed = runtime.run_until_idle(STEPS).await;
    assert!(
        matches!(
            &failed,
            Err(RunUntilIdleError::Step {
                cause: StepFailure::Engine(StepError::Engine {
                    stage: "wake-up claim",
                    retryable: true,
                    ..
                }),
                ..
            })
        ),
        "{failed:?}"
    );
    let fired: i64 = database
        .client()
        .query_one("SELECT last_value FROM public.test_refusals", &[])
        .await
        .expect("read refusal count")
        .get(0);
    assert_eq!(fired, 1, "wake-up begin trigger fired once");
    let queue_state: i16 = database
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read wake-up queue state")
        .get(0);
    assert_eq!(queue_state, 2, "wake-up stays claimed and unbegun");
    assert_ne!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    runtime.close().await.expect("close");
}
