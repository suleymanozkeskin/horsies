//! The calls that the body of an inline step makes on its app (`attempt.app`),
//! on real wake-ups: the typed and the wire entry, an async and a blocking
//! body, the setting that turns the creating calls off, and every operation on
//! the pool of one connection that an isolated child has.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use crate::client::operation_tests::wire_sends_test_support::{
    key, run_of, slot, task, task_item, whole, workflow_item,
};
use perennial_core_db::db::{ConnectionEnvironment, CorePool, Growth, KeptOpen};
use perennial_core_durable::durable::hosted_step_tests::{
    app_with, caller_send_request, count_rows, INLINE_TASK, SENT_TASK,
};
use perennial_core_durable::durable::tests::DurableFixture;
use perennial_core_durable::durable::{
    run_durable_wake_up, run_hosted_wake_up, DurableBodyError, DurableBodyResult,
    DurableRunOptions, DurableStepOutcome, DurableTurnOutcome, DurableWakeUpReport,
    InlineStepConfig,
};
use perennial_core_durable::host::{
    current_attempt, DurableBody, DurableBodyFuture, DurableContextHandle, HostedCode,
    InlineStepCall,
};
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::PostgresConfig;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks};
use perennial_core_model::refusal::{RunId, TaskRunId};
use perennial_core_operations::client_calls::attempt::{AttemptAppFacts, AttemptHandle, HeldFence};
use perennial_core_operations::operations::commands::test_kit::{seam_of, LostReplyHooks};
use perennial_core_operations::operations::reads::{
    ExpectedDefinition, PublicRunOrigin, PublicTaskRunLifecycle, PublicTaskRunState, ReadTaskState,
};
use perennial_core_operations::operations::sends::task_send::SendTask;
use perennial_core_operations::operations::wire::families::attempts::app::ATTEMPT_APP_NAMES;
use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;
use perennial_core_operations::operations::wire::operation::BuildFacts;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_operations::operations::{CallName, CallOrigin};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::SendItemOutcome;
use perennial_core_store::broker::pools::{CoreHandle, PoolProfile};
use perennial_core_store::broker::repeat::OutcomeUnknownTaskSend;
use perennial_core_store::test_support::registry_reads::end_the_deploy;
use perennial_core_store::workflow_engine::quarantine::{CodePlace, QuarantineDetail};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

const STEP_OUTPUT: &[u8] = b"{\"called\":true}";
const WAKE_UP_WAIT: Duration = Duration::from_secs(60);

/// The value that a run of `work.echo` declares in these tests.
const TASK_VALUE: &str = "progress";

/// The published value that `dur.parent` declares.
const WORKFLOW_VALUE: &str = "status";

/// The time that a call waits for a connection of the pool of one: a call that
/// waits for a connection that its own process holds fails after it.
const CHECKOUT_WAIT_SECONDS: u32 = 5;

/// A value that a body gives to its test.
type Kept<T> = Arc<Mutex<Option<T>>>;

/// The answer of a wire call, or its refusal record.
type Reply = Result<Value, Value>;

fn taken<T>(kept: &Kept<T>) -> Option<T> {
    kept.lock().expect("lock").take()
}

/// A task body that gives `script` the attempt of its scope and keeps what the
/// script gives.
struct Scripted<S, T> {
    script: S,
    kept: Kept<T>,
}

impl<S, F, T> Scripted<S, T>
where
    S: Fn(AttemptHandle) -> F + Send + Sync + 'static,
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    async fn run(&self) -> RawTaskResult {
        let attempt = current_attempt().expect("an inline step has an attempt in scope");
        let gave = (self.script)(attempt).await;
        *self.kept.lock().expect("lock") = Some(gave);
        RawTaskResult::Ok(ResultBlocks::from_vec(STEP_OUTPUT.to_vec()))
    }
}

impl<S, F, T> AsyncTaskFn for Scripted<S, T>
where
    S: Fn(AttemptHandle) -> F + Send + Sync + 'static,
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(self.run())
    }
}

impl<S, F, T> BlockingTaskFn for Scripted<S, T>
where
    S: Fn(AttemptHandle) -> F + Send + Sync + 'static,
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        tokio::runtime::Handle::current().block_on(self.run())
    }
}

/// How the body of the inline step is registered.
#[derive(Debug, Clone, Copy)]
enum BodyForm {
    Async,
    Blocking,
}

/// What a wake-up runs its inline step with: the pool of its child, the facts
/// of the client that serves the worker, and the fault seam of the calls.
struct StepHost {
    pool: Arc<CorePool>,
    options: DurableRunOptions,
    facts: BuildFacts,
    faults: FaultSeam,
}

impl StepHost {
    fn of(fx: &DurableFixture) -> StepHost {
        StepHost {
            pool: Arc::clone(&fx.pool),
            options: DurableRunOptions::for_test_url(fx.db.url()),
            facts: BuildFacts::of_test(),
            faults: FaultSeam::Production,
        }
    }
}

/// A durable body that runs the inline step, keeps how it ended, and
/// completes.
fn runs_the_step(ended: &Kept<DurableStepOutcome>) -> impl DurableBody {
    let ended = Arc::clone(ended);
    move |context: DurableContextHandle| -> DurableBodyFuture {
        let ended = Arc::clone(&ended);
        Box::pin(async move {
            let outcome = context
                .run_inline_step(InlineStepCall {
                    task_name: INLINE_TASK.to_owned(),
                    plain_input: b"{}".to_vec().into(),
                    config: InlineStepConfig::default(),
                    end_hooks: Vec::new(),
                })
                .await?;
            *ended.lock().expect("lock") = Some(outcome);
            Ok(DurableBodyResult::Completed(b"{}".to_vec()))
        })
    }
}

/// Runs the wake-up `begun` over a durable body whose one step is an inline
/// step with `script`, and gives what the script gave. A panic of the script
/// fails the step, and the test with the text of the panic.
async fn in_inline_step<S, F, T>(
    begun: &BegunWakeUp,
    host: StepHost,
    form: BodyForm,
    script: S,
) -> T
where
    S: Fn(AttemptHandle) -> F + Send + Sync + 'static,
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let kept = Kept::default();
    let body = Scripted {
        script,
        kept: Arc::clone(&kept),
    };
    let ended = Kept::default();
    let durable = runs_the_step(&ended);
    let report = run_scripted(begun, host, form, body, &durable).await;
    assert_eq!(
        taken(&ended),
        Some(DurableStepOutcome::Succeeded(STEP_OUTPUT.to_vec())),
        "{:?}",
        report.outcome
    );
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    taken(&kept).expect("the script ran to its end")
}

/// Runs the wake-up `begun` over the code `durable`, with `body` as the body of
/// its inline step.
async fn run_scripted<S, F, T>(
    begun: &BegunWakeUp,
    host: StepHost,
    form: BodyForm,
    body: Scripted<S, T>,
    durable: &dyn DurableBody,
) -> DurableWakeUpReport
where
    S: Fn(AttemptHandle) -> F + Send + Sync + 'static,
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let body = Arc::new(body);
    let metadata = TaskMetadata::default();
    let registered = match form {
        BodyForm::Async => RegisteredTask::Async {
            task: body,
            metadata,
        },
        BodyForm::Blocking => RegisteredTask::Blocking {
            task: body,
            metadata,
        },
    };
    let mut tasks = TaskRegistry::new();
    tasks
        .register(INLINE_TASK, registered)
        .expect("the task registers");
    let hosted = HostedCode {
        app_facts: AttemptAppFacts::of_worker(host.facts),
        faults: host.faults,
        ..HostedCode::of_test(app_with(tasks, BTreeMap::new()))
    };
    let run = Box::pin(run_hosted_wake_up(
        host.pool,
        StatementLog::Off,
        begun,
        &host.options,
        hosted,
        durable,
    ));
    tokio::time::timeout(WAKE_UP_WAIT, run)
        .await
        .expect("the wake-up ends within the wait of the test")
        .expect("the wake-up runs")
}

/// Starts a parent run and begins its first wake-up.
async fn begun_parent(fx: &DurableFixture) -> BegunWakeUp {
    let _run = fx.start_parent(b"{}").await;
    fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await
}

/// The task run of the inline step that `attempt` belongs to.
fn step_run_of(attempt: &AttemptHandle) -> Uuid {
    let HeldFence::Here(CallOrigin::InlineStep(fence)) = attempt.fence() else {
        panic!(
            "an inline step holds the fence of its step, got {:?}",
            attempt.fence()
        );
    };
    fence.step_task_run.uuid()
}

/// The reply of the wire call `op` of `attempt`.
async fn called(attempt: &AttemptHandle, op: &str, args: Value, values: &[u8]) -> Reply {
    let call = WireCall {
        meta: serde_json::to_vec(&json!({ "op": op, "args": args })).expect("the call writes"),
        values: values.to_vec(),
    };
    match attempt.run_wire(call, ClientFamily::Rust).await {
        WireReply::Answered { meta, .. } => {
            let document: Value = serde_json::from_slice(&meta).expect("the answer is JSON");
            Ok(document["answer"].clone())
        }
        WireReply::Refused { meta } => {
            Err(serde_json::from_slice(&meta).expect("the record is JSON"))
        }
    }
}

/// The arguments of a send of `work.echo` with the input `{}`.
fn send_args() -> Value {
    json!({ "task": task(SENT_TASK), "item": task_item(whole(b"{}")) })
}

// ---------------------------------------------------------------------------
// A send and a state read
// ---------------------------------------------------------------------------

/// The task run that a step sent, as the typed calls of the step gave it.
struct SentRun {
    step_run: Uuid,
    sent: Uuid,
    state: PublicTaskRunState,
}

async fn send_and_read_typed(attempt: AttemptHandle) -> SentRun {
    let request = caller_send_request(SENT_TASK, "{}", 14, CallerDatabaseWire::Engine).call;
    let sent = attempt
        .run_app::<SendTask>(request)
        .await
        .expect("the send of the step is answered");
    let SendItemOutcome::Sent { task_run_id, .. } = sent.item else {
        panic!("the send of the step makes a run, got {:?}", sent.item);
    };
    let state = attempt
        .run_app::<ReadTaskState>(ReadTaskState {
            run: TaskRunId::new(task_run_id),
            expected: ExpectedDefinition::Any,
        })
        .await
        .expect("the state read of the step is answered");
    SentRun {
        step_run: step_run_of(&attempt),
        sent: task_run_id,
        state,
    }
}

/// An inline step sends a task and reads its state with the typed calls of
/// `attempt.app`. The task run of the step is the one that sent the run.
#[tokio::test]
async fn an_inline_step_sends_a_task_and_reads_its_state_with_typed_calls() {
    let fx = DurableFixture::new().await;
    let begun = begun_parent(&fx).await;
    let seen = in_inline_step(
        &begun,
        StepHost::of(&fx),
        BodyForm::Async,
        send_and_read_typed,
    )
    .await;
    assert_eq!(seen.state.run.task_run_id, seen.sent);
    assert_eq!(seen.state.run.task_name, SENT_TASK);
    assert_eq!(
        seen.state.run.origin,
        PublicRunOrigin::SentByRun {
            run: RunId::Task(TaskRunId::new(seen.step_run)),
            step: None,
        }
    );
    assert!(
        matches!(seen.state.state, PublicTaskRunLifecycle::Live(_)),
        "{:?}",
        seen.state.state
    );
}

/// The step run, the run that it sent, and the state answer, on the wire.
async fn send_and_read_on_the_wire(attempt: AttemptHandle) -> (Uuid, Uuid, Value) {
    let sent = called(&attempt, "send_task", send_args(), b"{}")
        .await
        .expect("the send of the step is answered");
    let sent = run_of(&sent["item"]);
    let state = called(
        &attempt,
        "read_task_state",
        json!({ "run": sent.to_string(), "expected": null }),
        &[],
    )
    .await
    .expect("the state read of the step is answered");
    (step_run_of(&attempt), sent, state)
}

/// The wire calls of `attempt.app` do the same in an async body and in a
/// blocking body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_step_sends_a_task_and_reads_its_state_with_wire_calls() {
    for form in [BodyForm::Async, BodyForm::Blocking] {
        let fx = DurableFixture::new().await;
        let begun = begun_parent(&fx).await;
        let (step_run, sent, state) =
            in_inline_step(&begun, StepHost::of(&fx), form, send_and_read_on_the_wire).await;
        assert_eq!(
            state["run"]["task_run_id"],
            json!(sent.to_string()),
            "{form:?}"
        );
        assert_eq!(state["state"]["kind"], "live", "{form:?}: {state}");
        let origin = &state["run"]["origin"];
        assert_eq!(origin["kind"], "sent_by_run", "{form:?}: {origin}");
        assert_eq!(
            origin["run"],
            json!({ "kind": "task", "id": step_run.to_string() }),
            "{form:?}"
        );
        assert_eq!(origin["step"], Value::Null, "{form:?}");
    }
}

// ---------------------------------------------------------------------------
// The setting that turns the creating calls off
// ---------------------------------------------------------------------------

/// The arguments of a start of `dur.child` with the input `{}`.
fn start_args() -> Value {
    json!({ "workflow": child_workflow(), "item": workflow_item(whole(b"{}")) })
}

fn child_workflow() -> Value {
    json!({ "name": "dur.child", "version": 1, "form": { "kind": "durable_function" } })
}

/// The arguments of a signal `approval` to a keyed run of `dur.child`, or its
/// start. The value bytes are the input `{}` and the payload `{}`.
fn signal_or_start_args() -> Value {
    let mut item = workflow_item(slot(0, 2));
    item["key"] = key("the-child");
    let mut signal = approval(&slot(2, 2));
    signal["dedup_key"] = json!("the-approval");
    json!({ "workflow": child_workflow(), "item": item, "signal": signal })
}

fn approval(payload: &Value) -> Value {
    json!({ "name": "approval", "payload": payload, "match_key": { "declared": "NOT_TAKEN", "key": null }, "dedup_key": null })
}

/// The calls that create a run, each with its arguments and its value bytes.
fn creating_calls() -> [(&'static str, Value, &'static [u8]); 5] {
    let one_task = json!({ "task": task(SENT_TASK), "items": [task_item(whole(b"{}"))] });
    let one_workflow = json!({
        "workflow": child_workflow(),
        "items": [workflow_item(whole(b"{}"))],
    });
    [
        ("send_task", send_args(), b"{}"),
        ("send_task_batch", one_task, b"{}"),
        ("start_workflow", start_args(), b"{}"),
        ("start_workflow_batch", one_workflow, b"{}"),
        ("signal_or_start_workflow", signal_or_start_args(), b"{}{}"),
    ]
}

/// The replies of the calls of one body, in order.
#[derive(Default)]
struct Replies(Vec<(&'static str, Reply)>);

impl Replies {
    /// Makes the call `op` and keeps its reply.
    async fn call(
        &mut self,
        attempt: &AttemptHandle,
        op: &'static str,
        args: Value,
        values: &[u8],
    ) {
        let reply = called(attempt, op, args, values).await;
        self.0.push((op, reply));
    }
}

/// What the creating calls and then a read of the state of the step came back
/// with.
async fn create_and_read(attempt: AttemptHandle) -> (Replies, Reply) {
    let mut creating = Replies::default();
    for (op, args, values) in creating_calls() {
        creating.call(&attempt, op, args, values).await;
    }
    let own = json!({ "run": step_run_of(&attempt).to_string(), "expected": null });
    let state = called(&attempt, "read_task_state", own, &[]).await;
    (creating, state)
}

/// A client with its sends and starts turned off refuses the creating calls of
/// an inline step too, and no run is made. A read is answered.
#[tokio::test]
async fn an_inline_step_creates_no_run_when_the_sends_and_starts_are_turned_off() {
    let fx = DurableFixture::new().await;
    let begun = begun_parent(&fx).await;
    let host = StepHost {
        facts: BuildFacts {
            sends_and_starts: SendsAndStarts::TurnedOff,
            ..BuildFacts::of_test()
        },
        ..StepHost::of(&fx)
    };
    let (Replies(creating), state) =
        in_inline_step(&begun, host, BodyForm::Async, create_and_read).await;
    for (op, reply) in creating {
        let record = reply.expect_err(op);
        assert_eq!(
            record["code"], "SENDS_AND_STARTS_TURNED_OFF",
            "{op}: {record}"
        );
    }
    let state = state.expect("the state read is answered");
    assert_eq!(state["state"]["kind"], "live", "{state}");
    let runs = |table: &str| format!("SELECT count(*) FROM perennial.{table}");
    assert_eq!(
        count_rows(&fx, &runs("perennial_task_runs")).await,
        1,
        "the run of the step"
    );
    assert_eq!(
        count_rows(&fx, &runs("perennial_workflow_runs")).await,
        1,
        "the parent run"
    );
}

// ---------------------------------------------------------------------------
// Every operation on a pool of one connection
// ---------------------------------------------------------------------------

/// The pool of an isolated child: one connection. The handle keeps it open. Its
/// notice pump is held, so only the wake-up and the calls of the step use it.
fn pool_of_one(fx: &DurableFixture) -> (CoreHandle, StepHost) {
    let config = PostgresConfig {
        pool_timeout: perennial_core_model::manifest::WholeMicroseconds::from_secs(
            CHECKOUT_WAIT_SECONDS,
        ),
        ..PostgresConfig::from_database_url(fx.db.url()).with_exact_pool(NonZeroU32::MIN)
    };
    let profile = PoolProfile::Child {
        kept_open: KeptOpen::NoConnections,
        growth: Growth::AtOnce,
        check: false,
    };
    let handle =
        CoreHandle::open_with_environment(&config, profile, ConnectionEnvironment::isolated())
            .expect("the settings of the pool are accepted");
    let pools = handle.pools().expect("the pool opens");
    pools.hold_the_pump_for_test();
    let host = StepHost {
        pool: pools.pools().main_shared(),
        options: DurableRunOptions {
            notice_pump: pools,
            ..DurableRunOptions::for_test_url(fx.db.url())
        },
        ..StepHost::of(fx)
    };
    (handle, host)
}

/// The workflow runs that the commands of the script act on: one for each
/// command that ends or moves its run.
#[derive(Clone)]
struct Targets {
    signalled: Uuid,
    paused: Uuid,
    asked_to_end: Uuid,
    moved: Uuid,
    failed: Uuid,
    cancelled: Uuid,
    quarantined: Uuid,
    quarantine: i64,
}

/// A run that its wake-up quarantined, and the number of its quarantine.
async fn quarantined_run(fx: &DurableFixture) -> (Uuid, i64) {
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |_context| {
            Box::pin(async {
                Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
                    CodePlace::DurableFunctionBody,
                    "a run to unblock",
                )))
            })
        },
    )
    .await
    .expect("the wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Quarantined { .. }),
        "{:?}",
        report.outcome
    );
    let quarantine = fx
        .db
        .client()
        .query_one(
            "SELECT quarantine_event_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the run is there")
        .get(0);
    (run, quarantine)
}

/// The begun wake-up of a parent run, and the targets of the commands. No
/// other wake-up is claimable when the parent is claimed.
async fn parent_and_targets(fx: &DurableFixture) -> (BegunWakeUp, Targets) {
    let (quarantined, quarantine) = quarantined_run(fx).await;
    let begun = begun_parent(fx).await;
    let targets = Targets {
        signalled: fx.start_parent(b"{}").await,
        paused: fx.start_parent(b"{}").await,
        asked_to_end: fx.start_parent(b"{}").await,
        moved: fx.start_parent(b"{}").await,
        failed: fx.start_parent(b"{}").await,
        cancelled: fx.start_parent(b"{}").await,
        quarantined,
        quarantine,
    };
    (begun, targets)
}

/// Declares the published value [`TASK_VALUE`] of `work.echo`.
async fn declare_the_task_value(fx: &DurableFixture) {
    let declared = fx
        .db
        .client()
        .execute(
            "INSERT INTO perennial.perennial_value_names \
                 (value_name_id, workflow_id, task_name_id, owner_kind, name) \
             SELECT (SELECT coalesce(max(value_name_id), 0) + 1 \
                     FROM perennial.perennial_value_names), \
                    NULL, task_name_id, 1, $2 \
             FROM perennial.perennial_task_names WHERE name = $1",
            &[&SENT_TASK, &TASK_VALUE],
        )
        .await
        .expect("the value is declared");
    assert_eq!(declared, 1);
}

/// Sends a task whose reply is lost, and repairs the lost call with `repeat`.
/// Gives the run of the send.
async fn send_and_repeat(attempt: &AttemptHandle, replies: &mut Replies) -> Uuid {
    let lost = called(attempt, "send_task", send_args(), b"{}")
        .await
        .expect_err("the reply of the first send is lost");
    let text = lost["lost_call"]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("the lost send has the text of its call: {lost}"))
        .to_owned();
    let args = json!({ "lost": whole(text.as_bytes()) });
    let repaired = called(attempt, "repeat", args, text.as_bytes())
        .await
        .expect("the repeat is answered");
    let sent = run_of(&repaired["repaired"]["answer"]["item"]);
    replies.0.push(("repeat", Ok(repaired)));
    sent
}

/// The arguments of a send of `work.echo` that names no priority and no retention.
fn send_with_left_out_options() -> Value {
    let mut item = task_item(whole(b"{}"));
    item["priority"] = Value::Null;
    item["retention"] = Value::Null;
    json!({ "task": task(SENT_TASK), "item": item })
}

/// A step sends a task once, so that its pool knows the defaults of the task. A deploy
/// changes the priority of each queue. The step sends again, and the reply of that send
/// is lost. Gives the text of the lost call.
async fn send_lost_after_a_deploy(
    attempt: AttemptHandle,
    hooks: Arc<LostReplyHooks>,
    url: String,
) -> String {
    let _knows_the_defaults = called(&attempt, "send_task", send_with_left_out_options(), b"{}")
        .await
        .expect("the first send of the step is answered");
    let deploy = perennial_core_store::test_support::connect(&url).await;
    let changed = deploy
        .execute(
            "UPDATE perennial.perennial_queues SET priority = priority + 1",
            &[],
        )
        .await
        .expect("the deploy of the priority");
    assert!(changed >= 1, "the deploy changed a queue");
    end_the_deploy(&deploy).await;
    hooks.arm(CallName::Send);
    let lost = called(&attempt, "send_task", send_with_left_out_options(), b"{}")
        .await
        .expect_err("the reply of the send is lost");
    lost["lost_call"]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("the lost send has the text of its call: {lost}"))
        .to_owned()
}

/// A send of an attempt is built with a read of the registry, and it writes the options
/// that its lost call record names. So after a deploy that changed the priority of the
/// queue, the record of a lost send names the priority that its run has: a repeat of
/// that record looks for the run that the send wrote.
#[tokio::test]
async fn the_lost_call_record_of_a_send_of_a_step_names_the_priority_of_its_run_after_a_deploy() {
    let fx = DurableFixture::new().await;
    let begun = begun_parent(&fx).await;
    let hooks = Arc::new(LostReplyHooks::default());
    let host = StepHost {
        faults: seam_of(&hooks),
        ..StepHost::of(&fx)
    };
    let url = fx.db.url().to_owned();
    let script = move |attempt: AttemptHandle| {
        send_lost_after_a_deploy(attempt, Arc::clone(&hooks), url.clone())
    };

    let text = in_inline_step(&begun, host, BodyForm::Async, script).await;

    let recorded = OutcomeUnknownTaskSend::parse(&text)
        .expect("the text of a lost send")
        .send;
    let stored: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT priority FROM perennial.perennial_task_runs WHERE id = $1",
            &[&recorded.task_run_id],
        )
        .await
        .expect("the run of the lost send is written")
        .get(0);
    assert_eq!(
        recorded.priority, stored,
        "the record names another priority than the run has"
    );
}

/// Calls each operation of `attempt.app`: the creating calls, the calls on the
/// task run that a send made, and the calls on `targets`.
async fn every_operation(attempt: AttemptHandle, targets: Targets) -> Replies {
    let mut replies = Replies::default();
    let sent = send_and_repeat(&attempt, &mut replies).await;
    for (op, args, values) in creating_calls() {
        replies.call(&attempt, op, args, values).await;
    }
    let of_sent = json!({ "run": sent.to_string(), "expected": null });
    let mut value_of_sent = of_sent.clone();
    value_of_sent["value"] = json!(TASK_VALUE);
    let cancel = json!({
        "run": sent.to_string(), "scope": "STOP_IF_RUNNING", "reason": "the step stops it",
    });
    for (op, args) in [
        ("read_task_state", of_sent),
        ("read_task_published", value_of_sent),
        ("cancel_task_run", cancel),
    ] {
        replies.call(&attempt, op, args, &[]).await;
    }
    let signal = json!({
        "run": targets.signalled.to_string(),
        "workflow": "dur.parent",
        "form": "DURABLE_FUNCTION",
        "signal": approval(&slot(0, 2)),
    });
    replies
        .call(&attempt, "signal_workflow", signal, b"{}")
        .await;
    for (op, args) in calls_on(&targets) {
        replies.call(&attempt, op, args, &[]).await;
    }
    replies
}

/// The reads of a workflow run and the commands on workflow runs, with their
/// arguments.
fn calls_on(targets: &Targets) -> [(&'static str, Value); 10] {
    const REASON: &str = "a call of a step";
    let on = |run: Uuid| json!({ "form": "ANY", "run": run.to_string(), "reason": REASON });
    let ending = |run: Uuid| {
        json!({ "form": "ANY",
            "run": run.to_string(), "running_steps": "STOP_RUNNING_STEPS", "reason": REASON,
        })
    };
    let read = json!({
        "run": targets.signalled.to_string(), "expected": null, "form": "ANY",
    });
    let mut value = read.clone();
    value["value"] = json!(WORKFLOW_VALUE);
    let mut end_request = on(targets.asked_to_end);
    end_request["window"] = json!(60_000_000);
    let mut to_version = on(targets.moved);
    to_version["version"] = json!(2);
    let mut unblock = on(targets.quarantined);
    unblock["quarantine"] = json!(targets.quarantine.to_string());
    [
        ("read_workflow_state", read),
        (
            "read_workflow_definition",
            json!({ "run": targets.signalled.to_string() }),
        ),
        ("read_workflow_published", value),
        ("pause_workflow_run", on(targets.paused)),
        ("resume_workflow_run", on(targets.paused)),
        ("request_workflow_end", end_request),
        ("move_workflow_to_version", to_version),
        ("unblock_workflow_run", unblock),
        ("fail_workflow_run", ending(targets.failed)),
        ("cancel_workflow_run", ending(targets.cancelled)),
    ]
}

/// The wake-up holds no connection while the body of its inline step runs, and
/// no operation of `attempt.app` needs two: on a pool of one connection each of
/// them is answered. A call that needs a second connection waits
/// [`CHECKOUT_WAIT_SECONDS`] and is refused.
#[tokio::test]
async fn every_call_of_an_inline_step_is_answered_on_a_pool_of_one_connection() {
    let fx = DurableFixture::new().await;
    declare_the_task_value(&fx).await;
    let (begun, targets) = parent_and_targets(&fx).await;
    let (_handle, host) = pool_of_one(&fx);
    let hooks = Arc::new(LostReplyHooks::default());
    hooks.arm(CallName::Send);
    let host = StepHost {
        faults: seam_of(&hooks),
        ..host
    };
    let pool = Arc::clone(&host.pool);
    let script = move |attempt: AttemptHandle| {
        let (pool, targets) = (Arc::clone(&pool), targets.clone());
        async move {
            let at_start = pool.status();
            (at_start, every_operation(attempt, targets).await)
        }
    };
    let (at_start, Replies(replies)) = in_inline_step(&begun, host, BodyForm::Async, script).await;
    assert_eq!(
        (at_start.max_size, at_start.idle),
        (1, at_start.open),
        "the wake-up holds a connection while the body runs: {at_start:?}"
    );
    for (op, reply) in &replies {
        assert!(reply.is_ok(), "{op}: {reply:?}");
    }
    let answered: BTreeSet<&str> = replies.iter().map(|(op, _)| *op).collect();
    let operations: BTreeSet<&str> = ATTEMPT_APP_NAMES.iter().copied().collect();
    assert_eq!(answered, operations);
}

// ---------------------------------------------------------------------------
// Calls after the attempt of the step ended
// ---------------------------------------------------------------------------

/// Keeps the handle of the attempt, as a thread does that outlives its step.
async fn keep_the_handle(attempt: AttemptHandle) -> AttemptHandle {
    attempt
}

/// The rows that a call of `attempt.app` can write: the task runs, the workflow
/// runs, the signals and the commands of the database.
async fn written_rows(fx: &DurableFixture) -> [i64; 4] {
    let mut counts = [0; 4];
    for (count, table) in counts.iter_mut().zip([
        "perennial_task_runs",
        "perennial_workflow_runs",
        "perennial_workflow_run_signals",
        "perennial_operator_commands",
    ]) {
        *count = count_rows(fx, &format!("SELECT count(*) FROM perennial.{table}")).await;
    }
    counts
}

/// Asserts that `reply` is the refusal of a call whose attempt lost its claim.
fn assert_late(op: &str, reply: Reply) {
    let record = reply.expect_err(op);
    assert_eq!(record["code"], "ATTEMPT_LOST_CLAIM", "{op}: {record}");
    assert_eq!(record["retry"], "NEVER", "{op}: {record}");
}

/// The writing calls of `attempt.app` on `targets`, each with its arguments and
/// its value bytes. A resume is not one of them here: its run is not paused, so
/// it has nothing to write.
fn writing_calls(targets: &Targets) -> Vec<(&'static str, Value, &'static [u8])> {
    let signal = json!({
        "run": targets.signalled.to_string(),
        "workflow": "dur.parent",
        "form": "DURABLE_FUNCTION",
        "signal": approval(&slot(0, 2)),
    });
    let commands = calls_on(targets)
        .into_iter()
        .filter(|(op, _)| !op.starts_with("read_") && *op != "resume_workflow_run")
        .map(|(op, args)| (op, args, b"".as_slice()));
    creating_calls()
        .into_iter()
        .chain([("signal_workflow", signal, b"{}".as_slice())])
        .chain(commands)
        .collect()
}

/// A call that is made with the attempt of a step whose wake-up ended writes
/// nothing and answers `ATTEMPT_LOST_CLAIM`, whichever call it is. A read is
/// answered.
#[tokio::test]
async fn each_writing_call_of_an_inline_step_that_ended_is_refused_and_writes_nothing() {
    let fx = DurableFixture::new().await;
    let (begun, targets) = parent_and_targets(&fx).await;
    let late = in_inline_step(&begun, StepHost::of(&fx), BodyForm::Async, keep_the_handle).await;
    let before = written_rows(&fx).await;

    for (op, args, values) in writing_calls(&targets) {
        assert_late(op, called(&late, op, args, values).await);
    }
    let own = json!({ "run": step_run_of(&late).to_string(), "expected": null });
    let state = called(&late, "read_task_state", own, &[]).await;

    assert_eq!(written_rows(&fx).await, before, "no late call wrote a row");
    assert!(state.is_ok(), "a read has no claim: {state:?}");
}

/// The wake-up goes on after its step ended, and it still holds its claim. The
/// attempt of the step does not: its call writes nothing.
#[tokio::test]
async fn a_call_of_an_ended_inline_step_is_refused_while_its_wake_up_goes_on() {
    let fx = DurableFixture::new().await;
    let begun = begun_parent(&fx).await;
    let kept: Kept<AttemptHandle> = Kept::default();
    let late_reply: Kept<Reply> = Kept::default();
    let body = Scripted {
        script: keep_the_handle,
        kept: Arc::clone(&kept),
    };
    let (of_step, of_call) = (Arc::clone(&kept), Arc::clone(&late_reply));
    let durable = move |context: DurableContextHandle| -> DurableBodyFuture {
        let (of_step, of_call) = (Arc::clone(&of_step), Arc::clone(&of_call));
        Box::pin(async move {
            let _outcome = context
                .run_inline_step(InlineStepCall {
                    task_name: INLINE_TASK.to_owned(),
                    plain_input: b"{}".to_vec().into(),
                    config: InlineStepConfig::default(),
                    end_hooks: Vec::new(),
                })
                .await?;
            let late = taken(&of_step).expect("the step kept its handle");
            let reply = called(&late, "send_task", send_args(), b"{}").await;
            *of_call.lock().expect("lock") = Some(reply);
            Ok(DurableBodyResult::Completed(b"{}".to_vec()))
        })
    };

    let report = run_scripted(&begun, StepHost::of(&fx), BodyForm::Async, body, &durable).await;

    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_late(
        "send_task",
        taken(&late_reply).expect("the code made the late call"),
    );
    assert_eq!(
        count_rows(&fx, "SELECT count(*) FROM perennial.perennial_task_runs").await,
        1,
        "the run of the step"
    );
}
