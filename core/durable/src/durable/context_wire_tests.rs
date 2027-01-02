//! The wire form of the context calls on real wake-ups: bodies that post only
//! wire calls (`dispatch_wire_bytes`) to the handle, as a Python or TypeScript
//! bridge does, against the same bodies over the typed methods.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use super::database_step::DatabaseStepTx;
use super::host_contract_tests::or_pend;
use super::tests::DurableFixture;
use super::waits::{WaitMember, WaitUntil};
use super::{
    run_hosted_wake_up, DurableBodyResult, DurableRunOptions, DurableSleepRequest,
    DurableTaskRequest, DurableTurnOutcome, DurableWakeUpReport,
};
use crate::host::{
    AppCode, AppCodeParts, DatabaseStepBody, DatabaseStepFuture, DurableBody, DurableBodyFuture,
    DurableContextHandle, HostedCode, StepConnection, StepConnectionOpened,
};
use perennial_core_model::catalog::{CodeEnum, InvalidCallCode, QuarantineReason};
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::refusal::{DefectCauseCode, RegisteredName};
use perennial_core_model::wire::write::WireOut;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::signals::EndRequestValidationError;
use perennial_core_store::workflow_engine::stored_run::{DurableStepKind, DurableStepState};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

const ECHO_TASK: &str = "work.echo";
const DATABASE_TASK: &str = "work.db";
pub(super) const SLEEP_MICROS: i64 = 60_000_000;
const WAIT_UNTIL_MICROS: i64 = 3_600_000_000;
const WAKE_UP_WAIT: Duration = Duration::from_secs(30);

/// The value area of a wire call that a test builds: each slot appends its
/// bytes.
struct CallBytes {
    out: WireOut,
}

impl CallBytes {
    fn new() -> Self {
        Self {
            out: WireOut::new(),
        }
    }

    fn slot(&mut self, bytes: &[u8]) -> Value {
        self.out.slot(bytes)
    }

    fn call(self, meta: &Value) -> WireCall {
        WireCall {
            meta: serde_json::to_vec(meta).expect("the metadata writes"),
            values: self.out.into_values(),
        }
    }
}

/// A wire call with no value slot.
fn plain_call(meta: &Value) -> WireCall {
    CallBytes::new().call(meta)
}

/// What a wire reply said: the answer with each slot replaced by its bytes, or
/// the record of a reply that did not answer.
#[derive(Debug, Clone, PartialEq)]
enum Heard {
    Answer(Value),
    Unanswered(Value),
}

fn heard(reply: WireReply) -> Heard {
    match reply {
        WireReply::Answered { meta, values } => {
            let document: Value = serde_json::from_slice(&meta).expect("the answer is JSON");
            Heard::Answer(with_slot_bytes(&document["answer"], &values))
        }
        WireReply::Refused { meta } => {
            Heard::Unanswered(serde_json::from_slice(&meta).expect("the record is JSON"))
        }
    }
}

fn is_slot(members: &serde_json::Map<String, Value>) -> bool {
    members.len() == 2 && members.contains_key("offset") && members.contains_key("length")
}

/// `value` with each slot `{"offset", "length"}` replaced by `{"bytes": [...]}`.
fn with_slot_bytes(value: &Value, values: &[u8]) -> Value {
    match value {
        Value::Object(members) if is_slot(members) => {
            let at = |name: &str| {
                usize::try_from(members[name].as_u64().expect("a number")).expect("fits")
            };
            let (offset, length) = (at("offset"), at("length"));
            json!({ "bytes": values[offset..offset + length].to_vec() })
        }
        Value::Object(members) => Value::Object(
            members
                .iter()
                .map(|(name, member)| (name.clone(), with_slot_bytes(member, values)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| with_slot_bytes(item, values))
                .collect(),
        ),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => value.clone(),
    }
}

/// The answer of a reply that the test expects to answer.
fn answer(reply: WireReply) -> Value {
    match heard(reply) {
        Heard::Answer(answer) => answer,
        Heard::Unanswered(record) => panic!("the call did not answer: {record}"),
    }
}

/// The answer of a call, or `None` when the call suspended.
async fn ask(ctx: &DurableContextHandle, call: WireCall) -> Option<Value> {
    match heard(ctx.dispatch_wire_bytes(call).await) {
        Heard::Answer(answer) => Some(answer),
        Heard::Unanswered(record) if record["reply"] == "suspended" => None,
        Heard::Unanswered(record) => panic!("the call neither answered nor suspended: {record}"),
    }
}

pub(super) fn app_with_database_steps(
    steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>,
) -> Arc<AppCode> {
    Arc::new(AppCode::new(AppCodeParts {
        tasks: TaskRegistry::new(),
        database_steps: steps,
        workflows: crate::host::WorkflowCode::new(),
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    }))
}

pub(super) async fn run_with(
    fx: &DurableFixture,
    code: &Arc<AppCode>,
    body: &dyn DurableBody,
) -> DurableWakeUpReport {
    let begun: BegunWakeUp = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let run = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        HostedCode::of_test(Arc::clone(code)),
        body,
    );
    tokio::time::timeout(WAKE_UP_WAIT, run)
        .await
        .expect("the wake-up ends within the wait of the test")
        .expect("the wake-up runs")
}

/// The journal of `run`: `(step, kind, state)` in step order.
async fn journal(fx: &DurableFixture, run: Uuid) -> Vec<(i32, i16, i16)> {
    fx.db
        .client()
        .query(
            "SELECT step_seq, kind, state FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the journal")
        .iter()
        .map(|row| (row.get("step_seq"), row.get("kind"), row.get("state")))
        .collect()
}

/// Moves the test clock past the end of [`SLEEP_MICROS`].
pub(super) async fn advance_past_the_sleep(fx: &DurableFixture) {
    let _row = fx
        .db
        .client()
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
            &[],
        )
        .await
        .expect("the test clock advances");
}

/// Runs the three wake-ups of the journal body: to the sleep, to the wait, to
/// the end.
async fn run_three_wake_ups(
    fx: &DurableFixture,
    body: &dyn DurableBody,
) -> Vec<DurableTurnOutcome> {
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let first = run_with(fx, &code, body).await;
    advance_past_the_sleep(fx).await;
    let second = run_with(fx, &code, body).await;
    let _echo = fx.complete_one_queued_task(b"\"echoed\"").await;
    let third = run_with(fx, &code, body).await;
    vec![first.outcome, second.outcome, third.outcome]
}

/// The typed body: starts a step, sleeps, records, publishes, reads the time
/// and a new id, waits for the step and finishes.
fn typed_body(ctx: DurableContextHandle) -> DurableBodyFuture {
    Box::pin(async move {
        let handle = ctx
            .start_step(DurableTaskRequest::new(ECHO_TASK, b"1".to_vec()))
            .await?;
        ctx.sleep(DurableSleepRequest::after(Duration::from_micros(
            SLEEP_MICROS.unsigned_abs(),
        )))
        .await?;
        let _seed = ctx.record(|| b"\"seed\"".to_vec()).await?;
        ctx.publish("status".to_owned(), b"\"s\"".to_vec()).await?;
        let _now = ctx.now().await?;
        let _id = ctx.new_id().await?;
        let until = WaitUntil::Bound(GraphTimerTarget::AfterDuration {
            duration_micros: WAIT_UNTIL_MICROS,
        });
        let _ended = ctx
            .wait_first(vec![WaitMember::Step(handle)], until)
            .await?;
        Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
    })
}

fn start_echo_call() -> WireCall {
    let mut bytes = CallBytes::new();
    let input = bytes.slot(b"1");
    bytes.call(&json!({
        "call": "start_step",
        "task_name": ECHO_TASK,
        "plain_input": {"kind": "json", "value": input},
        "end_hooks": [],
    }))
}

/// Records the seed: a new step asks for the compute and the host finishes it;
/// a replay answers the recorded value. Gives the outcome of the value.
async fn record_seed(ctx: &DurableContextHandle) -> Option<Value> {
    let begun = ask(ctx, plain_call(&json!({"call": "record_begin"}))).await?;
    match begun["kind"].as_str() {
        Some("recorded") => Some(begun["outcome"].clone()),
        Some("compute_now") => {
            let mut bytes = CallBytes::new();
            let value = bytes.slot(b"\"seed\"");
            let finish = bytes.call(&json!({
                "call": "record_finish",
                "slot": begun["slot"],
                "computed": {"kind": "value", "value": value},
            }));
            ask(ctx, finish).await
        }
        Some(_) | None => panic!("record_begin answered {begun}"),
    }
}

fn publish_call() -> WireCall {
    let mut bytes = CallBytes::new();
    let value = bytes.slot(b"\"s\"");
    bytes.call(&json!({"call": "publish", "name": "status", "plain_value": value}))
}

fn wait_for_call(handle: &Value) -> WireCall {
    plain_call(&json!({
        "call": "wait_first",
        "members": [{"kind": "step", "handle": handle}],
        "until": {
            "kind": "bound",
            "target": {"kind": "after_duration", "duration_micros": WAIT_UNTIL_MICROS},
        },
        "others": "LET_RUN",
    }))
}

/// The calls of the wire body up to its wait, each answer noted.
async fn wire_calls_before_the_wait(
    ctx: &DurableContextHandle,
    note: &(dyn Fn(Value) + Sync),
) -> Option<Value> {
    let handle = ask(ctx, start_echo_call()).await?;
    note(handle.clone());
    let sleep = json!({
        "call": "sleep",
        "target": {"kind": "after_duration", "duration_micros": SLEEP_MICROS},
    });
    note(ask(ctx, plain_call(&sleep)).await?);
    note(record_seed(ctx).await?);
    note(ask(ctx, publish_call()).await?);
    note(ask(ctx, plain_call(&json!({"call": "now"}))).await?);
    note(ask(ctx, plain_call(&json!({"call": "new_id"}))).await?);
    Some(handle)
}

/// The answers that each wake-up of the wire body heard, in call order.
type HeardByWakeUp = Arc<Mutex<Vec<Vec<Value>>>>;

/// The same body as [`typed_body`], through wire calls only. A suspended
/// call leaves the body pending, as the TypeScript bridge does.
fn wire_body(heard_by_wake_up: HeardByWakeUp) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let heard_by_wake_up = Arc::clone(&heard_by_wake_up);
        Box::pin(async move {
            heard_by_wake_up.lock().expect("lock").push(Vec::new());
            let note = |value: Value| {
                let mut wake_ups = heard_by_wake_up.lock().expect("lock");
                wake_ups.last_mut().expect("a wake-up").push(value);
            };
            let Some(handle) = wire_calls_before_the_wait(&ctx, &note).await else {
                return std::future::pending().await;
            };
            let Some(ended) = ask(&ctx, wait_for_call(&handle)).await else {
                return std::future::pending().await;
            };
            note(ended);
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

fn assert_suspend_suspend_complete(outcomes: &[DurableTurnOutcome]) {
    assert!(
        matches!(
            outcomes,
            [
                DurableTurnOutcome::Suspend { .. },
                DurableTurnOutcome::Suspend { .. },
                DurableTurnOutcome::Completed { .. },
            ]
        ),
        "{outcomes:?}"
    );
}

/// A body that starts a step, sleeps, records, publishes, waits and finishes
/// through wire calls alone writes the journal of the same body over the
/// typed methods; each replay answers every earlier call as it was answered
/// the first time.
#[tokio::test]
async fn a_body_of_wire_calls_writes_the_journal_of_the_typed_body_and_replays_the_same_answers() {
    let fx = DurableFixture::new().await;
    let typed_run = fx.start_parent(b"{}").await;
    assert_suspend_suspend_complete(&run_three_wake_ups(&fx, &typed_body).await);

    let wire_run = fx.start_parent(b"{}").await;
    let heard_by_wake_up = HeardByWakeUp::default();
    let body = wire_body(Arc::clone(&heard_by_wake_up));
    assert_suspend_suspend_complete(&run_three_wake_ups(&fx, &body).await);

    let typed_journal = journal(&fx, typed_run).await;
    assert_eq!(typed_journal.len(), 7, "{typed_journal:?}");
    assert_eq!(typed_journal, journal(&fx, wire_run).await);

    let wake_ups = heard_by_wake_up.lock().expect("lock").clone();
    assert_eq!(wake_ups.len(), 3);
    assert_eq!(
        wake_ups[0],
        wake_ups[1][..1].to_vec(),
        "the step replays its handle"
    );
    assert_eq!(
        wake_ups[1],
        wake_ups[2][..6].to_vec(),
        "the replay gives the same answers"
    );
    assert_eq!(wake_ups[1][2]["kind"], "succeeded");
    assert_eq!(
        wake_ups[1][2]["output"]["bytes"],
        json!(b"\"seed\"".to_vec())
    );
    assert_eq!(wake_ups[1][3], json!({}), "a publish gives no outcome");
    let ended = &wake_ups[2][6];
    assert_eq!(ended["kind"], "step_ended", "{ended}");
    assert_eq!(
        ended["outcome"]["output"]["bytes"],
        json!(b"\"echoed\"".to_vec())
    );
}

/// What the reply kinds body heard.
#[derive(Default)]
struct ReplyKinds {
    heard: Mutex<Vec<Heard>>,
}

impl ReplyKinds {
    fn note(&self, heard: Heard) {
        self.heard.lock().expect("lock").push(heard);
    }
}

/// A body whose calls give the reply kinds that a wake-up can go through: an
/// answer, the refusal of an end request with no window (an answer of that
/// call, so the body goes on), a suspend and a stop.
fn reply_kinds_body(kinds: Arc<ReplyKinds>) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let kinds = Arc::clone(&kinds);
        Box::pin(async move {
            let now = || plain_call(&json!({"call": "now"}));
            kinds.note(heard(ctx.dispatch_wire_bytes(now()).await));
            let no_window = json!({
                "call": "request_end",
                "target": {
                    "workflow_run_id": ctx.workflow_run_id(),
                    "retention": {"kind": "days", "days": 14},
                },
                "expected": {"definition": {"kind": "not_known"}, "form": "DURABLE_FUNCTION"},
                "window": 0,
                "reason": "the end",
            });
            kinds.note(heard(ctx.dispatch_wire_bytes(plain_call(&no_window)).await));
            let run_echo = {
                let mut bytes = CallBytes::new();
                let input = bytes.slot(b"1");
                bytes.call(&json!({
                    "call": "run_step", "task_name": ECHO_TASK, "plain_input": {"kind": "json", "value": input},
                    "end_hooks": [],
                }))
            };
            kinds.note(heard(ctx.dispatch_wire_bytes(run_echo).await));
            kinds.note(heard(ctx.dispatch_wire_bytes(now()).await));
            std::future::pending().await
        })
    }
}

fn unanswered(heard: &Heard) -> &Value {
    match heard {
        Heard::Unanswered(record) => record,
        Heard::Answer(answer) => panic!("a record was expected, got the answer {answer}"),
    }
}

/// The reply kinds of a wake-up cross the wire: an answer, a failure with its
/// class and the engine's own text (the same check as the typed method), a
/// suspend, and a stop.
#[tokio::test]
async fn each_reply_kind_crosses_the_wire_with_its_record() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let kinds = Arc::new(ReplyKinds::default());
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let report = run_with(&fx, &code, &reply_kinds_body(Arc::clone(&kinds))).await;
    let seen = kinds.heard.lock().expect("lock").clone();
    assert_eq!(seen.len(), 4, "{seen:?}");
    assert!(
        matches!(&seen[0], Heard::Answer(Value::Number(_))),
        "{seen:?}"
    );
    let refused = unanswered(&seen[1]);
    assert_eq!(refused["reply"], "failed", "{refused}");
    assert_eq!(refused["error"]["class"], "invalid_call", "{refused}");
    assert_eq!(
        refused["error"]["detail"],
        EndRequestValidationError::WindowNotPositive.to_string(),
        "{refused}"
    );
    assert_eq!(unanswered(&seen[2])["reply"], "suspended");
    assert_eq!(unanswered(&seen[3])["reply"], "stopped");
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::DurableSuspendSwallowed,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
}

/// A call that comes while another call runs crosses the wire as a defect with
/// its cause code, and the call that runs answers. The run quarantines, also
/// when the body handles the defect and returns a value.
#[tokio::test]
async fn a_call_while_another_runs_crosses_the_wire_as_a_defect_and_quarantines_the_run() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let kinds = Arc::new(ReplyKinds::default());
    let body = {
        let kinds = Arc::clone(&kinds);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let kinds = Arc::clone(&kinds);
            Box::pin(async move {
                let (first, second) = tokio::join!(
                    ctx.dispatch_wire_bytes(plain_call(&json!({"call": "now"}))),
                    ctx.dispatch_wire_bytes(plain_call(&json!({"call": "new_id"})))
                );
                kinds.note(heard(first));
                kinds.note(heard(second));
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let report = run_with(&fx, &code, &body).await;
    let pair = kinds.heard.lock().expect("lock").clone();
    let defect_code = DefectCauseCode::DurableContextCallWhileAnotherRuns.wire_value();
    let defects: Vec<&Heard> = pair
        .iter()
        .filter(|heard| matches!(heard, Heard::Unanswered(record) if record["cause_code"] == defect_code))
        .collect();
    assert_eq!(
        defects.len(),
        1,
        "one call of the pair meets the latch: {pair:?}"
    );
    assert_eq!(unanswered(defects[0])["reply"], "defect");
    assert!(pair.iter().any(|heard| matches!(heard, Heard::Answer(_))));
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WorkflowCodeRaised,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
}

/// The calls that no generated encoder writes, each with the end of the cause
/// that its record holds.
fn calls_of_a_broken_client() -> Vec<(WireCall, &'static str)> {
    let mut outside = CallBytes::new();
    let _three = outside.slot(b"\"s\"");
    let outside_call = outside.call(&json!({
        "call": "publish", "name": "status", "plain_value": {"offset": 0, "length": 99},
    }));
    let finish = json!({
        "call": "record_finish", "slot": 7, "computed": {"kind": "raised", "error_type": "E", "message": "m"},
    });
    vec![
        (
            outside_call,
            "meta.plain_value (the slot lies outside the value area)",
        ),
        (
            plain_call(&json!({"call": "now", "colour": "red"})),
            "meta.colour (the shape has no such member)",
        ),
        (
            plain_call(&json!({"call": "teleport"})),
            "meta.call (no variant has this tag)",
        ),
        (
            plain_call(&json!({"call": "patch_applies"})),
            "meta.patch_id (a required member is missing)",
        ),
        (
            WireCall {
                meta: b"{not json".to_vec(),
                values: Vec::new(),
            },
            "meta (the metadata is not JSON)",
        ),
        (
            plain_call(&finish),
            "meta.slot (no record begin of this body holds the slot 7)",
        ),
    ]
}

/// A body that makes `calls` one after the other, hides their failures and
/// completes. `replies` gets what each call gave in each wake-up.
fn makes_the_wire_calls(calls: Vec<WireCall>, replies: Arc<Mutex<Vec<Heard>>>) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let (calls, replies) = (calls.clone(), Arc::clone(&replies));
        Box::pin(async move {
            for call in calls {
                let reply = heard(ctx.dispatch_wire_bytes(call).await);
                replies.lock().expect("lock").push(reply);
            }
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

/// A slot outside the value area, a member that the call lacks or misses, an
/// unknown call, metadata that is not JSON and a slot that no begin holds are
/// defects of the client library with their path. None of them records a step.
#[tokio::test]
async fn a_bad_slot_and_a_shape_error_answer_their_records_and_record_nothing() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let (calls, texts): (Vec<WireCall>, Vec<&str>) = calls_of_a_broken_client().into_iter().unzip();
    let replies = Arc::new(Mutex::new(Vec::new()));
    let body = makes_the_wire_calls(calls, Arc::clone(&replies));
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let report = run_with(&fx, &code, &body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let replies = replies.lock().expect("lock").clone();
    assert_eq!(replies.len(), texts.len());
    for (reply, text) in replies.iter().zip(texts) {
        let record = unanswered(reply);
        assert_eq!(record["reply"], "defect", "{record}");
        assert_eq!(
            record["cause_code"],
            DefectCauseCode::CallShapeRefused.wire_value()
        );
        let cause = record["cause"].as_str().expect("a cause");
        assert!(cause.ends_with(text), "{cause}");
    }
    assert!(journal(&fx, run).await.is_empty());
}

/// A user value that is not JSON and a name over its bound, in calls whose type
/// has no outcome for a refusal: each with the start of the text and the code of
/// its refusal.
fn calls_with_a_refused_value() -> Vec<(WireCall, &'static str, InvalidCallCode)> {
    let mut not_json = CallBytes::new();
    let broken = not_json.slot(b"{not json");
    let publish =
        not_json.call(&json!({"call": "publish", "name": "status", "plain_value": broken}));
    let mut long_name = CallBytes::new();
    let input = long_name.slot(b"1");
    let run_step = long_name.call(&json!({
        "call": "run_step", "task_name": "t".repeat(256), "plain_input": {"kind": "json", "value": input},
        "end_hooks": [],
    }));
    vec![
        (
            publish,
            "ctx.publish is refused: meta.plain_value",
            InvalidCallCode::InputNotJson,
        ),
        (
            run_step,
            "ctx.run_step is refused: meta.task_name",
            InvalidCallCode::TextSizeOutOfRange,
        ),
    ]
}

/// The body hides the refusal of a value that the core reads from the wire of
/// the call, and calls again. The run is quarantined with the refused call: the
/// later call gets the refusal again and records nothing.
#[tokio::test]
async fn a_hidden_refusal_of_a_wire_value_quarantines_the_run_with_the_call() {
    let fx = DurableFixture::new().await;
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    for (call, refused, refusal_code) in calls_with_a_refused_value() {
        let run = fx.start_parent(b"{}").await;
        let replies = Arc::new(Mutex::new(Vec::new()));
        let later = plain_call(&json!({"call": "now"}));
        let body = makes_the_wire_calls(vec![call, later], Arc::clone(&replies));
        let report = run_with(&fx, &code, &body).await;
        assert!(
            matches!(
                report.outcome,
                DurableTurnOutcome::Quarantined {
                    reason: QuarantineReason::WorkflowCodeRaised,
                    ..
                }
            ),
            "{:?}",
            report.outcome
        );
        let replies = replies.lock().expect("lock").clone();
        assert_eq!(unanswered(&replies[0])["reply"], "failed", "{replies:?}");
        assert_eq!(
            replies[0], replies[1],
            "the later call gets the refusal again"
        );
        let detail = fx.quarantine_text(run).await;
        assert!(
            detail.contains(refused) && detail.contains(refusal_code.as_str()),
            "{detail}"
        );
        assert!(journal(&fx, run).await.is_empty());
    }
}

/// The type of `signal` has the outcome `InvalidCall`: the refusal of a value
/// that the core reads from the wire is an answer, and the body goes on.
#[tokio::test]
async fn a_refused_wire_value_of_a_signal_is_an_answer_and_the_run_completes() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let mut bytes = CallBytes::new();
    let payload = bytes.slot(b"1");
    let signal = bytes.call(&json!({
        "call": "signal",
        "target": {
            "workflow_run_id": run,
            "retention": {"kind": "days", "days": 14},
        },
        "expected": {"definition": {"kind": "named", "name": "dur.parent"}, "form": "DURABLE_FUNCTION"},
        "signal_name": "s".repeat(256),
        "payload": payload,
        "match_key": {"declared": "NOT_TAKEN", "key": null},
        "dedup": {"kind": "by_request_id"},
        "request_id": perennial_core_store::history::identity::uuid7::mint_task_id()
            .expect("mint request id"),
    }));
    let replies = Arc::new(Mutex::new(Vec::new()));
    let later = plain_call(&json!({"call": "now"}));
    let body = makes_the_wire_calls(vec![signal, later], Arc::clone(&replies));
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let report = run_with(&fx, &code, &body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let replies = replies.lock().expect("lock").clone();
    let refused = unanswered(&replies[0]);
    assert_eq!(refused["error"]["class"], "invalid_call", "{refused}");
    assert_eq!(
        refused["error"]["code"],
        InvalidCallCode::TextSizeOutOfRange.as_str(),
        "{refused}"
    );
    assert!(matches!(replies[1], Heard::Answer(_)), "{:?}", replies[1]);
    assert_eq!(journal(&fx, run).await.len(), 1, "the time, and no signal");
}

/// What the host of the statement step heard.
#[derive(Default)]
struct StatementScript {
    handle: Mutex<Option<DurableContextHandle>>,
    heard: Mutex<Vec<Heard>>,
    step: Mutex<Option<Value>>,
}

/// The raw bytes of the statement: not UTF-8 and not JSON.
const RAW_PARAMETER: [u8; 4] = [0xff, 0x00, b'{', 0xfe];
const STATEMENT_ID: &str = "0192f6b0-0000-7000-8000-00000000c0de";
const STATEMENT_INSTANT_MICROS: i64 = 1_700_000_000_000_000;

/// The statements that the host sends: one select of every parameter kind,
/// then a statement of transaction control.
fn statement_calls(token: u64) -> Vec<WireCall> {
    let mut bytes = CallBytes::new();
    let sql = bytes.slot(
        b"SELECT $1::bytea AS raw, $2::text AS t, $3::bigint + 1 AS n, $4::float8 * 2 AS f, \
          $5::jsonb AS j, $6::uuid AS u, $7::timestamptz AS ts, $8::boolean AS b, $9::text AS nothing",
    );
    let raw = bytes.slot(&RAW_PARAMETER);
    let text = bytes.slot(b"x");
    let document = bytes.slot(b"{\"a\":1}");
    let params = json!([
        {"kind": "bytes", "value": raw},
        {"kind": "text", "value": text},
        {"kind": "int64", "value": "41"},
        {"kind": "float64", "value": "1.5e0"},
        {"kind": "json", "value": document},
        {"kind": "uuid", "value": STATEMENT_ID},
        {"kind": "timestamp", "value": STATEMENT_INSTANT_MICROS},
        {"kind": "bool", "value": true},
        {"kind": "null"},
    ]);
    let select = bytes.call(&json!({
        "call": "step_statement", "tx": token.to_string(),
        "statement": {"sql": sql, "params": params},
    }));
    let mut commit_bytes = CallBytes::new();
    let commit_sql = commit_bytes.slot(b"COMMIT");
    let commit = commit_bytes.call(&json!({
        "call": "step_statement", "tx": token.to_string(),
        "statement": {"sql": commit_sql, "params": []},
    }));
    vec![select, commit]
}

/// A database step body whose host sends its statements as wire calls.
struct WireStatementStep {
    script: Arc<StatementScript>,
}

impl DatabaseStepBody for WireStatementStep {
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        _plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        let script = Arc::clone(&self.script);
        Box::pin(async move {
            let StepConnectionOpened::Connected(connection) = StepConnection::open(tx) else {
                panic!("the body runs as a hosted database step");
            };
            let token = connection.token().get();
            let handle = script
                .handle
                .lock()
                .expect("lock")
                .clone()
                .expect("the host has the handle");
            let host = async {
                for call in statement_calls(token) {
                    let reply = handle.dispatch_wire_bytes(call).await;
                    script.heard.lock().expect("lock").push(heard(reply));
                }
            };
            connection.serve_while(host).await;
            Ok(b"{\"ok\":1}".to_vec())
        })
    }
}

fn run_database_step_call() -> WireCall {
    let mut bytes = CallBytes::new();
    let input = bytes.slot(b"{}");
    bytes.call(&json!({
        "call": "run_database_step",
        "task_name": DATABASE_TASK,
        "plain_input": {"kind": "json", "value": input},
        "config": {"retry": {"kind": "no_retry"}, "step_timeout": null},
        "end_hooks": [],
    }))
}

fn statement_body(script: Arc<StatementScript>) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let script = Arc::clone(&script);
        Box::pin(async move {
            *script.handle.lock().expect("lock") = Some(ctx.clone());
            let outcome = answer(ctx.dispatch_wire_bytes(run_database_step_call()).await);
            *script.step.lock().expect("lock") = Some(outcome);
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

/// The values of the one row that the select answered.
fn first_row_values(heard: &Heard) -> Vec<Value> {
    let Heard::Answer(answer) = heard else {
        panic!("the select answers its rows, got {heard:?}");
    };
    assert_eq!(answer["kind"], "rows", "{answer}");
    answer["rows"][0]["values"]
        .as_array()
        .expect("values")
        .clone()
}

/// A database step that runs through a wire call serves the statements that
/// its host sends as wire calls: every parameter kind crosses, the raw bytes
/// parameter (not UTF-8, not JSON) comes back byte for byte, and a statement
/// of transaction control is refused with its word.
#[tokio::test]
async fn a_database_step_serves_wire_statements_and_never_parses_a_raw_parameter() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let script = Arc::new(StatementScript::default());
    let mut steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    steps.insert(
        RegisteredName::new(DATABASE_TASK.to_owned()).expect("a name"),
        Arc::new(WireStatementStep {
            script: Arc::clone(&script),
        }),
    );
    let report = run_with(
        &fx,
        &app_with_database_steps(steps),
        &statement_body(Arc::clone(&script)),
    )
    .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let step = script
        .step
        .lock()
        .expect("lock")
        .clone()
        .expect("the step answered");
    assert_eq!(step["kind"], "succeeded");
    assert_eq!(step["output"]["bytes"], json!(b"{\"ok\":1}".to_vec()));
    let heard = script.heard.lock().expect("lock").clone();
    let values = first_row_values(&heard[0]);
    assert_eq!(
        values[0],
        json!({"kind": "bytes", "value": {"bytes": RAW_PARAMETER.to_vec()}})
    );
    assert_eq!(
        values[1],
        json!({"kind": "text", "value": {"bytes": b"x".to_vec()}})
    );
    assert_eq!(values[2], json!({"kind": "int64", "value": "42"}));
    assert_eq!(values[3], json!({"kind": "float64", "value": "3e0"}));
    let document_bytes: Vec<u8> =
        serde_json::from_value(values[4]["value"]["bytes"].clone()).expect("bytes");
    let document: Value = serde_json::from_slice(&document_bytes).expect("the jsonb text");
    assert_eq!(
        (values[4]["kind"].clone(), document),
        (json!("json"), json!({"a": 1}))
    );
    assert_eq!(values[5], json!({"kind": "uuid", "value": STATEMENT_ID}));
    assert_eq!(
        values[6],
        json!({"kind": "timestamp", "value": STATEMENT_INSTANT_MICROS})
    );
    assert_eq!(values[7], json!({"kind": "bool", "value": true}));
    assert_eq!(values[8], json!({"kind": "null"}));
    let Heard::Answer(commit) = &heard[1] else {
        panic!(
            "the refused statement answers its refusal, got {:?}",
            heard[1]
        );
    };
    assert_eq!(
        *commit,
        json!({"kind": "refused", "refusal": {"kind": "transaction_control", "word": "COMMIT"}})
    );
}

/// What the synchronous reads answered.
#[derive(Default)]
struct SyncReads {
    heard: Mutex<Vec<Heard>>,
}

/// The carry of the next segment from the answer of `new_segment`.
fn carry_of(answer: &Value) -> Vec<u8> {
    serde_json::from_value(answer["carry"]["bytes"].clone()).expect("the carry bytes")
}

/// A synchronous read while a call runs gives the latch failure on the wire, as
/// the typed read gives it. The run quarantines, also when the body handles the
/// failure and returns a value.
#[tokio::test]
async fn a_synchronous_read_while_a_call_runs_gives_the_latch_failure_on_the_wire() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let reads = Arc::new(SyncReads::default());
    let body = {
        let reads = Arc::clone(&reads);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let reads = Arc::clone(&reads);
            Box::pin(async move {
                let now = plain_call(&json!({"call": "now"}));
                let (_now, during) = tokio::join!(ctx.dispatch_wire_bytes(now), async {
                    ctx.segment_steps_left_wire()
                });
                reads.heard.lock().expect("lock").push(heard(during));
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let report = run_with(&fx, &code, &body).await;
    let heard = reads.heard.lock().expect("lock").clone();
    let during = unanswered(&heard[0]);
    assert_eq!(
        (during["reply"].clone(), during["error"]["class"].clone()),
        (json!("failed"), json!("quarantine"))
    );
    assert_eq!(
        during["error"]["reason"],
        QuarantineReason::WorkflowCodeRaised.as_str()
    );
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WorkflowCodeRaised,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
}

/// The synchronous reads cross the wire with no call of the set: the steps
/// left, and `new_segment`, whose answer is the body result that the host
/// returns.
#[tokio::test]
async fn the_synchronous_reads_answer_on_the_wire_and_a_new_segment_ends_the_wake_up() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let reads = Arc::new(SyncReads::default());
    let body = {
        let reads = Arc::clone(&reads);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let reads = Arc::clone(&reads);
            Box::pin(async move {
                let note = |reply: WireReply| reads.heard.lock().expect("lock").push(heard(reply));
                note(ctx.segment_steps_left_wire());
                let mut bytes = CallBytes::new();
                let carry = bytes.slot(b"{\"n\":2}");
                let reply = ctx.new_segment_wire(&bytes.call(&json!({
                    "carry": {"kind": "json", "value": carry},
                    "target_workflow": "dur.parent",
                    "target_version": null,
                })));
                let result = answer(reply.clone());
                note(reply);
                Ok(DurableBodyResult::NewSegment {
                    carry_bytes: carry_of(&result),
                    target_version: None,
                })
            })
        }
    };
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let report = run_with(&fx, &code, &body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::NewSegment { .. }),
        "{:?}",
        report.outcome
    );
    let heard = reads.heard.lock().expect("lock").clone();
    let Heard::Answer(left) = &heard[0] else {
        panic!("the steps left answer, got {:?}", heard[0]);
    };
    assert!(left.as_u64().expect("a count") > 0);
    let Heard::Answer(result) = &heard[1] else {
        panic!("new_segment answers, got {:?}", heard[1]);
    };
    assert_eq!(result["kind"], "new_segment");
    assert_eq!(carry_of(result), b"{\"n\":2}".to_vec());
    assert_eq!(result["target_version"], Value::Null);
}

#[tokio::test]
async fn a_new_segment_that_names_another_workflow_quarantines_the_run() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let heard_reply: Arc<Mutex<Option<WireReply>>> = Arc::new(Mutex::new(None));
    let body = {
        let heard_reply = Arc::clone(&heard_reply);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let heard_reply = Arc::clone(&heard_reply);
            Box::pin(async move {
                let mut bytes = CallBytes::new();
                let carry = bytes.slot(b"{\"n\":2}");
                let reply = ctx.new_segment_wire(&bytes.call(&json!({
                    "carry": {"kind": "json", "value": carry},
                    "target_workflow": "dur.child",
                    "target_version": null,
                })));
                *heard_reply.lock().expect("lock") = Some(reply);
                Ok(DurableBodyResult::NewSegment {
                    carry_bytes: b"{}".to_vec(),
                    target_version: None,
                })
            })
        }
    };
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let _report = run_with(&fx, &code, &body).await;
    let reply = heard_reply
        .lock()
        .expect("lock")
        .take()
        .expect("the body ran");
    let heard_reply = heard(reply);
    let refused = unanswered(&heard_reply);
    assert_eq!(refused["error"]["class"], "quarantine", "{refused}");
    assert_eq!(
        refused["error"]["reason"],
        QuarantineReason::WorkflowCodeRaised.as_str(),
        "{refused}"
    );
}

fn send_echo_wire_call(days: u16) -> WireCall {
    let mut bytes = CallBytes::new();
    let input = bytes.slot(b"{\"k\":1}");
    bytes.call(&json!({
        "call": "send",
        "task_run_id": null,
        "task_name": ECHO_TASK,
        "queue_override": null,
        "queue_priority": 50,
        "max_attempts": 1,
        "retention": {"kind": "days", "days": days},
        "plain_input": input,
        "due": {"kind": "immediate"},
        "deadline": null,
        "once": null,
        "run_limit": null,
        "trace": null,
        "sent_at": null,
    }))
}

async fn run_with_options(
    fx: &DurableFixture,
    code: &Arc<AppCode>,
    options: &DurableRunOptions,
    body: &dyn DurableBody,
) -> DurableWakeUpReport {
    let begun: BegunWakeUp = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let run = run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        options,
        HostedCode::of_test(Arc::clone(code)),
        body,
    );
    tokio::time::timeout(WAKE_UP_WAIT, run)
        .await
        .expect("the wake-up ends within the wait of the test")
        .expect("the wake-up runs")
}

fn assert_unknown_retention_refused(reply: &Heard) {
    let refused = unanswered(reply);
    assert_eq!(refused["reply"], "failed", "{refused}");
    assert_eq!(refused["error"]["class"], "quarantine", "{refused}");
    assert_eq!(
        refused["error"]["reason"],
        QuarantineReason::StepStartDeploymentProblem.as_str(),
        "{refused}"
    );
    let detail = refused["error"]["detail"].as_str().expect("detail");
    assert!(
        detail.contains("RETENTION_CLASS_NOT_REGISTERED"),
        "expected RETENTION_CLASS_NOT_REGISTERED in {detail}"
    );
}

/// A durable body calling `send` with a named retention class resolves it once
/// through the registry cache, commits the task run with the registered class
/// id, reuses the cached id on repeat calls, and refuses an unregistered
/// retention class with `STEP_START_DEPLOYMENT_PROBLEM` without writing a
/// journal step.
#[tokio::test]
async fn wire_send_resolves_named_retention_class_from_cache_and_refuses_unknown() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let cache = Arc::clone(&options.registry_cache);
    let replies: Arc<Mutex<Vec<(Heard, usize)>>> = Arc::default();
    let body = {
        let replies = Arc::clone(&replies);
        let cache = Arc::clone(&cache);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let replies = Arc::clone(&replies);
            let cache = Arc::clone(&cache);
            Box::pin(async move {
                for days in [14_u16, 14, 365] {
                    let reply = heard(ctx.dispatch_wire_bytes(send_echo_wire_call(days)).await);
                    replies
                        .lock()
                        .expect("lock")
                        .push((reply, cache.db_lookups()));
                }
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let report = run_with_options(&fx, &code, &options, &body).await;
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::StepStartDeploymentProblem,
                steps_recorded: 2,
            }
        ),
        "{:?}",
        report.outcome
    );

    let seen = replies.lock().expect("lock").clone();
    assert_eq!(seen.len(), 3);
    let Heard::Answer(first_ans) = &seen[0].0 else {
        panic!("first send should answer, got {:?}", seen[0].0);
    };
    assert_eq!(first_ans["kind"], "sent", "{first_ans}");
    assert_eq!(seen[0].1, 1, "first lookup hits the database once");

    let task_run_id: Uuid =
        serde_json::from_value(first_ans["task_run_id"].clone()).expect("task_run_id");
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT retention_class_id FROM perennial.perennial_task_runs WHERE id = $1",
            &[&task_run_id],
        )
        .await
        .expect("task run exists");
    assert_eq!(row.get::<_, i16>("retention_class_id"), fx.task_rc_id);

    let Heard::Answer(second_ans) = &seen[1].0 else {
        panic!("second send should answer, got {:?}", seen[1].0);
    };
    assert_eq!(second_ans["kind"], "sent", "{second_ans}");
    assert_eq!(seen[1].1, 1, "second send hits the registry cache");

    assert_unknown_retention_refused(&seen[2].0);
    assert_eq!(seen[2].1, 2, "unregistered retention class misses once");
    assert_eq!(journal(&fx, run).await.len(), 2);
}

/// A replayed call whose retention class is no longer registered: the
/// quarantine names the step of that call, not the step after the journal.
#[tokio::test]
async fn an_unknown_retention_class_in_a_replay_names_the_step_of_its_call() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let sends_three = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            for _send in 0..3 {
                let sent = ask(&ctx, send_echo_wire_call(14)).await;
                assert!(sent.is_some(), "a send answers");
            }
            Ok(DurableBodyResult::Yield)
        })
    };
    let recorded = run_with(&fx, &code, &sends_three).await;
    assert!(
        matches!(recorded.outcome, DurableTurnOutcome::Yield { .. }),
        "{:?}",
        recorded.outcome
    );

    let second_reply: Arc<Mutex<Option<Heard>>> = Arc::default();
    let changes_the_second = {
        let second_reply = Arc::clone(&second_reply);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let second_reply = Arc::clone(&second_reply);
            Box::pin(async move {
                let first = ask(&ctx, send_echo_wire_call(14)).await;
                assert!(first.is_some(), "the first send replays");
                let reply = heard(ctx.dispatch_wire_bytes(send_echo_wire_call(365)).await);
                *second_reply.lock().expect("lock") = Some(reply);
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };
    let _quarantined = run_with(&fx, &code, &changes_the_second).await;
    let reply = second_reply
        .lock()
        .expect("lock")
        .take()
        .expect("the body ran");
    assert_unknown_retention_refused(&reply);
    let detail = unanswered(&reply)["error"]["detail"].clone();
    assert!(
        detail
            .as_str()
            .is_some_and(|text| text.contains("step 2 (send)")),
        "{detail}"
    );
}

fn read_published_wire_call(target_run: Uuid, value_name: &str) -> WireCall {
    plain_call(&json!({
        "call": "read_other_run",
        "target": {
            "kind": "workflow_run",
            "run": {
                "workflow_run_id": target_run,
                "retention": {"kind": "days", "days": 14},
            },
            "expected": {
                "definition": {"kind": "named", "name": "dur.parent"},
                "form": "DURABLE_FUNCTION",
            },
        },
        "what": {
            "kind": "published_value",
            "value_name": value_name,
        },
    }))
}

async fn seed_published_parent_run(fx: &DurableFixture, code: &Arc<AppCode>) -> Uuid {
    fx.db
        .client()
        .execute(
            "INSERT INTO perennial.perennial_workflow_version_waits \
                (workflow_version_id, edge_kind, target_kind, target_id) \
             SELECT $1, 2::smallint, 2::smallint, workflow_id \
             FROM perennial.perennial_workflows WHERE name = 'dur.parent'",
            &[&fx.parent_vid],
        )
        .await
        .expect("register observed_definitions edge");
    let target_run = fx.start_parent(b"{}").await;
    let publisher = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            ctx.publish("status".to_owned(), b"\"ready\"".to_vec())
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    };
    let pub_report = run_with(fx, code, &publisher).await;
    assert!(matches!(
        pub_report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    target_run
}

/// A durable body calling `read_other_run` with a named published value and
/// named retention class resolves both from the registry cache, reads the
/// published value, reuses the cache on repeat reads, and refuses an
/// undeclared published value name with `PUBLISHED_VALUE_NOT_DECLARED`. The
/// journal records the refusal.
#[tokio::test]
async fn wire_read_other_run_resolves_published_value_name_and_refuses_unknown() {
    let fx = DurableFixture::new().await;
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let target_run = seed_published_parent_run(&fx, &code).await;
    let reader_run = fx.start_parent(b"{}").await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let cache = Arc::clone(&options.registry_cache);
    let replies: Arc<Mutex<Vec<(Heard, usize)>>> = Arc::default();
    let reader_body = {
        let replies = Arc::clone(&replies);
        let cache = Arc::clone(&cache);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let replies = Arc::clone(&replies);
            let cache = Arc::clone(&cache);
            Box::pin(async move {
                for name in ["status", "status", "no_such_value"] {
                    let call = read_published_wire_call(target_run, name);
                    let reply = heard(ctx.dispatch_wire_bytes(call).await);
                    replies
                        .lock()
                        .expect("lock")
                        .push((reply, cache.db_lookups()));
                }
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };
    let report = run_with_options(&fx, &code, &options, &reader_body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );

    let seen = replies.lock().expect("lock").clone();
    assert_eq!(seen.len(), 3);
    let Heard::Answer(first_ans) = &seen[0].0 else {
        panic!("first read should answer, got {:?}", seen[0].0);
    };
    assert_eq!(first_ans["kind"], "workflow_published", "{first_ans}");
    assert_eq!(
        seen[0].1, 2,
        "first read resolves retention and value name once"
    );

    let Heard::Answer(second_ans) = &seen[1].0 else {
        panic!("second read should answer, got {:?}", seen[1].0);
    };
    assert_eq!(second_ans["kind"], "workflow_published", "{second_ans}");
    assert_eq!(seen[1].1, 2, "repeat read hits cache for both lookups");

    let refused = unanswered(&seen[2].0);
    assert_eq!(refused["reply"], "failed", "{refused}");
    assert_eq!(refused["error"]["class"], "invalid_call", "{refused}");
    assert_eq!(
        refused["error"]["code"],
        InvalidCallCode::PublishedValueNotDeclared.as_str(),
        "{refused}"
    );
    assert_eq!(refused["error"]["field"], "published", "{refused}");
    let recorded = journal(&fx, reader_run).await;
    let read = DurableStepKind::RecordedRead.to_db_code();
    let succeeded = DurableStepState::Succeeded.to_db_code();
    let failed = DurableStepState::Failed.to_db_code();
    assert_eq!(
        recorded,
        [
            (1, read, succeeded),
            (2, read, succeeded),
            (3, read, failed)
        ]
    );
}

/// Registers the published value `name` of `dur.parent`, as the start of a
/// worker with a new build does.
async fn declare_published_value(fx: &DurableFixture, name: &str) {
    let declared = fx
        .db
        .client()
        .execute(
            "INSERT INTO perennial.perennial_value_names \
                (value_name_id, workflow_id, task_name_id, owner_kind, name) \
             SELECT (SELECT max(value_name_id) + 1 FROM perennial.perennial_value_names), \
                workflow_id, NULL::int, 2::smallint, $1::text \
             FROM perennial.perennial_workflows WHERE name = 'dur.parent'",
            &[&name],
        )
        .await
        .expect("declare the published value");
    assert_eq!(declared, 1);
}

/// The body reads a published value of a name that no build registers, handles
/// the refusal and sleeps. A deploy registers the name before the replay. The
/// journal holds the refusal, so the replay gives it again and the run
/// completes.
#[tokio::test]
async fn a_refused_read_of_an_undeclared_value_is_the_same_after_a_deploy_that_declares_it() {
    let fx = DurableFixture::new().await;
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let target_run = seed_published_parent_run(&fx, &code).await;
    let reader_run = fx.start_parent(b"{}").await;
    let replies = Arc::new(Mutex::new(Vec::new()));
    let body = {
        let replies = Arc::clone(&replies);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let replies = Arc::clone(&replies);
            Box::pin(async move {
                let read = read_published_wire_call(target_run, "stage");
                let reply = heard(ctx.dispatch_wire_bytes(read).await);
                replies.lock().expect("lock").push(reply);
                let _time = ctx.now().await?;
                let minute = Duration::from_micros(SLEEP_MICROS.unsigned_abs());
                or_pend(ctx.sleep(DurableSleepRequest::after(minute)).await).await?;
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };
    let first = run_with(&fx, &code, &body).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        first.outcome
    );
    declare_published_value(&fx, "stage").await;
    advance_past_the_sleep(&fx).await;
    let second = run_with(&fx, &code, &body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}: {}",
        second.outcome,
        fx.quarantine_text(reader_run).await
    );
    let replies = replies.lock().expect("lock").clone();
    assert_eq!(replies.len(), 2);
    assert_eq!(replies[0], replies[1], "the replay gives the same refusal");
    assert_eq!(
        unanswered(&replies[0])["error"]["code"],
        InvalidCallCode::PublishedValueNotDeclared.as_str()
    );
}

/// A durable body signalling another run passes `RunLocationWire` with a named
/// retention class and receives `SentSignalWire` carrying that named retention
/// class (no internal `retention_class_id`).
#[tokio::test]
async fn wire_signal_uses_named_retention_in_request_and_sent_answer() {
    let fx = DurableFixture::new().await;
    let target_run = fx.start_parent(b"{}").await;
    let code = Arc::new(AppCode::of_tasks(TaskRegistry::new()));
    let sleeper = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            ctx.sleep(DurableSleepRequest::after(Duration::from_secs(60)))
                .await?;
            Ok(DurableBodyResult::Completed(b"\"woke\"".to_vec()))
        })
    };
    let target_report = run_with(&fx, &code, &sleeper).await;
    assert!(matches!(
        target_report.outcome,
        DurableTurnOutcome::Suspend { .. }
    ));

    let _sender_run = fx.start_parent(b"{}").await;
    let heard_reply: Arc<Mutex<Option<Heard>>> = Arc::default();
    let sender_body = {
        let heard_reply = Arc::clone(&heard_reply);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let heard_reply = Arc::clone(&heard_reply);
            Box::pin(async move {
                let mut bytes = CallBytes::new();
                let payload = bytes.slot(b"{\"ok\":true}");
                let call = bytes.call(&json!({
                    "call": "signal",
                    "target": {
                        "workflow_run_id": target_run,
                        "retention": {"kind": "days", "days": 14},
                    },
                    "expected": {"definition": {"kind": "named", "name": "dur.parent"}, "form": "DURABLE_FUNCTION"},
                    "signal_name": "approval",
                    "payload": payload,
                    "match_key": {"declared": "NOT_TAKEN", "key": null},
                    "dedup": {"kind": "by_request_id"},
                    "request_id": perennial_core_store::history::identity::uuid7::mint_task_id()
                        .expect("mint request id"),
                }));
                let reply = heard(ctx.dispatch_wire_bytes(call).await);
                *heard_reply.lock().expect("lock") = Some(reply);
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };
    let report = run_with(&fx, &code, &sender_body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );

    let reply = heard_reply
        .lock()
        .expect("lock")
        .clone()
        .expect("signal replied");
    let Heard::Answer(ans) = reply else {
        panic!("signal should answer, got {reply:?}");
    };
    assert_eq!(ans["kind"], "accepted", "{ans}");
    assert_eq!(
        ans["sent"]["receiver"],
        json!({
            "workflow_run_id": target_run,
            "retention": {"kind": "days", "days": 14},
            "retention_class_id": fx.wf_rc_id,
        }),
        "{ans}"
    );
}
