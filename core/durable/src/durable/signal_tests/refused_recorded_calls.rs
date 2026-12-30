//! Live PostgreSQL tests of the recorded calls of a durable function that end without their effect: a refused signal-or-start leaves no row of the start that it refused, and a value that the value codec does not encode quarantines the run and records nothing.

use crate::durable::frontier::{
    run_durable_wake_up, DurableContext, DurableRunOptions, DurableWakeUpReport,
};
use crate::durable::recorded_calls::{
    DurableSignalOrStartRequest, RecordedSignalOrStart, RecordedSignalOrStartRefusal,
    RecordedStartWithSignalRefusal,
};
use crate::durable::{DurableBodyError, DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use crate::durable_test_support::signals::{approval, at, count, durable, until_hour, BodyFuture};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_model::core::value_codec::{CodecContext, CodecRole, ValueCodec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;
use perennial_core_store::history::identity::keys::workflow_key_digest;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::signals::signal_or_start::{
    prepare_signal_or_start, signal_or_start, SignalOrStartAnswer, SignalOrStartRequest,
};
use perennial_core_store::workflow_engine::signals::{
    SignalDedup, SignalMatchKey, SignalRefusal, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
use perennial_core_store::workflow_engine::start_statement::{start_workflow, StartMode};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

/// The durable function that makes the recorded calls.
const CALLER: &str = "dur.sig";

/// A durable function with the signal `ask` and no run limit.
const PEER: &str = "dur.peer";

/// A durable function with the signal `ask` and the run limit [`ONE_PLACE`].
const LIMITED: &str = "dur.limited";

/// The run limit of [`LIMITED`]: one place, and a full key refuses.
const ONE_PLACE: &str = "calls.one_place";

const RUNS_OF_THE_CALLER: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE started_by_workflow_run_id = $1";

const KEY_ROWS: &str =
    "SELECT count(*) FROM perennial.perennial_idempotency_keys WHERE key_digest = $1";

const STEP_ROWS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1";

const FAILED_SIGNAL_OR_START_STEPS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
     WHERE workflow_run_id = $1 AND kind = 12 AND state = 5";

const SIGNALS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1";

async fn fixture() -> GraphTestHarness {
    let one_place = RunLimitBinding {
        limit_name: ONE_PLACE.to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    // `LIMITED` comes after the observed definitions are listed: a function of
    // a run limit that observes itself is refused at the registration.
    let cfg = HarnessConfig::default()
        .with_workflow(durable(CALLER).with_signal("approval", 2))
        .with_workflow(durable(PEER).with_signal("ask", 4))
        .observing_all_definitions()
        .with_workflow(
            durable(LIMITED)
                .with_signal("ask", 4)
                .with_run_limit(one_place),
        )
        .with_run_limit(RunLimitDeclaration {
            name: ONE_PLACE.to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        });
    GraphTestHarness::new(cfg).await
}

fn keyed_item(h: &GraphTestHarness, workflow: &str, key: &str) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.once = Some(SendOnce::new(key, 3_600).expect("a key"));
    item
}

fn limited_item(h: &GraphTestHarness, key: &str) -> WorkflowStartItem {
    let mut item = keyed_item(h, LIMITED, key);
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole(ONE_PLACE));
    item
}

/// Starts a run of [`LIMITED`] with no key; it holds the place of the limit.
async fn holder_of_the_place(h: &GraphTestHarness) -> Uuid {
    let mut item = limited_item(h, "not used");
    item.once = None;
    let start = prepare_workflow_start(&item, &Default::default()).expect("a start");
    let _started = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &start,
        StartMode::Fresh,
    )
    .await
    .expect("the holder takes the place");
    start.workflow_run_id
}

/// Ends a run as completed, as the last write of its wake-up does.
async fn end_run(h: &GraphTestHarness, run: Uuid) {
    let status: String = h
        .db
        .client()
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
            &[&run, &h.workflow_class_id],
        )
        .await
        .expect("end the run")
        .get(0);
    assert_eq!(status, "ENDED", "the end of {run}");
}

fn recorded_call(start: WorkflowStartItem, signal_name: &str) -> DurableSignalOrStartRequest {
    DurableSignalOrStartRequest {
        start,
        signal_name: signal_name.to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
    }
}

type Seen = Arc<Mutex<Vec<RecordedSignalOrStart>>>;

async fn calls_then_waits(
    ctx: &mut DurableContext,
    call: DurableSignalOrStartRequest,
    seen: Seen,
) -> Result<DurableBodyResult, DurableBodyError> {
    let recorded = ctx.signal_or_start(call).await?;
    seen.lock().expect("seen").push(recorded);
    ctx.wait_first(&[approval()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Runs a wake-up of [`CALLER`] whose code makes the call `call`; returns the
/// answer that the code read.
async fn answer_of_a_turn(
    h: &GraphTestHarness,
    call: &DurableSignalOrStartRequest,
) -> RecordedSignalOrStart {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let (of_turn, call) = (Arc::clone(&seen), call.clone());
    let report = h
        .durable_turn_of(CALLER, move |ctx| {
            Box::pin(calls_then_waits(ctx, call, of_turn))
        })
        .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "got {:?}",
        report.outcome
    );
    let answer = seen.lock().expect("seen").pop();
    answer.expect("the call answered")
}

/// The start claims its key row before it arrives at its run limit: the
/// refusal of the limit takes the key row back, and the next call with the key
/// starts a run.
#[tokio::test]
async fn a_recorded_signal_or_start_that_a_full_run_limit_refuses_leaves_its_key_free() {
    let h = fixture().await;
    let holder = holder_of_the_place(&h).await;
    let caller = h.start_graph(CALLER, 1, b"{}").await;
    let item = limited_item(&h, "full");
    let answer = answer_of_a_turn(&h, &recorded_call(item.clone(), "ask")).await;
    assert!(
        matches!(
            answer,
            RecordedSignalOrStart::Refused(RecordedSignalOrStartRefusal::Start(
                RecordedStartWithSignalRefusal::RunLimitFull { max_open: 1, .. }
            ))
        ),
        "got {answer:?}"
    );
    let key = workflow_key_digest(LIMITED, "full");
    assert_eq!(count(&h, KEY_ROWS, key).await, 0, "the key row");
    assert_eq!(count(&h, FAILED_SIGNAL_OR_START_STEPS, caller).await, 1);

    end_run(&h, holder).await;
    let call = SignalOrStartRequest {
        start: prepare_workflow_start(&item, &Default::default()).expect("a start"),
        signal_name: "ask".to_owned(),
        payload: b"2".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
    };
    let call = prepare_signal_or_start(call, SignalSender::Caller).expect("a valid call");
    let started = signal_or_start(&h.pool, StatementLog::Off, None, None, &call).await;
    assert!(
        matches!(started, Ok(SignalOrStartAnswer::StartedWithSignal { .. })),
        "got {started:?}"
    );
    h.teardown().await;
}

/// The start writes its run before the new run refuses the signal: the refusal
/// takes the run and its key back.
#[tokio::test]
async fn a_recorded_signal_or_start_whose_signal_the_new_run_refuses_starts_no_run() {
    let h = fixture().await;
    let caller = h.start_graph(CALLER, 1, b"{}").await;
    let item = keyed_item(&h, PEER, "not-declared");
    let answer = answer_of_a_turn(&h, &recorded_call(item, "nobody-declared-this")).await;
    assert_eq!(
        answer,
        RecordedSignalOrStart::Refused(RecordedSignalOrStartRefusal::Signal(
            SignalRefusal::NotDeclared
        ))
    );
    assert_eq!(count(&h, RUNS_OF_THE_CALLER, caller).await, 0, "the runs");
    let key = workflow_key_digest(PEER, "not-declared");
    assert_eq!(count(&h, KEY_ROWS, key).await, 0, "the key row");
    assert_eq!(count(&h, FAILED_SIGNAL_OR_START_STEPS, caller).await, 1);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// A value that the value codec does not encode
// ---------------------------------------------------------------------------

/// A codec that cannot encode a signal payload, as an encryption codec whose
/// key service does not answer.
struct NoSignalPayloadCodec;

impl ValueCodec for NoSignalPayloadCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        assert!(
            context.role != CodecRole::SignalPayload,
            "the key service does not answer"
        );
        data.to_vec()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }
}

/// Runs a wake-up of [`CALLER`] with [`NoSignalPayloadCodec`].
async fn turn_with_the_codec<F>(
    h: &GraphTestHarness,
    body: F,
) -> Result<DurableWakeUpReport, BrokerError>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    let begun = h.begin_next_wake_up_of(CALLER).await;
    let mut options = DurableRunOptions::for_test_url(h.db.url());
    options.codec = Arc::new(NoSignalPayloadCodec);
    run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        body,
    )
    .await
}

/// Asserts that the wake-up released its run with a due time and no
/// quarantine: the codec can encode the payload at the next try.
fn assert_due_again(report: &Result<DurableWakeUpReport, BrokerError>) {
    assert!(
        matches!(
            report,
            Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::Suspend {
                    next_due_at: Some(_),
                    ..
                },
                ..
            })
        ),
        "got {report:?}"
    );
}

#[tokio::test]
async fn a_recorded_signal_whose_payload_the_codec_does_not_encode_is_made_again_later() {
    let h = fixture().await;
    let caller = h.start_graph(CALLER, 1, b"{}").await;
    let peer = h.start_graph(PEER, 1, b"{}").await;
    let signal = SignalSendRequest {
        target: at(&h, peer),
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            PEER.to_owned(),
        ),
        signal_name: "ask".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    let report = turn_with_the_codec(&h, move |ctx| {
        Box::pin(async move {
            let _sent = ctx.signal(signal).await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert_due_again(&report);
    assert_eq!(count(&h, STEP_ROWS, caller).await, 0);
    assert_eq!(count(&h, SIGNALS, peer).await, 0);
    h.teardown().await;
}

#[tokio::test]
async fn a_recorded_signal_or_start_whose_payload_the_codec_does_not_encode_is_made_again_later_and_starts_none(
) {
    let h = fixture().await;
    let caller = h.start_graph(CALLER, 1, b"{}").await;
    let call = recorded_call(keyed_item(&h, PEER, "codec"), "ask");
    let report = turn_with_the_codec(&h, move |ctx| {
        Box::pin(async move {
            let _answer = ctx.signal_or_start(call).await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert_due_again(&report);
    assert_eq!(count(&h, STEP_ROWS, caller).await, 0);
    assert_eq!(count(&h, RUNS_OF_THE_CALLER, caller).await, 0);
    h.teardown().await;
}

#[tokio::test]
async fn a_recorded_end_request_whose_payload_the_codec_does_not_encode_is_made_again_later() {
    let h = fixture().await;
    let caller = h.start_graph(CALLER, 1, b"{}").await;
    let peer = h.start_graph(PEER, 1, b"{}").await;
    let target = at(&h, peer);
    let report = turn_with_the_codec(&h, move |ctx| {
        Box::pin(async move {
            let hour = Duration::from_secs(3_600);
            let _requested = ctx.request_end(target, hour, "a codec test").await?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert_due_again(&report);
    assert_eq!(count(&h, STEP_ROWS, caller).await, 0);
    assert_eq!(count(&h, SIGNALS, peer).await, 0);
    h.teardown().await;
}
