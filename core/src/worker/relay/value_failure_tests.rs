//! Live PostgreSQL tests of what the relay reads for a command before it
//! applies it.
//!
//! - The values: while the app's codec cannot read or write one, the command
//!   stays queued, the commands after it are applied, and a later pass applies
//!   it. A destroyed key is the final answer of a command.
//! - The source of a rerun: its input, and the run limit that the new run
//!   holds.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Mutex;

use uuid::Uuid;

use super::value_failure::{value_failure, ValueFailure};
use super::{
    relay_app_outbox, relay_same_db_commands, RelayError, RelayFailedStep, RelayPassReport,
};
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use crate::broker::outbox::call_names::{
    encode_outbox_task_rerun, unclassed_entry, OutboxOnce, OutboxRow, OutboxTaskRerun,
};
use crate::broker::outbox::{
    call_answer_outbox, ensure_app_outbox_schema, outbox_send_in_tx, outbox_signal_in_tx,
    outbox_signal_or_start_in_tx, outbox_start_in_tx, signal_in_caller_tx,
    signal_or_start_in_caller_tx, AppOutbox, CallAnswerOutcome, CallRefusedAtApply,
    CallerCommandKind, DeferredCallRecord, DeferredVerb, Keying, RunDefinition, FIXTURE_RETENTION,
};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::DeployCode;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::RELAY_BATCH;
use crate::core::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
};
use crate::core::history::identity::uuid7::mint_task_id;
use crate::core::history::rerun::caller::OwnTransaction;
use crate::core::task::send_types::SendOnce;
use crate::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecOperation, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError, ValueErased,
};
use crate::db::{CorePool, IsolationLevel, PooledConnection, TypedStatement};
use crate::operations::caller::runner::CallerRun;
use crate::test_support::TestDatabase;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::workflow_engine::signals::{
    prepare_signal, prepare_signal_or_start, PreparedSignal, PreparedSignalOrStart, SignalDedup,
    SignalMatchKey, SignalOrStartRequest, SignalSendRequest, SignalSender,
};
use crate::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, PreparedWorkflowStart, WorkflowStartItem,
};

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("value_failure_tests_checkout", "SELECT 1", &[]);

/// The workflow of these tests, and its signal.
const WORKFLOW: &str = "wf.sig";
const SIGNAL: &str = "ask";
/// A task with the run limit [`LIMIT`].
const LIMITED_TASK: &str = "t.limited";
const LIMIT: &str = "one.at.a.time";

// ---------------------------------------------------------------------------
// The codec
// ---------------------------------------------------------------------------

/// What the codec does with a value now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CodecState {
    Works,
    /// Its key service does not answer: each decode raises.
    DecodeRaises,
    /// Its key service does not answer: each encode raises.
    EncodeRaises,
    /// The keys of the stored values are destroyed.
    KeysDestroyed,
}

/// An XOR codec whose state the test switches.
struct SwitchedCodec {
    state: Mutex<CodecState>,
}

impl SwitchedCodec {
    fn new() -> Self {
        Self {
            state: Mutex::new(CodecState::Works),
        }
    }

    fn state(&self) -> CodecState {
        *self.state.lock().expect("the state of the codec")
    }

    fn switch(&self, state: CodecState) {
        *self.state.lock().expect("the state of the codec") = state;
    }
}

fn flipped(data: &[u8]) -> Vec<u8> {
    data.iter().map(|byte| byte ^ 0x5A).collect()
}

impl ValueCodec for SwitchedCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        match self.state() {
            CodecState::EncodeRaises => panic!("the key service of the test does not answer"),
            CodecState::Works | CodecState::DecodeRaises | CodecState::KeysDestroyed => {
                flipped(data)
            }
        }
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        match self.state() {
            CodecState::DecodeRaises => panic!("the key service of the test does not answer"),
            CodecState::KeysDestroyed => None,
            CodecState::Works | CodecState::EncodeRaises => Some(flipped(data)),
        }
    }
}

// ---------------------------------------------------------------------------
// The world
// ---------------------------------------------------------------------------

/// A horsies database, and a separate app database with an outbox. The test
/// runs each relay pass.
struct World {
    h: GraphTestHarness,
    app_db: TestDatabase,
    app_pool: CorePool,
    outbox: AppOutbox,
}

fn config() -> HarnessConfig {
    let limit = RunLimitDeclaration {
        name: LIMIT.to_owned(),
        initial_max_open: 1,
        place_reuse_after: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    };
    let binding = RunLimitBinding {
        limit_name: LIMIT.to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    HarnessConfig::default()
        .with_task(LIMITED_TASK, Some(binding))
        .with_run_limit(limit)
        .with_workflow(WorkflowSpecConfig::graph(WORKFLOW).with_signal(SIGNAL, 4))
}

impl World {
    async fn new() -> Self {
        let h = GraphTestHarness::new(config()).await;
        let app_db = TestDatabase::create_empty().await;
        let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
        let orders = AppDatabaseName::parse("orders").expect("a database name");
        let outbox = AppOutbox::in_public_schema_without_notice(orders);
        ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
            .await
            .expect("install the outbox");
        Self {
            h,
            app_db,
            app_pool,
            outbox,
        }
    }

    /// One relay pass over the outbox, on a worker with `codec`.
    async fn outbox_pass(&self, codec: Option<&dyn ValueCodec>) -> RelayPassReport {
        let (horsies, app, log) = (&self.h.pool, &self.app_pool, StatementLog::Off);
        relay_app_outbox(horsies, app, &self.outbox, log, None, codec, RELAY_BATCH)
            .await
            .expect("a relay pass over the outbox")
    }

    /// One relay pass over the held commands, on a worker with `codec`.
    async fn held_pass(&self, codec: Option<&dyn ValueCodec>) -> RelayPassReport {
        relay_same_db_commands(&self.h.pool, StatementLog::Off, None, codec, RELAY_BATCH)
            .await
            .expect("a relay pass over the held commands")
    }

    async fn answer(&self, call: &DeferredCallRecord) -> CallAnswerOutcome {
        let (horsies, app, log) = (&self.h.pool, &self.app_pool, StatementLog::Off);
        call_answer_outbox(horsies, app, log, &self.outbox, call)
            .await
            .expect("the answer of an outbox call")
    }

    async fn teardown(self) {
        self.app_pool.close();
        self.h.teardown().await;
        self.app_db.drop().await;
    }
}

async fn connection(pool: &CorePool) -> PooledConnection {
    checkout_batch(pool, &TEST_CHECKOUT, pool.caller_work_deadline())
        .await
        .expect("a connection")
}

/// The commands of a pass that failed at the codec, in pass order.
fn failed_at_the_codec(pass: &RelayPassReport) -> Vec<Uuid> {
    pass.failed
        .iter()
        .map(|failure| {
            assert_eq!(failure.step, RelayFailedStep::Apply);
            assert!(
                matches!(failure.cause, RelayError::ValueCodec(_)),
                "a codec failure: {:?}",
                failure.cause
            );
            failure.command_id
        })
        .collect()
}

fn ids_of(calls: &[DeferredCallRecord]) -> Vec<Uuid> {
    calls.iter().map(|call| call.command_id).collect()
}

// ---------------------------------------------------------------------------
// The calls
// ---------------------------------------------------------------------------

fn start_of(
    h: &GraphTestHarness,
    codec: &SwitchedCodec,
    once: Option<SendOnce>,
) -> PreparedWorkflowStart {
    let mut item = WorkflowStartItem::new(WORKFLOW, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.once = once;
    let config = PrepareWorkflowStartConfig::default().with_codec(codec);
    prepare_workflow_start(&item, &config).expect("a valid start")
}

fn signal_to(h: &GraphTestHarness, run: Uuid) -> PreparedSignal {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected_workflow_name: Some(WORKFLOW.to_owned()),
        signal_name: SIGNAL.to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_task_id().expect("a request id"),
    };
    prepare_signal(request, SignalSender::Caller).expect("a valid signal")
}

fn signal_or_start_of(h: &GraphTestHarness, codec: &SwitchedCodec) -> PreparedSignalOrStart {
    let key = SendOnce::new("ask-7", 3_600).expect("a key");
    let request = SignalOrStartRequest {
        start: start_of(h, codec, Some(key)),
        signal_name: SIGNAL.to_owned(),
        payload: b"2".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
    };
    prepare_signal_or_start(request, SignalSender::Caller).expect("a valid signal-or-start")
}

/// Commits a send, a start, a signal to `run` and a signal-or-start into the
/// outbox in one caller's transaction, each value encoded by `codec`. Gives
/// the calls in the order of the outbox.
async fn commit_encoded_calls(
    world: &World,
    codec: &SwitchedCodec,
    run: Uuid,
) -> Vec<DeferredCallRecord> {
    let h = &world.h;
    let item = TaskSendItem::new("t.echo", h.task_class_id, b"{\"order\":1}".to_vec());
    let config = PrepareSendConfig::default().with_codec(codec);
    let send = prepare_task_send(&item, &config).expect("a valid send");
    let start = start_of(h, codec, None);
    let signal = signal_to(h, run);
    let signal_or_start = signal_or_start_of(h, codec);

    let mut conn = connection(&world.app_pool).await;
    let deadline = world.app_pool.caller_work_deadline();
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let (log, outbox, retention) = (StatementLog::Off, &world.outbox, FIXTURE_RETENTION);
    let written = [
        outbox_send_in_tx(&mut tx, log, outbox, &send, retention, deadline).await,
        outbox_start_in_tx(&mut tx, log, outbox, &start, retention, deadline).await,
        outbox_signal_in_tx(&mut tx, log, outbox, Some(codec), &signal, deadline).await,
        outbox_signal_or_start_in_tx(
            &mut tx,
            log,
            outbox,
            Some(codec),
            &signal_or_start,
            retention,
            deadline,
        )
        .await,
    ];
    tx.commit(deadline).await.expect("commit the caller");
    written.map(|call| call.expect("an outbox call")).to_vec()
}

/// Commits a send with a plain input into the outbox.
async fn commit_plain_send(world: &World) -> DeferredCallRecord {
    let item = TaskSendItem::new("t.echo", world.h.task_class_id, b"{}".to_vec());
    let send = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
    let mut conn = connection(&world.app_pool).await;
    let deadline = world.app_pool.caller_work_deadline();
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let (log, outbox, retention) = (StatementLog::Off, &world.outbox, FIXTURE_RETENTION);
    let call = outbox_send_in_tx(&mut tx, log, outbox, &send, retention, deadline)
        .await
        .expect("the outbox send");
    tx.commit(deadline).await.expect("commit the caller");
    call
}

// ---------------------------------------------------------------------------
// The codec cannot work on a value now
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_outbox_call_of_each_kind_whose_codec_raises_or_is_missing_stays_queued_until_a_codec_reads_it(
) {
    let world = World::new().await;
    let codec = SwitchedCodec::new();
    let run = world.h.start_graph(WORKFLOW, 1, b"{}").await;
    let calls = commit_encoded_calls(&world, &codec, run).await;
    let behind = commit_plain_send(&world).await;

    codec.switch(CodecState::DecodeRaises);
    let raising = world.outbox_pass(Some(&codec)).await;
    assert_eq!((raising.applied, raising.refused), (1, 0), "{raising:?}");
    assert_eq!(failed_at_the_codec(&raising), ids_of(&calls));
    assert!(
        matches!(world.answer(&behind).await, CallAnswerOutcome::Applied(_)),
        "the call after them is applied"
    );
    let without_codec = world.outbox_pass(None).await;
    assert_eq!(
        (without_codec.applied, without_codec.refused),
        (0, 0),
        "{without_codec:?}"
    );
    assert_eq!(failed_at_the_codec(&without_codec), ids_of(&calls));
    for call in &calls {
        assert_eq!(world.answer(call).await, CallAnswerOutcome::NotYetApplied);
    }

    codec.switch(CodecState::Works);
    let reading = world.outbox_pass(Some(&codec)).await;
    assert_eq!((reading.applied, reading.refused), (4, 0), "{reading:?}");
    for call in &calls {
        let answer = world.answer(call).await;
        assert!(
            matches!(answer, CallAnswerOutcome::Applied(_)),
            "{answer:?}"
        );
    }
    world.teardown().await;
}

/// The relay encodes the payload of a signal again, for the run that receives
/// it.
#[tokio::test]
async fn a_held_signal_and_signal_or_start_whose_payload_the_codec_cannot_encode_stay_queued() {
    let world = World::new().await;
    let h = &world.h;
    let codec = SwitchedCodec::new();
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let (signal, signal_or_start) = (signal_to(h, run), signal_or_start_of(h, &codec));
    let mut conn = connection(&h.pool).await;
    let deadline = h.pool.caller_work_deadline();
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let log = StatementLog::Off;
    let main = || AppDatabaseName::parse("main").expect("a database name");
    let held = [
        signal_in_caller_tx(&mut tx, log, main(), Some(&codec), &signal, deadline).await,
        signal_or_start_in_caller_tx(
            &mut tx,
            log,
            main(),
            Some(&codec),
            &signal_or_start,
            deadline,
        )
        .await,
    ];
    tx.commit(deadline).await.expect("commit the caller");
    drop(conn);
    let calls = held.map(|call| call.expect("a held call").call);

    codec.switch(CodecState::EncodeRaises);
    let raising = world.held_pass(Some(&codec)).await;
    assert_eq!((raising.applied, raising.refused), (0, 0), "{raising:?}");
    assert_eq!(failed_at_the_codec(&raising), ids_of(&calls));

    codec.switch(CodecState::Works);
    let writing = world.held_pass(Some(&codec)).await;
    assert_eq!((writing.applied, writing.refused), (2, 0), "{writing:?}");
    world.teardown().await;
}

#[tokio::test]
async fn a_destroyed_key_is_the_final_answer_of_an_outbox_call_of_each_kind() {
    let world = World::new().await;
    let codec = SwitchedCodec::new();
    let run = world.h.start_graph(WORKFLOW, 1, b"{}").await;
    let calls = commit_encoded_calls(&world, &codec, run).await;

    codec.switch(CodecState::KeysDestroyed);
    let pass = world.outbox_pass(Some(&codec)).await;

    assert_eq!((pass.applied, pass.refused), (0, 4), "{pass:?}");
    for call in &calls {
        let answer = world.answer(call).await;
        assert!(
            matches!(
                answer,
                CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::ValueErased { .. })
            ),
            "{answer:?}"
        );
    }
    world.teardown().await;
}

/// Each failure of the codec, with whether it ends the command.
#[test]
fn only_a_property_of_the_value_ends_the_command() {
    let (role, root) = (CodecRole::Input, CodecRoot::HeldCall(Uuid::from_u128(1)));
    let operation = CodecOperation::Decode;
    let refused = |code| CallRefusedAtApply::DeployRefused {
        item_index: 3,
        code,
    };
    let ends = [
        (
            ValueCodecError::Erased(ValueErased { role, root }),
            Some(CallRefusedAtApply::ValueErased { root }),
        ),
        (
            ValueCodecError::StoredSizeExceeded {
                role,
                actual: 2,
                limit: 1,
            },
            Some(refused(DeployCode::ValueOverRegisteredLimit)),
        ),
        (
            ValueCodecError::KeyTextTooLong {
                role,
                actual: 2,
                limit: 1,
            },
            Some(refused(DeployCode::ValueCodecRefused)),
        ),
        (
            ValueCodecError::RecordedValueTooLarge {
                actual: 2,
                limit: 1,
            },
            Some(refused(DeployCode::ValueCodecRefused)),
        ),
        (
            ValueCodecError::CodecPanicked {
                role,
                root,
                operation,
            },
            None,
        ),
        (
            ValueCodecError::CodecMissingForEncodedValue { role, root },
            None,
        ),
        (ValueCodecError::MalformedHeader { header: Some(7) }, None),
    ];
    for (error, expected) in ends {
        let text = error.to_string();
        let answer = match value_failure(error, 3) {
            ValueFailure::Refused(refusal) => Some(refusal),
            ValueFailure::StaysQueued(_failure) => None,
        };
        assert_eq!(answer, expected, "{text}");
    }
}

// ---------------------------------------------------------------------------
// The reruns of an outbox
// ---------------------------------------------------------------------------

/// Sends a run of `item` with its input encoded by `codec`, and ends it
/// failed: a source that a rerun accepts.
async fn failed_run(h: &GraphTestHarness, codec: &SwitchedCodec, item: &TaskSendItem) -> Uuid {
    let config = PrepareSendConfig::default().with_codec(codec);
    let prepared = prepare_task_send(item, &config).expect("a valid send");
    let drain = NoticeDrain::LeaveInOutbox;
    let sent = send_task(
        &h.pool,
        StatementLog::Off,
        drain,
        &prepared,
        SendMode::Fresh,
    )
    .await;
    assert!(sent.is_ok(), "{sent:?}");
    let running = h.claim_and_begin_one_task().await.expect("the source runs");
    assert_eq!(running.claimed.task_run_id, prepared.task_run_id);
    let failed = TaskHandlerOutcome::fail("USER_ERR", "the source fails");
    h.finish_running_attempt(&running, failed, None).await;
    prepared.task_run_id
}

/// The rerun of the task run `source`, as the call of an app states it.
fn rerun_of(source: Uuid, new_run: Uuid, key: Option<OutboxOnce>) -> OutboxTaskRerun {
    OutboxTaskRerun {
        new_task_run_id: new_run,
        source_task_run_id: source,
        operator_reason: "again".to_owned(),
        key,
        trace: None,
        source_task_name: None,
    }
}

/// Commits `rerun` into the outbox.
async fn commit_rerun(world: &World, rerun: &OutboxTaskRerun) -> DeferredCallRecord {
    let row = OutboxRow {
        outbox: world.outbox.clone(),
        command_id: rerun.new_task_run_id,
        verb: DeferredVerb::of(CallerCommandKind::TaskRerun, Keying::of_once(&rerun.key)),
        payload: encode_outbox_task_rerun(rerun).expect("a payload"),
        definition: RunDefinition::Task {
            task_name: "t.echo".to_owned(),
        },
        run_entries: unclassed_entry(rerun.new_task_run_id),
    };
    let mut conn = connection(&world.app_pool).await;
    let deadline = world.app_pool.caller_work_deadline();
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let written = {
        let mut own = OwnTransaction::new(&mut tx, deadline);
        let mut run = CallerRun::new(&mut own);
        row.write(&mut run).await
    };
    tx.commit(deadline).await.expect("commit the caller");
    written.expect("the outbox rerun")
}

#[tokio::test]
async fn an_outbox_rerun_whose_codec_raises_on_its_key_or_on_the_input_of_its_source_stays_queued()
{
    let world = World::new().await;
    let h = &world.h;
    let codec = SwitchedCodec::new();
    let item = TaskSendItem::new("t.echo", h.task_class_id, b"{\"order\":1}".to_vec());
    let source = failed_run(h, &codec, &item).await;
    let (unkeyed_run, keyed_run) = (
        mint_task_id().expect("a run id"),
        mint_task_id().expect("a run id"),
    );
    let key_context = CodecContext::new(CodecRole::KeyText, CodecRoot::HeldCall(keyed_run));
    let key = OutboxOnce {
        key_digest: None,
        encoded_text: encode_stored_bytes(Some(&codec), b"again-1", &key_context, None)
            .expect("encode the key"),
        keep_micros: Some(3_600_000_000),
    };
    let calls = [
        commit_rerun(&world, &rerun_of(source, unkeyed_run, None)).await,
        commit_rerun(&world, &rerun_of(source, keyed_run, Some(key))).await,
    ];

    codec.switch(CodecState::DecodeRaises);
    let raising = world.outbox_pass(Some(&codec)).await;
    assert_eq!((raising.applied, raising.refused), (0, 0), "{raising:?}");
    assert_eq!(failed_at_the_codec(&raising), ids_of(&calls));

    codec.switch(CodecState::Works);
    let reading = world.outbox_pass(Some(&codec)).await;
    assert_eq!((reading.applied, reading.refused), (2, 0), "{reading:?}");
    world.teardown().await;
}

/// The run limit and the limit key of the task run `run`.
async fn limit_of(h: &GraphTestHarness, run: Uuid) -> (Option<i32>, Option<Uuid>) {
    let row =
        h.db.client()
            .query_one(
                "SELECT run_limit_id, limit_key_digest FROM horsies.horsies_task_runs \
                 WHERE id = $1",
                &[&run],
            )
            .await
            .expect("read the run limit of a run");
    (row.get(0), row.get(1))
}

#[tokio::test]
async fn an_outbox_rerun_of_a_run_with_a_run_limit_is_applied_under_the_limit_of_its_source() {
    let world = World::new().await;
    let h = &world.h;
    let codec = SwitchedCodec::new();
    let mut item = TaskSendItem::new(LIMITED_TASK, h.task_class_id, b"{}".to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole(LIMIT));
    let source = failed_run(h, &codec, &item).await;
    let new_run = mint_task_id().expect("a run id");
    let call = commit_rerun(&world, &rerun_of(source, new_run, None)).await;

    let pass = world.outbox_pass(Some(&codec)).await;

    let answer = world.answer(&call).await;
    assert_eq!((pass.applied, pass.refused), (1, 0), "{answer:?}");
    let limit = limit_of(h, new_run).await;
    assert!(limit.0.is_some(), "the rerun holds a run limit");
    assert_eq!(limit, limit_of(h, source).await);
    world.teardown().await;
}
