//! Live PostgreSQL tests of the held signal (caller command kind 2) and the
//! held signal-or-start (kind 5) of a caller's transaction: the call, the
//! relay's apply with its answers and refusals, the codec roots of the stored
//! values, the key-move retry under the savepoint, and the held calls of
//! kinds 1, 6, 2 and 5 through a separate app database.

use std::sync::{Arc, Mutex};

use uuid::Uuid;

use super::calls_tests::{asks_then_ends_with_an_open_step, drive_into_ending};
use super::tests::{at, count, durable, request, send, state_of, turn};
use super::*;
use crate::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::outbox::{
    call_answer_outbox, call_answer_perennial, ensure_app_outbox_schema, outbox_retention_of_class,
    outbox_signal_in_tx, outbox_signal_or_start_in_tx, outbox_start_batch_in_tx,
    outbox_start_in_tx, signal_in_caller_tx, signal_or_start_in_caller_tx, AppOutbox,
    AppliedCommandOutcome, CallAnswerOutcome, CallRefusedAtApply, DeferredCallRecord,
    SignalRefusedAtApply,
};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::history::enqueue::DeclaredRunLimitBinding;
use crate::history::identity::uuid7::{mint_task_id_at, mint_workflow_id};
use crate::test_support::TestDatabase;
use crate::worker::relay::{relay_app_outbox, relay_same_db_commands, RelayPassReport};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome,
};
use crate::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, WorkflowStartBatch, WorkflowStartItem,
};
use crate::workflow_engine::start_statement::{start_workflow, StartMode};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, WorkflowRunState};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
};

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("held_calls_tests_checkout", "SELECT 1", &[]);

/// The advisory lock namespace of a workflow run's lock X (S).
const LOCK_NS_WORKFLOW_RUN: i32 = 1_213_354_823;

/// The workflows of these tests: `dur.sig` (signals approval, limit 2, and
/// ask), `dur.peer` (signal ask) and `dur.limited` (signal ask, one place of
/// the REFUSE limit `held.refuse`; it observes no definition, so its limit
/// has no wait edge to itself).
async fn held_fixture() -> GraphTestHarness {
    let refuse = RunLimitBinding {
        limit_name: "held.refuse".to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    let cfg = HarnessConfig::default()
        .with_workflow(
            durable("dur.sig")
                .with_signal("approval", 2)
                .with_signal("ask", 4),
        )
        .with_workflow(durable("dur.peer").with_signal("ask", 4))
        .observing_all_definitions()
        .with_workflow(
            durable("dur.limited")
                .with_signal("ask", 4)
                .with_run_limit(refuse),
        )
        .with_run_limit(RunLimitDeclaration {
            name: "held.refuse".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        });
    GraphTestHarness::new(cfg).await
}

/// One call of the value codec: the hook, the role and the root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CodecCall {
    Encode(CodecRole, CodecRoot),
    Decode(CodecRole, CodecRoot),
}

/// An XOR codec that records every call and answers `None` (a destroyed key)
/// for the roots it was told to erase.
struct RecordingCodec {
    calls: Mutex<Vec<CodecCall>>,
    erased_roots: Mutex<Vec<CodecRoot>>,
}

impl RecordingCodec {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            erased_roots: Mutex::new(Vec::new()),
        })
    }

    fn take_calls(&self) -> Vec<CodecCall> {
        std::mem::take(&mut *self.calls.lock().expect("calls"))
    }

    fn erase(&self, root: CodecRoot) {
        self.erased_roots.lock().expect("erased").push(root);
    }
}

impl ValueCodec for RecordingCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        let call = CodecCall::Encode(context.role, context.root);
        self.calls.lock().expect("calls").push(call);
        data.iter().map(|byte| byte ^ 0x5A).collect()
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        let call = CodecCall::Decode(context.role, context.root);
        self.calls.lock().expect("calls").push(call);
        let erased = self.erased_roots.lock().expect("erased");
        if erased.contains(&context.root) {
            return None;
        }
        Some(data.iter().map(|byte| byte ^ 0x5A).collect())
    }
}

/// The recording codec as the app's value codec.
fn with(codec: &RecordingCodec) -> Option<&dyn ValueCodec> {
    let codec: &dyn ValueCodec = codec;
    Some(codec)
}

fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("name")
}

fn prepared(req: SignalSendRequest) -> PreparedSignal {
    prepare_signal(req, SignalSender::Caller).expect("valid signal")
}

fn keyed_item(h: &GraphTestHarness, workflow: &str, key: &str) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.once = Some(SendOnce::new(key, 3600).expect("once"));
    item
}

fn signal_or_start_call(
    item: &WorkflowStartItem,
    payload: &[u8],
    dedup: SignalDedup,
) -> PreparedSignalOrStart {
    let start = prepare_workflow_start(item, &Default::default()).expect("start");
    prepare_signal_or_start(
        SignalOrStartRequest {
            start,
            signal_name: "ask".to_owned(),
            payload: payload.to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup,
        },
        SignalSender::Caller,
    )
    .expect("prepared")
}

/// Holds one signal in its own committed caller transaction.
async fn hold_signal(
    h: &GraphTestHarness,
    codec: Option<&dyn ValueCodec>,
    signal: &PreparedSignal,
) -> DeferredCallRecord {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let main = main_database();
    let held = signal_in_caller_tx(&mut tx, StatementLog::Off, main, codec, signal, deadline)
        .await
        .expect("held signal");
    tx.commit(deadline).await.expect("commit");
    held.call
}

/// Holds one signal-or-start in its own committed caller transaction.
async fn hold_signal_or_start(
    h: &GraphTestHarness,
    codec: Option<&dyn ValueCodec>,
    call: &PreparedSignalOrStart,
) -> DeferredCallRecord {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let main = main_database();
    let held =
        signal_or_start_in_caller_tx(&mut tx, StatementLog::Off, main, codec, call, deadline)
            .await
            .expect("held signal-or-start");
    tx.commit(deadline).await.expect("commit");
    held.call
}

async fn relay(h: &GraphTestHarness, codec: Option<&dyn ValueCodec>) -> RelayPassReport {
    relay_same_db_commands(&h.pool, StatementLog::Off, None, codec, RELAY_BATCH)
        .await
        .expect("relay")
}

async fn answer_of(h: &GraphTestHarness, call: &DeferredCallRecord) -> CallAnswerOutcome {
    call_answer_perennial(&h.pool, StatementLog::Off, &main_database(), call)
        .await
        .expect("answer")
}

fn refused(refusal: CallRefusedAtApply) -> CallAnswerOutcome {
    CallAnswerOutcome::RefusedAtApply(refusal)
}

// ---------------------------------------------------------------------------
// Kind 2: the held signal
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_held_signal_writes_one_queued_command_and_the_relay_delivers_it_after_the_commit() {
    let h = held_fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let signal = prepared(request(&h, run, "dur.sig", "approval", b"\"yes\""));
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let main = main_database();
    let rolled = signal_in_caller_tx(&mut tx, StatementLog::Off, main, None, &signal, deadline)
        .await
        .expect("held");
    roll_back(tx, deadline).await.expect("rollback");
    let commands = "SELECT count(*) FROM perennial.perennial_caller_commands WHERE command_id = $1";
    assert_eq!(count(&h, commands, rolled.call.command_id).await, 0);

    let call = hold_signal(&h, None, &signal).await;
    assert_eq!(answer_of(&h, &call).await, CallAnswerOutcome::NotYetApplied);
    let signals =
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1";
    assert_eq!(count(&h, signals, run).await, 0, "the signal is held");
    let report = relay(&h, None).await;
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    assert_eq!(count(&h, signals, run).await, 1);
    let answer = answer_of(&h, &call).await;
    assert!(
        matches!(
            answer,
            CallAnswerOutcome::Applied(AppliedCommandOutcome::SignalSent {
                receiver,
                answer: SignalSendAnswer::Accepted {
                    delivery: SignalDelivery::Buffered,
                    buffered: 1,
                    ..
                },
            }) if receiver == at(&h, run)
        ),
        "got {answer:?}"
    );
}

#[tokio::test]
async fn a_held_signal_answers_the_first_answer_of_its_own_request_and_duplicate_of_another_with_its_dedup_key(
) {
    let h = held_fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let direct = request(&h, run, "dur.sig", "approval", b"1");
    let Ok(SignalSendAnswer::Accepted {
        signal_seq,
        sent: direct_sent,
        ..
    }) = send(&h, direct.clone()).await
    else {
        panic!("the direct signal is accepted");
    };
    let repeat = hold_signal(&h, None, &prepared(direct)).await;
    let keyed = |payload: &[u8]| SignalSendRequest {
        dedup: SignalDedup::ByKey("order-7".to_owned()),
        ..request(&h, run, "dur.sig", "ask", payload)
    };
    let Ok(SignalSendAnswer::Accepted {
        signal_seq: keyed_seq,
        sent: keyed_sent,
        ..
    }) = send(&h, keyed(b"2")).await
    else {
        panic!("the keyed signal is accepted");
    };
    let duplicate = hold_signal(&h, None, &prepared(keyed(b"2"))).await;
    let report = relay(&h, None).await;
    assert_eq!((report.applied, report.refused.len()), (2, 0));
    let sent = |answer| {
        CallAnswerOutcome::Applied(AppliedCommandOutcome::SignalSent {
            receiver: at(&h, run),
            answer,
        })
    };
    assert_eq!(
        answer_of(&h, &repeat).await,
        sent(SignalSendAnswer::AlreadyApplied {
            signal_seq,
            delivery: SignalDelivery::Buffered,
            buffered: Some(1),
            sent: direct_sent,
        })
    );
    assert_eq!(
        answer_of(&h, &duplicate).await,
        sent(SignalSendAnswer::Duplicate {
            signal_seq: keyed_seq,
            sent: keyed_sent,
        })
    );
    let signals =
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1";
    assert_eq!(count(&h, signals, run).await, 2, "neither wrote a signal");
}

/// Held signals that the receiving run `run` of `dur.sig` (its approval
/// buffer full) refuses, each with its stored refusal.
fn receiving_run_refusals(
    h: &GraphTestHarness,
    run: Uuid,
) -> Vec<(SignalSendRequest, CallRefusedAtApply)> {
    let absent_now = mint_workflow_id().expect("id");
    let absent_old = mint_task_id_at(978_307_200_000).expect("an id of 2001");
    vec![
        (
            request(h, run, "dur.sig", "approval", b"3"),
            CallRefusedAtApply::Signal(SignalRefusedAtApply::BufferFull {
                workflow_run_id: run,
                buffer_limit: 2,
            }),
        ),
        (
            request(h, run, "dur.peer", "ask", b"1"),
            CallRefusedAtApply::RunOfAnotherDefinition { target_id: run },
        ),
        (
            request(h, run, "dur.sig", "nope", b"1"),
            CallRefusedAtApply::InvalidCallRefused {
                item_index: 0,
                code: InvalidCallCode::SignalNotDeclared,
            },
        ),
        (
            request(h, absent_now, "dur.sig", "ask", b"1"),
            CallRefusedAtApply::RunNotFoundMayStillCommit {
                target_id: absent_now,
            },
        ),
        (
            request(h, absent_old, "dur.sig", "ask", b"1"),
            CallRefusedAtApply::RunNotFound {
                target_id: absent_old,
            },
        ),
    ]
}

#[tokio::test]
async fn a_held_signal_stores_the_refusal_of_its_receiving_run_for_each_cause() {
    let h = held_fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    for payload in [b"1", b"2"] {
        let _buffered = send(&h, request(&h, run, "dur.sig", "approval", payload))
            .await
            .expect("buffered");
    }
    let keyed = |payload: &[u8]| SignalSendRequest {
        dedup: SignalDedup::ByKey("order-9".to_owned()),
        ..request(&h, run, "dur.sig", "ask", payload)
    };
    let _first = send(&h, keyed(b"1")).await.expect("accepted");
    let cases = receiving_run_refusals(&h, run);
    let mut held = Vec::new();
    for (req, expected) in cases {
        held.push((hold_signal(&h, None, &prepared(req)).await, expected));
    }
    let conflict = hold_signal(&h, None, &prepared(keyed(b"other"))).await;
    let large = hold_signal(
        &h,
        None,
        &prepared(request(&h, run, "dur.sig", "ask", &[b'7'; 2048])),
    )
    .await;
    let client = crate::test_support::connect(h.db.url()).await;
    let _lowered = client
        .execute(
            "UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024",
            &[],
        )
        .await
        .expect("lower the registered limit");
    let report = relay(&h, None).await;
    assert_eq!((report.applied, report.refused.len()), (0, 7));
    for (call, expected) in held {
        assert_eq!(answer_of(&h, &call).await, refused(expected));
    }
    assert!(matches!(
        answer_of(&h, &conflict).await,
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::Signal(
            SignalRefusedAtApply::DedupKeyConflict { workflow_run_id, .. }
        )) if workflow_run_id == run
    ));
    assert_eq!(
        answer_of(&h, &large).await,
        refused(CallRefusedAtApply::DeployRefused {
            item_index: 0,
            code: DeployCode::ValueOverRegisteredLimit,
        })
    );
}

#[tokio::test]
async fn a_held_signal_to_an_ending_run_and_to_an_ended_run_is_refused_by_the_runs_state() {
    let h = held_fixture().await;
    let started = hold_signal_or_start(
        &h,
        None,
        &signal_or_start_call(
            &keyed_item(&h, "dur.peer", "state-1"),
            b"1",
            SignalDedup::ByRequestId,
        ),
    )
    .await;
    assert_eq!(relay(&h, None).await.applied, 1);
    let run = started.command_id;
    let running = drive_into_ending(&h, run, "dur.peer").await;
    let ending = hold_signal(
        &h,
        None,
        &prepared(request(&h, run, "dur.peer", "ask", b"3")),
    )
    .await;
    assert_eq!(relay(&h, None).await.refused.len(), 1);
    assert_eq!(
        answer_of(&h, &ending).await,
        refused(CallRefusedAtApply::Signal(
            SignalRefusedAtApply::RunEnding {
                workflow_run_id: run
            }
        ))
    );
    let echoed = running.ctx.raw_input[1..].to_vec();
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(echoed), None)
        .await;
    let _ended = turn(&h, |ctx| Box::pin(asks_then_ends_with_an_open_step(ctx))).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);
    let ended = hold_signal(
        &h,
        None,
        &prepared(request(&h, run, "dur.peer", "ask", b"4")),
    )
    .await;
    assert_eq!(relay(&h, None).await.refused.len(), 1);
    assert_eq!(
        answer_of(&h, &ended).await,
        refused(CallRefusedAtApply::Signal(SignalRefusedAtApply::RunEnded {
            workflow_run_id: run
        }))
    );
}

// ---------------------------------------------------------------------------
// The codec roots of the stored values
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_values_of_held_signals_are_stored_under_the_call_id_and_encoded_again_for_the_receiving_tree(
) {
    let h = held_fixture().await;
    let codec = RecordingCodec::new();
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let mut keyed = request(&h, run, "dur.sig", "ask", b"\"plain\"");
    keyed.match_key = SignalMatchKey::Key("eu".to_owned());
    let call = hold_signal(&h, with(&codec), &prepared(keyed)).await;
    let id = call.command_id;
    assert_eq!(
        codec.take_calls(),
        vec![
            CodecCall::Encode(CodecRole::SignalPayload, CodecRoot::HeldCall(id)),
            CodecCall::Encode(CodecRole::MatchKeyText, CodecRoot::HeldCall(id)),
        ]
    );
    let client = crate::test_support::connect(h.db.url()).await;
    let stored: Vec<u8> = client
        .query_one(
            "SELECT payload FROM perennial.perennial_caller_commands WHERE command_id = $1",
            &[&id],
        )
        .await
        .expect("held row")
        .get(0);
    assert!(
        !stored.windows(7).any(|window| window == b"\"plain\""),
        "the held row stores no plain payload"
    );
    assert_eq!(relay(&h, with(&codec)).await.applied, 1);
    assert_eq!(
        codec.take_calls(),
        vec![
            CodecCall::Decode(CodecRole::SignalPayload, CodecRoot::HeldCall(id)),
            CodecCall::Decode(CodecRole::MatchKeyText, CodecRoot::HeldCall(id)),
            CodecCall::Encode(CodecRole::SignalPayload, CodecRoot::workflow_run(run)),
            CodecCall::Encode(CodecRole::MatchKeyText, CodecRoot::workflow_run(run)),
        ]
    );
    let row = client
        .query_one(
            "SELECT payload, match_key_text FROM perennial.perennial_workflow_run_signals \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("signal row");
    let receiving = CodecContext::new(CodecRole::SignalPayload, CodecRoot::workflow_run(run));
    let payload: Vec<u8> = row.get(0);
    let plain = decode_stored_bytes(with(&codec), &payload, &receiving).expect("decode");
    assert_eq!(plain, b"\"plain\"".to_vec());
    let match_key: Vec<u8> = row.get(1);
    let receiving = CodecContext::new(CodecRole::MatchKeyText, CodecRoot::workflow_run(run));
    let text = decode_stored_bytes(with(&codec), &match_key, &receiving).expect("decode");
    assert_eq!(text, b"eu".to_vec());
}

#[tokio::test]
async fn a_held_signal_or_start_encodes_its_payload_for_the_new_run_or_for_the_open_run_of_its_key()
{
    let h = held_fixture().await;
    let codec = RecordingCodec::new();
    let item = keyed_item(&h, "dur.peer", "roots-1");
    let first_call = signal_or_start_call(&item, b"1", SignalDedup::ByRequestId);
    let first = hold_signal_or_start(&h, with(&codec), &first_call).await;
    let run = first.command_id;
    assert_eq!(relay(&h, with(&codec)).await.applied, 1);
    assert_eq!(
        codec.take_calls(),
        vec![
            CodecCall::Encode(CodecRole::SignalPayload, CodecRoot::HeldCall(run)),
            CodecCall::Decode(CodecRole::SignalPayload, CodecRoot::HeldCall(run)),
            CodecCall::Encode(CodecRole::SignalPayload, CodecRoot::workflow_run(run)),
        ],
        "the new root run's id is the call id"
    );
    let second_call = signal_or_start_call(&item, b"2", SignalDedup::ByRequestId);
    let second = hold_signal_or_start(&h, with(&codec), &second_call).await;
    let id = second.command_id;
    assert_eq!(relay(&h, with(&codec)).await.applied, 1);
    assert_eq!(
        codec.take_calls(),
        vec![
            CodecCall::Encode(CodecRole::SignalPayload, CodecRoot::HeldCall(id)),
            CodecCall::Decode(CodecRole::SignalPayload, CodecRoot::HeldCall(id)),
            CodecCall::Encode(CodecRole::SignalPayload, CodecRoot::workflow_run(run)),
        ],
        "the open run's tree receives the second signal"
    );
}

#[tokio::test]
async fn a_destroyed_codec_key_answers_value_erased_and_a_relay_without_the_codec_leaves_the_calls_queued(
) {
    let h = held_fixture().await;
    let codec = RecordingCodec::new();
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let erased_signal = prepared(request(&h, run, "dur.sig", "ask", b"1"));
    let erased = hold_signal(&h, with(&codec), &erased_signal).await;
    let item = keyed_item(&h, "dur.peer", "erased-1");
    let start_call = signal_or_start_call(&item, b"1", SignalDedup::ByRequestId);
    let erased_start = hold_signal_or_start(&h, with(&codec), &start_call).await;
    codec.erase(CodecRoot::HeldCall(erased.command_id));
    codec.erase(CodecRoot::HeldCall(erased_start.command_id));
    assert_eq!(relay(&h, with(&codec)).await.refused.len(), 2);
    for call in [&erased, &erased_start] {
        assert_eq!(
            answer_of(&h, call).await,
            refused(CallRefusedAtApply::ValueErased {
                root: CodecRoot::HeldCall(call.command_id)
            })
        );
    }

    let unreadable_signal = prepared(request(&h, run, "dur.sig", "ask", b"2"));
    let unreadable = hold_signal(&h, with(&codec), &unreadable_signal).await;
    let item = keyed_item(&h, "dur.peer", "unreadable-1");
    let start_call = signal_or_start_call(&item, b"2", SignalDedup::ByRequestId);
    let unreadable_start = hold_signal_or_start(&h, with(&codec), &start_call).await;
    let without_codec = relay(&h, None).await;
    assert_eq!((without_codec.applied, without_codec.refused.len()), (0, 0));
    assert_eq!(without_codec.failed.len(), 2, "{without_codec:?}");
    for call in [&unreadable, &unreadable_start] {
        assert_eq!(
            answer_of(&h, call).await,
            CallAnswerOutcome::NotYetApplied,
            "the call stays queued"
        );
    }
    let signals =
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1";
    assert_eq!(count(&h, signals, run).await, 0);
    let runs = "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1";
    assert_eq!(count(&h, runs, erased_start.command_id).await, 0);
    assert_eq!(count(&h, runs, unreadable_start.command_id).await, 0);

    assert_eq!(relay(&h, with(&codec)).await.applied, 2);
    assert_eq!(count(&h, signals, run).await, 1);
    assert_eq!(count(&h, runs, unreadable_start.command_id).await, 1);
}

// ---------------------------------------------------------------------------
// Kind 5: the held signal-or-start
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_held_signal_or_start_starts_one_run_then_signals_the_open_run_and_a_duplicate_answers_duplicate(
) {
    let h = held_fixture().await;
    let item = keyed_item(&h, "dur.peer", "peer-7");
    let by_key = || SignalDedup::ByKey("d-1".to_owned());
    let first = signal_or_start_call(&item, b"1", SignalDedup::ByRequestId);
    let first = hold_signal_or_start(&h, None, &first).await;
    let second = hold_signal_or_start(&h, None, &signal_or_start_call(&item, b"2", by_key())).await;
    let third = hold_signal_or_start(&h, None, &signal_or_start_call(&item, b"2", by_key())).await;
    let report = relay(&h, None).await;
    assert_eq!((report.applied, report.refused.len()), (3, 0));
    let run = at(&h, first.command_id);
    let started = answer_of(&h, &first).await;
    assert!(
        matches!(
            started,
            CallAnswerOutcome::Applied(AppliedCommandOutcome::RunStartedWithSignal {
                run: started_run,
                delivery: SignalDelivery::Buffered,
                buffered: 1,
                ..
            }) if started_run == run
        ),
        "got {started:?}"
    );
    let signaled = answer_of(&h, &second).await;
    assert!(
        matches!(
            signaled,
            CallAnswerOutcome::Applied(AppliedCommandOutcome::SignaledOpenRun {
                run: open_run,
                answer: SignalSendAnswer::Accepted { buffered: 2, .. },
            }) if open_run == run
        ),
        "got {signaled:?}"
    );
    let duplicate = answer_of(&h, &third).await;
    assert!(
        matches!(
            duplicate,
            CallAnswerOutcome::Applied(AppliedCommandOutcome::SignaledOpenRun {
                run: open_run,
                answer: SignalSendAnswer::Duplicate { .. },
            }) if open_run == run
        ),
        "got {duplicate:?}"
    );
    let runs = "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1";
    assert_eq!(count(&h, runs, second.command_id).await, 0);
    assert_eq!(count(&h, runs, third.command_id).await, 0);
}

/// The apply of a held signal-or-start (the start of its run with the signal, the deepest call
/// path of the relay in a debug build) runs on threads of half the stack bound of the process
/// runtime.
#[tokio::test]
async fn a_held_signal_or_start_is_applied_on_threads_of_half_the_runtime_stack() {
    let h = held_fixture().await;
    let item = keyed_item(&h, "dur.peer", "peer-stack");
    let call = signal_or_start_call(&item, b"1", SignalDedup::ByRequestId);
    let held = hold_signal_or_start(&h, None, &call).await;
    let report = perennial_core_db::db_test_support::stack::block_on_with_stack(
        perennial_core_db::db_test_support::stack::HALF_RUNTIME_STACK_BYTES,
        relay(&h, None),
    );
    assert_eq!(report.applied, 1, "{report:?}");
    assert!(
        matches!(
            answer_of(&h, &held).await,
            CallAnswerOutcome::Applied(AppliedCommandOutcome::RunStartedWithSignal { .. })
        ),
        "the held call was applied"
    );
}

#[tokio::test]
async fn a_held_signal_or_start_stores_key_run_ending_and_key_run_ended_inside_its_window() {
    let h = held_fixture().await;
    let item = keyed_item(&h, "dur.peer", "peer-1");
    let call = || signal_or_start_call(&item, b"1", SignalDedup::ByRequestId);
    let started = hold_signal_or_start(&h, None, &call()).await;
    assert_eq!(relay(&h, None).await.applied, 1);
    let run = started.command_id;
    let running = drive_into_ending(&h, run, "dur.peer").await;
    let ending = hold_signal_or_start(&h, None, &call()).await;
    assert_eq!(relay(&h, None).await.refused.len(), 1);
    assert_eq!(
        answer_of(&h, &ending).await,
        refused(CallRefusedAtApply::Signal(
            SignalRefusedAtApply::KeyRunEnding {
                workflow_run_id: run
            }
        ))
    );
    let echoed = running.ctx.raw_input[1..].to_vec();
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(echoed), None)
        .await;
    let _ended = turn(&h, |ctx| Box::pin(asks_then_ends_with_an_open_step(ctx))).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);
    let ended = hold_signal_or_start(&h, None, &call()).await;
    assert_eq!(relay(&h, None).await.refused.len(), 1);
    let answer = answer_of(&h, &ended).await;
    assert!(
        matches!(
            answer,
            CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::Signal(
                SignalRefusedAtApply::KeyRunEndedInsideWindow {
                    workflow_run_id,
                    window_ends_at: Some(_),
                }
            )) if workflow_run_id == run
        ),
        "got {answer:?}"
    );
}

#[tokio::test]
async fn a_held_signal_or_start_stores_the_refusals_of_the_open_runs_signal_and_of_its_start() {
    let h = held_fixture().await;
    let full_item = keyed_item(&h, "dur.peer", "full-1");
    let full = hold_signal_or_start(
        &h,
        None,
        &signal_or_start_call(&full_item, b"1", SignalDedup::ByRequestId),
    )
    .await;
    let conflict_item = keyed_item(&h, "dur.peer", "conflict-1");
    let by_key = || SignalDedup::ByKey("d-9".to_owned());
    let conflict = signal_or_start_call(&conflict_item, b"1", by_key());
    let conflict = hold_signal_or_start(&h, None, &conflict).await;
    assert_eq!(relay(&h, None).await.applied, 2);
    for payload in [b"2", b"3", b"4"] {
        let _buffered = send(&h, request(&h, full.command_id, "dur.peer", "ask", payload))
            .await
            .expect("buffered");
    }
    let mut holder =
        WorkflowStartItem::new("dur.limited", Some(1), h.workflow_class_id, b"{}".to_vec());
    holder.declared_run_limit = Some(DeclaredRunLimitBinding::whole("held.refuse"));
    let holder = prepare_workflow_start(&holder, &Default::default()).expect("holder");
    let _holder = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &holder,
        StartMode::Fresh,
    )
    .await
    .expect("the holder takes the place");
    let mut limited = keyed_item(&h, "dur.limited", "limited-1");
    limited.declared_run_limit = Some(DeclaredRunLimitBinding::whole("held.refuse"));

    let full_again = signal_or_start_call(&full_item, b"5", SignalDedup::ByRequestId);
    let full_again = hold_signal_or_start(&h, None, &full_again).await;
    let conflicting = signal_or_start_call(&conflict_item, b"other", by_key());
    let conflicting = hold_signal_or_start(&h, None, &conflicting).await;
    let limited = signal_or_start_call(&limited, b"1", SignalDedup::ByRequestId);
    let limited = hold_signal_or_start(&h, None, &limited).await;
    assert_eq!(relay(&h, None).await.refused.len(), 3);
    assert_eq!(
        answer_of(&h, &full_again).await,
        refused(CallRefusedAtApply::Signal(
            SignalRefusedAtApply::BufferFull {
                workflow_run_id: full.command_id,
                buffer_limit: 4,
            }
        ))
    );
    assert!(matches!(
        answer_of(&h, &conflicting).await,
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::Signal(
            SignalRefusedAtApply::DedupKeyConflict { workflow_run_id, .. }
        )) if workflow_run_id == conflict.command_id
    ));
    assert!(matches!(
        answer_of(&h, &limited).await,
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::RunLimitFull { .. })
    ));
    id_range_purged_before_the_apply_is_stored(&h).await;
}

/// A held signal-or-start whose id range a purge marked after the caller's
/// commit and before the apply stores `IdRangeClosed`.
async fn id_range_purged_before_the_apply_is_stored(h: &GraphTestHarness) {
    let item = keyed_item(h, "dur.peer", "closed-1");
    let call = signal_or_start_call(&item, b"1", SignalDedup::ByRequestId);
    let held = hold_signal_or_start(h, None, &call).await;
    let client = crate::test_support::connect(h.db.url()).await;
    let closed = client
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 2, closed_at = perennial.perennial_now(), purged_at = perennial.perennial_now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&h.workflow_class_id, &held.command_id],
        )
        .await
        .expect("close and purge the range");
    assert_eq!(closed, 1);
    assert_eq!(relay(h, None).await.refused.len(), 1);
    assert!(matches!(
        answer_of(h, &held).await,
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::IdRangeClosed { .. })
    ));
}

#[tokio::test]
async fn a_key_that_moves_during_the_apply_rolls_back_to_the_savepoint_and_the_next_try_signals_the_keys_new_run(
) {
    let h = held_fixture().await;
    let item = keyed_item(&h, "dur.peer", "moving-1");
    let started = signal_or_start_call(&item, b"1", SignalDedup::ByRequestId);
    let started = hold_signal_or_start(&h, None, &started).await;
    assert_eq!(relay(&h, None).await.applied, 1);
    let first_run = started.command_id;
    let second_run = h.start_graph("dur.peer", 1, b"{}").await;
    let moved = signal_or_start_call(&item, b"2", SignalDedup::ByRequestId);
    let moved = hold_signal_or_start(&h, None, &moved).await;

    let client = crate::test_support::connect(h.db.url()).await;
    client.batch_execute("BEGIN").await.expect("begin");
    let _locked = client
        .execute(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &first_run],
        )
        .await
        .expect("hold lock X of the key's run");
    let pool = Arc::clone(&h.pool);
    let relayed = tokio::spawn(async move {
        relay_same_db_commands(&pool, StatementLog::Off, None, None, RELAY_BATCH).await
    });
    assert!(
        super::calls_tests::wait_for_lock_waiter(&h).await,
        "the relay waits for lock X of the key's run"
    );
    let _moved_key = client
        .execute(
            "UPDATE perennial.perennial_idempotency_keys SET subject_id = $2 \
             WHERE subject_kind = 2 AND subject_id = $1",
            &[&first_run, &second_run],
        )
        .await
        .expect("move the key");
    client.batch_execute("COMMIT").await.expect("commit");
    let report = relayed.await.expect("join").expect("relay");
    assert_eq!((report.applied, report.transient_deferred), (1, 0));
    let answer = answer_of(&h, &moved).await;
    assert!(
        matches!(
            answer,
            CallAnswerOutcome::Applied(AppliedCommandOutcome::SignaledOpenRun { run, .. })
                if run == at(&h, second_run)
        ),
        "got {answer:?}"
    );
    let signals =
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1";
    assert_eq!(
        count(&h, signals, first_run).await,
        1,
        "only the start's signal"
    );
    assert_eq!(count(&h, signals, second_run).await, 1);
}

// ---------------------------------------------------------------------------
// Held calls through a separate app database
// ---------------------------------------------------------------------------

/// The outbox rows of one app transaction: a start (kind 1), a start batch
/// (kind 6), a signal (kind 2) and a signal-or-start (kind 5).
async fn write_outbox_calls(
    h: &GraphTestHarness,
    app_pool: &perennial_core_db::db::CorePool,
    codec: &RecordingCodec,
    run: Uuid,
) -> Vec<DeferredCallRecord> {
    let database = AppDatabaseName::parse("orders_app").expect("name");
    let outbox = AppOutbox::in_public_schema_without_notice(database.clone());
    let deadline = app_pool.caller_work_deadline();
    let mut conn = checkout_batch(app_pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let log = StatementLog::Off;
    let start =
        prepare_workflow_start(&keyed_item(h, "dur.peer", "app-start"), &Default::default())
            .expect("start");
    let batch = prepare_workflow_start_batch(
        &WorkflowStartBatch::new(vec![
            keyed_item(h, "dur.peer", "app-batch-a"),
            keyed_item(h, "dur.peer", "app-batch-b"),
        ]),
        &Default::default(),
    )
    .expect("batch");
    let signal = prepared(request(h, run, "dur.sig", "ask", b"\"app\""));
    let item = keyed_item(h, "dur.peer", "app-sos");
    let signal_or_start = signal_or_start_call(&item, b"1", SignalDedup::ByRequestId);
    let retention = outbox_retention_of_class(h.db.url(), h.workflow_class_id).await;
    let calls = vec![
        outbox_start_in_tx(&mut tx, log, &outbox, &start, retention, deadline)
            .await
            .expect("start"),
        outbox_start_batch_in_tx(&mut tx, log, &outbox, &batch, None, retention, deadline)
            .await
            .expect("batch"),
        outbox_signal_in_tx(&mut tx, log, &outbox, with(codec), &signal, deadline)
            .await
            .expect("signal"),
        outbox_signal_or_start_in_tx(
            &mut tx,
            log,
            &outbox,
            with(codec),
            &signal_or_start,
            retention,
            deadline,
        )
        .await
        .expect("signal-or-start"),
    ];
    tx.commit(deadline).await.expect("commit");
    calls
}

#[tokio::test]
async fn held_starts_signals_and_signal_or_start_calls_from_a_separate_app_database_are_relayed_and_answered(
) {
    let h = held_fixture().await;
    let app_db = TestDatabase::create_empty().await;
    let app_pool = session_core_pool_for_test_url(app_db.url(), 4);
    let outbox = AppOutbox::in_public_schema_without_notice(
        AppDatabaseName::parse("orders_app").expect("name"),
    );
    ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let codec = RecordingCodec::new();
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let calls = write_outbox_calls(&h, &app_pool, &codec, run).await;
    for call in &calls {
        let answer = call_answer_outbox(&h.pool, &app_pool, StatementLog::Off, &outbox, call)
            .await
            .expect("answer");
        assert_eq!(answer, CallAnswerOutcome::NotYetApplied);
    }
    let report = relay_app_outbox(
        &h.pool,
        &app_pool,
        &outbox,
        StatementLog::Off,
        None,
        with(&codec),
        RELAY_BATCH,
    )
    .await
    .expect("relay");
    assert_eq!((report.applied, report.refused.len()), (4, 0));
    let mut answers = Vec::new();
    for call in &calls {
        let answer = call_answer_outbox(&h.pool, &app_pool, StatementLog::Off, &outbox, call)
            .await
            .expect("answer");
        answers.push(answer);
    }
    assert!(
        matches!(
            answers.as_slice(),
            [
                CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowStarted { .. }),
                CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowBatchApplied {
                    started_count: 2,
                    ..
                }),
                CallAnswerOutcome::Applied(AppliedCommandOutcome::SignalSent { .. }),
                CallAnswerOutcome::Applied(AppliedCommandOutcome::RunStartedWithSignal { .. }),
            ]
        ),
        "got {answers:?}"
    );
    let signal_id = calls[2].command_id;
    let calls_seen = codec.take_calls();
    let decoded_held = CodecCall::Decode(CodecRole::SignalPayload, CodecRoot::HeldCall(signal_id));
    let encoded_run = CodecCall::Encode(CodecRole::SignalPayload, CodecRoot::workflow_run(run));
    assert!(calls_seen.contains(&decoded_held));
    assert!(calls_seen.contains(&encoded_run));
    let client = crate::test_support::connect(app_db.url()).await;
    let left: i64 = client
        .query_one("SELECT count(*) FROM perennial_app_outbox", &[])
        .await
        .expect("outbox")
        .get(0);
    assert_eq!(left, 0, "every outbox row is deleted after commit");
}

// ---------------------------------------------------------------------------
// A held signal to a run that the call does not find
// ---------------------------------------------------------------------------

/// The advisory lock namespace of the shared admission of an id range.
const LOCK_NS_ID_RANGE: i32 = 1_213_354_825;

/// A harness whose workflow class has a higher id than a period class and a
/// forever class: the class of the run is not the lowest.
async fn fixture_with_classes_below() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(durable("dur.sig").with_signal("approval", 2))
        .with_workflow_class_below(
            perennial_core_model::core::declarations::RetentionKind::Period { days: 7 },
        )
        .with_workflow_class_below(perennial_core_model::core::declarations::RetentionKind::Forever)
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

/// The ranges that open transactions in `h`'s database hold by the shared
/// admission lock. Scoped to `current_database()` because `pg_locks` is
/// cluster-wide and parallel tests run in sibling databases on the same server.
async fn admitted_ranges(h: &GraphTestHarness) -> Vec<i32> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query(
            "SELECT objid::integer FROM pg_locks \
             WHERE locktype = 'advisory' \
               AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
               AND classid = $1::oid \
               AND mode = 'ShareLock' \
               AND granted \
             ORDER BY objid",
            &[&LOCK_NS_ID_RANGE.cast_unsigned()],
        )
        .await
        .expect("the admission locks")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The held signal to a run that the call did not find, for the run `run`.
fn signal_not_yet_located(h: &GraphTestHarness, run: Uuid, holding_class: i16) -> PreparedSignal {
    prepared(request(h, run, "dur.sig", "approval", b"\"yes\""))
        .for_run_not_yet_located(holding_class)
}

#[tokio::test]
async fn a_held_signal_to_a_run_that_the_call_does_not_find_admits_the_range_of_every_workflow_class_with_a_period(
) {
    let h = fixture_with_classes_below().await;
    let classes: Vec<i16> = crate::test_support::connect(h.db.url())
        .await
        .query(
            "SELECT retention_class_id FROM perennial.perennial_retention_classes \
             WHERE family = 2 ORDER BY retention_class_id",
            &[],
        )
        .await
        .expect("the workflow classes")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        classes.len(),
        3,
        "a period class, a forever class and the harness class"
    );
    assert_eq!(classes.last().copied(), Some(h.workflow_class_id));
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let signal = signal_not_yet_located(&h, run, classes[0]);

    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let held = signal_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        main_database(),
        None,
        &signal,
        deadline,
    )
    .await
    .expect("held");
    let admitted = admitted_ranges(&h).await;
    assert_eq!(
        admitted.len(),
        2,
        "the two period classes are admitted, the forever class has no range: {admitted:?}"
    );
    let entries: Vec<i16> = held
        .call
        .located_entries()
        .expect("a call on the Perennial database has a class for each entry")
        .into_iter()
        .map(|(_, class)| class)
        .collect();
    assert_eq!(
        entries, classes,
        "every workflow class has an entry of the call"
    );
    roll_back(tx, deadline).await.expect("rollback");
    assert!(
        admitted_ranges(&h).await.is_empty(),
        "the rollback releases the admission"
    );
}

#[tokio::test]
async fn a_held_signal_to_a_run_of_a_class_that_is_not_the_lowest_applies() {
    let h = fixture_with_classes_below().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let lowest: i16 = crate::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT min(retention_class_id) FROM perennial.perennial_retention_classes WHERE family = 2",
            &[],
        )
        .await
        .expect("the lowest workflow class")
        .get(0);
    assert_ne!(lowest, h.workflow_class_id);
    let call = hold_signal(&h, None, &signal_not_yet_located(&h, run, lowest)).await;
    assert_eq!(answer_of(&h, &call).await, CallAnswerOutcome::NotYetApplied);
    let report = relay(&h, None).await;
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    let signals =
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1";
    assert_eq!(
        count(&h, signals, run).await,
        1,
        "the run of the higher class got the signal"
    );
}

#[tokio::test]
async fn admitted_ranges_ignores_advisory_locks_in_sibling_databases() {
    let h = fixture_with_classes_below().await;
    let mut sibling_client = crate::test_support::connect(&crate::test_support::server_url()).await;
    let tx = sibling_client.transaction().await.expect("sibling tx");
    tx.execute(
        "SELECT pg_advisory_xact_lock_shared($1, $2)",
        &[&LOCK_NS_ID_RANGE, &999_i32],
    )
    .await
    .expect("sibling advisory lock");

    assert!(
        admitted_ranges(&h).await.is_empty(),
        "admitted_ranges must ignore advisory locks held in other databases"
    );
    tx.rollback().await.expect("rollback sibling tx");
}
