//! Tests of the task send operations: the answers, one refusal for each
//! domain code and for each of the three groups, the lost call text, and the
//! repeat of a lost call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use uuid::Uuid;

use super::*;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::{
    dispatch, CallCopy, CallMode, CallName, CallOrigin, CallSite, CoreOperation, LostReplyRepair,
    StatementAccess,
};
use perennial_core_db::db::CheckoutClass;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, RetryCondition, TransientCode};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::value_codec::NoValueCodec;
use perennial_core_model::core::SendOnce;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{CallField, Failure};
use perennial_core_model::refusal::{Refusal, RefusalCode, RefusalKind, RunId, TaskRunId};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode, SendTaskAnswer, SendTaskError,
};
use perennial_core_store::broker::partition_maintenance::close_eligible_ranges;
use perennial_core_store::broker::pools::{
    open_pools_for_test_url, open_pools_of_one_for_test_url,
};
use perennial_core_store::broker::repeat::{
    OptionsOfLostSend, OutcomeUnknownTaskSend, OutcomeUnknownTaskSendBatch,
};
use perennial_core_store::history::commands::CloseOptions;
use perennial_core_store::history::enqueue::TaskSendDue;
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, SendValidationError,
    TaskSendBatch, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::Uuid7Error;
use perennial_core_store::history::rerun::{TaskRerunAnswer, TaskRerunRequest};
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::text_forms::task_rerun::OutcomeUnknownTaskRerun;

const REPEAT_MODE: CallMode = CallMode {
    origin: CallOrigin::App,
    copy: CallCopy::Repeat,
};

async fn connected(fixture: &TaskSendFixture) -> Connected {
    Connected::for_test_url(fixture.pool.url()).await
}

fn config() -> PrepareSendConfig<'static> {
    PrepareSendConfig::default()
}

fn item(fixture: &TaskSendFixture, task: &str, input: &[u8]) -> TaskSendItem {
    let mut item = TaskSendItem::new(task, fixture.period_14d_class, input.to_vec());
    item.max_attempts = 2;
    item
}

async fn count_runs(fixture: &TaskSendFixture, id: Uuid) -> i64 {
    sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1")
        .bind(id)
        .fetch_one(&fixture.pool)
        .await
        .expect("count the task runs of an id")
}

async fn run_send(on: &Connected, op: SendTask) -> Result<SendTaskAnswer, Refusal> {
    dispatch(on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production).await
}

fn refused_kind<T: std::fmt::Debug>(result: Result<T, Refusal>) -> RefusalKind {
    result.expect_err("the call is refused").kind
}

#[tokio::test]
async fn a_send_writes_one_run_and_answers_sent() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let op = SendTask::prepare(&item(&fixture, "plain_task", b"{\"a\":1}"), &config())
        .expect("a valid send prepares");
    let id = op.task_run_id().uuid();
    let answer = run_send(&on, op).await.expect("the send answers");
    assert!(matches!(answer.item, SendItemOutcome::Sent { task_run_id, .. } if task_run_id == id));
    assert_eq!(count_runs(&fixture, id).await, 1);
}

#[tokio::test]
async fn a_task_attempt_send_records_sender_task_run_and_decodes_sent_by_task_run() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let sender_id = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0042);
    let fence = perennial_core_model::core::lifecycle::AttemptFence {
        task_run_id: sender_id,
        attempt: 1,
        worker_id: 1,
        claim_generation: 1,
    };
    let attempt_mode = CallMode {
        origin: CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(fence)),
        copy: CallCopy::First,
    };
    let op = SendTask::prepare(&item(&fixture, "plain_task", b"{\"a\":1}"), &config())
        .expect("a valid send prepares");
    let id = op.task_run_id().uuid();
    let answer = dispatch(&on, op, attempt_mode, &FaultSeam::Production)
        .await
        .expect("the attempt send answers");
    assert!(matches!(
        answer.item,
        SendItemOutcome::Sent { task_run_id, .. } if task_run_id == id
    ));
    let state = dispatch(
        &on,
        crate::operations::reads::ReadTaskState {
            run: TaskRunId::new(id),
            expected: crate::operations::reads::ExpectedDefinition::Any,
        },
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect("read task state");
    assert_eq!(
        state.run.origin,
        crate::operations::reads::PublicRunOrigin::SentByRun {
            run: RunId::Task(TaskRunId::new(sender_id)),
            step: None,
        }
    );
    let events =
        perennial_core_store::feed::support::assert_pending_events_known(fixture.pool.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            perennial_core_store::feed::event::FeedEvent::TaskRun(perennial_core_store::feed::event::TaskRunEvent::Sent {
                run,
                origin: perennial_core_store::feed::event::RunOrigin::SentByRun {
                    run: RunId::Task(sender),
                    step: None,
                },
                ..
            }) if *run == id && sender.uuid() == sender_id
        )),
        "expected task run sent event with SentByRun(Task({sender_id}), None): {events:?}"
    );
}

/// The origin of the run `run`, as its state read answers it.
async fn origin_of(on: &Connected, run: Uuid) -> crate::operations::reads::PublicRunOrigin {
    let read = crate::operations::reads::ReadTaskState {
        run: TaskRunId::new(run),
        expected: crate::operations::reads::ExpectedDefinition::Any,
    };
    dispatch(on, read, CallMode::FIRST_FROM_APP, &FaultSeam::Production)
        .await
        .expect("read the task state")
        .run
        .origin
}

/// The repeat of a call of a task body, from the same attempt, makes the runs
/// now, because the first call did not commit.
#[tokio::test]
async fn a_repeat_of_a_send_and_of_a_batch_of_a_task_body_records_the_run_that_sent_them() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let sender = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0043);
    let from_attempt = CallMode {
        origin: CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(
            perennial_core_model::core::lifecycle::AttemptFence {
                task_run_id: sender,
                attempt: 1,
                worker_id: 1,
                claim_generation: 1,
            },
        )),
        copy: CallCopy::First,
    };
    let send = SendTask::prepare(&item(&fixture, "plain_task", b"{}"), &config()).expect("a send");
    let batch = SendTaskBatch::prepare(
        &TaskSendBatch::new(vec![item(&fixture, "plain_task", b"{}")]),
        &config(),
    )
    .expect("a batch");
    for lost_reply in [send.lost_reply(), batch.lost_reply()] {
        let LostReplyRepair::Repeat(lost) = lost_reply else {
            panic!("a send is repaired by a repeat");
        };
        let repeat = crate::operations::repeat::Repeat::of_text(lost.text().as_str())
            .expect("the text of the lost call");
        let _repaired = dispatch(&on, repeat, from_attempt, &FaultSeam::Production)
            .await
            .expect("the repeat makes the run");
        let [RunId::Task(run)] = lost.new_runs().ids() else {
            panic!("the lost call names one task run: {lost:?}");
        };
        assert_eq!(
            origin_of(&on, run.uuid()).await,
            crate::operations::reads::PublicRunOrigin::SentByRun {
                run: RunId::Task(TaskRunId::new(sender)),
                step: None,
            },
            "the repeat of {:?}",
            lost.call()
        );
    }
}

#[tokio::test]
async fn a_send_that_fails_its_boundary_check_is_refused_invalid_call_before_dispatch() {
    let fixture = TaskSendFixture::new().await;
    let mut bad = item(&fixture, "plain_task", b"{}");
    bad.priority = 0;
    let refusal = SendTask::prepare(&bad, &config()).expect_err("priority 0 is refused");
    assert!(matches!(
        refusal.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::CountOutOfRange,
            ..
        }
    ));
    assert_eq!(refusal.subject.call, CallName::Send);
}

#[tokio::test]
async fn a_send_of_an_unregistered_task_is_refused_deploy_task_not_registered() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let op =
        SendTask::prepare(&item(&fixture, "no_such_task", b"{}"), &config()).expect("prepares");
    let kind = refused_kind(run_send(&on, op).await);
    assert_eq!(kind, RefusalKind::Deploy(DeployCode::TaskNotRegistered));
}

#[tokio::test]
async fn a_keyed_send_of_another_request_is_refused_key_conflict_with_the_existing_run() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let mut first = item(&fixture, "plain_task", b"{\"a\":1}");
    first.once = Some(SendOnce::new("k1", 60).expect("a key"));
    let first = SendTask::prepare(&first, &config()).expect("prepares");
    let first_id = first.task_run_id();
    run_send(&on, first).await.expect("the first send answers");
    let mut second = item(&fixture, "plain_task", b"{\"a\":2}");
    second.once = Some(SendOnce::new("k1", 60).expect("a key"));
    let second = SendTask::prepare(&second, &config()).expect("prepares");
    let kind = refused_kind(run_send(&on, second).await);
    assert_eq!(
        kind,
        RefusalKind::KeyConflict {
            existing: RunId::Task(first_id)
        }
    );
}

#[tokio::test]
async fn a_send_over_a_full_refuse_limit_is_refused_run_limit_full_with_its_max_open() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let mut limited = item(&fixture, "refuse_whole_task", b"{}");
    limited.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_whole"));
    let first = SendTask::prepare(&limited, &config()).expect("prepares");
    run_send(&on, first)
        .await
        .expect("the first run takes the place");
    let second = SendTask::prepare(&limited, &config()).expect("prepares");
    let kind = refused_kind(run_send(&on, second).await);
    let RefusalKind::RunLimitFull { limit, max_open } = kind else {
        panic!("expected RunLimitFull, got {kind:?}");
    };
    assert_eq!(limit.as_str(), "refuse_whole");
    assert_eq!(max_open, 1);
}

#[tokio::test]
async fn a_send_on_an_unreachable_database_is_refused_transient() {
    let unreachable = Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(
                "postgresql://postgres@127.0.0.1:1/perennial_p4_c2a_unused",
            ),
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
    );
    let op = SendTask::prepare(
        &TaskSendItem::new("plain_task", 1, b"{}".to_vec()),
        &config(),
    )
    .expect("prepares");
    let kind = refused_kind(run_send(&unreachable, op).await);
    assert!(
        matches!(
            kind,
            RefusalKind::Transient(
                TransientCode::DatabaseUnreachable | TransientCode::DatabasePoolWaitTimedOut
            )
        ),
        "got {kind:?}"
    );
}

#[tokio::test]
async fn a_send_hands_its_text_form_to_a_lost_reply_and_the_text_parses_back() {
    let fixture = TaskSendFixture::new().await;
    let op = SendTask::prepare(&item(&fixture, "plain_task", b"{\"a\":1}"), &config())
        .expect("prepares");
    let LostReplyRepair::Repeat(record) = op.lost_reply() else {
        panic!("a send repairs its lost reply by a repeat");
    };
    assert_eq!(record.call(), CallName::Send);
    assert_eq!(record.new_runs().ids(), &[RunId::Task(op.task_run_id())]);
    let parsed = OutcomeUnknownTaskSend::parse(record.text().as_str()).expect("the text parses");
    assert_eq!(&parsed.send, op.prepared());
}

fn lost_text_of(repair: LostReplyRepair) -> crate::operations::LostCallText {
    let LostReplyRepair::Repeat(record) = repair else {
        panic!("the call is repaired by a repeat");
    };
    record.text().clone()
}

/// Three calls of an app wait for the one connection of its pool, so their sends go in one
/// group. The server commits it and its reply is lost. Each call is refused with an unknown
/// outcome that names its own run, and the repeat of its record finds that run.
#[tokio::test]
async fn a_lost_reply_of_a_group_gives_each_call_the_repair_of_its_own_run() {
    let fixture = TaskSendFixture::new().await;
    let direct = connected(&fixture).await;
    let proxy = TaskFaultProxy::start_for_url(fixture.pool.url()).await;
    let pools = open_pools_of_one_for_test_url(&proxy.plaintext_url_for(fixture.pool.url()));
    let scope = ConnectedScope::WakeUpChild {
        pools: Arc::clone(&pools),
        log: StatementLog::Off,
    };
    let on = Connected::new(scope, Arc::new(NoValueCodec));
    let send = || {
        let read = fixture.plain_task.clone();
        SendTask::prepare_read(&item(&fixture, "plain_task", b"{}"), &config(), read)
            .expect("prepares")
    };
    let _knows_the_class = run_send(&on, send()).await.expect("the transaction sends");
    let sends = [send(), send(), send()];
    // The end of the reply of a statement that gave three rows.
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(b"SELECT 3\0"));

    let held = pools.main().checkout(CheckoutClass::Batch).await;
    let mut calls = Box::pin(join_all(sends.iter().map(|op| run_send(&on, op.clone()))));
    let first_poll = futures::poll!(tokio::task::unconstrained(calls.as_mut()));
    assert!(first_poll.is_pending(), "each call waits");
    drop(held);
    let refused = calls.await;

    for (op, answer) in sends.iter().zip(refused) {
        let RefusalKind::OutcomeUnknown { lost_call, why } = refused_kind(answer) else {
            panic!("the reply of the group was lost");
        };
        assert_eq!(why, WhyUnknown::ReplyLost);
        assert_eq!(lost_call.new_runs().ids(), &[RunId::Task(op.task_run_id())]);
        assert_eq!(count_runs(&fixture, op.task_run_id().uuid()).await, 1);
        let repeat = crate::operations::repeat::Repeat::of_text(lost_call.text().as_str())
            .expect("the text of the lost call");
        let _repaired = dispatch(
            &direct,
            repeat,
            CallMode::FIRST_FROM_APP,
            &FaultSeam::Production,
        )
        .await
        .expect("the repeat finds the run");
        assert_eq!(count_runs(&fixture, op.task_run_id().uuid()).await, 1);
    }
}

/// The text for a lost send costs a checksum and its letters over the whole input. A send
/// that gets its answer never writes them; a read writes the text of the whole form.
#[tokio::test]
async fn a_send_that_gets_its_answer_writes_no_letter_of_its_lost_call_text() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let op = SendTask::prepare(&item(&fixture, "plain_task", b"{\"a\":1}"), &config())
        .expect("prepares");
    let text = lost_text_of(op.lost_reply());
    let expected = OutcomeUnknownTaskSend {
        send: op.prepared().clone(),
        options: OptionsOfLostSend::AsTheCallReadThem,
    }
    .to_text()
    .expect("a short text");
    let _sent = dispatch(&on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production)
        .await
        .expect("sent");
    assert!(!text.is_written(), "the send wrote the letters");
    assert_eq!(text.as_str(), expected);
    assert!(text.is_written());
}

/// The retry condition that the lost reply of `repair` answers.
fn retry_of_lost_reply(repair: LostReplyRepair) -> RetryCondition {
    let LostReplyRepair::Repeat(record) = repair else {
        panic!("the call is repaired by a repeat");
    };
    RefusalKind::OutcomeUnknown {
        why: WhyUnknown::ReplyLost,
        lost_call: record,
    }
    .retry()
}

#[tokio::test]
async fn the_lost_reply_of_a_keyed_send_repeats_the_same_call_and_of_an_unkeyed_send_only_as_a_repeat(
) {
    let fixture = TaskSendFixture::new().await;
    let unkeyed = item(&fixture, "plain_task", b"{}");
    let mut keyed = item(&fixture, "plain_task", b"{}");
    keyed.once = Some(SendOnce::new("k-retry", 60).expect("a key"));
    let send = |item: &TaskSendItem| SendTask::prepare(item, &config()).expect("prepares");
    assert_eq!(
        retry_of_lost_reply(send(&keyed).lost_reply()),
        RetryCondition::SameCallAgain
    );
    assert_eq!(
        retry_of_lost_reply(send(&unkeyed).lost_reply()),
        RetryCondition::OnlyAsRepeat
    );
    let batch = |items: Vec<TaskSendItem>| {
        SendTaskBatch::prepare(&TaskSendBatch::new(items), &config()).expect("prepares")
    };
    assert_eq!(
        retry_of_lost_reply(batch(vec![keyed.clone()]).lost_reply()),
        RetryCondition::SameCallAgain,
        "a batch of keyed items"
    );
    assert_eq!(
        retry_of_lost_reply(batch(vec![keyed, unkeyed]).lost_reply()),
        RetryCondition::OnlyAsRepeat,
        "one item without a key is enough for a repeat only"
    );
}

#[test]
fn the_lost_reply_of_a_keyed_task_rerun_repeats_the_same_call_and_of_an_unkeyed_one_only_as_a_repeat(
) {
    let unkeyed = TaskRerunRequest::new(Uuid::from_u128(1), 1, "again");
    let mut keyed = unkeyed.clone();
    keyed.once = Some(SendOnce::new("k-rerun", 60).expect("a key"));
    let rerun = |request: TaskRerunRequest| {
        RerunTaskRun::prepare(request, "billing_task".to_owned()).expect("prepares")
    };
    assert_eq!(
        retry_of_lost_reply(rerun(keyed).lost_reply()),
        RetryCondition::SameCallAgain
    );
    assert_eq!(
        retry_of_lost_reply(rerun(unkeyed).lost_reply()),
        RetryCondition::OnlyAsRepeat
    );
}

#[tokio::test]
async fn a_repeat_of_a_committed_send_finds_the_first_copy() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let op = SendTask::prepare(&item(&fixture, "plain_task", b"{\"a\":1}"), &config())
        .expect("prepares");
    let id = op.task_run_id().uuid();
    run_send(&on, op.clone())
        .await
        .expect("the first copy commits");
    let repaired = dispatch(&on, op, REPEAT_MODE, &FaultSeam::Production)
        .await
        .expect("the repeat finds the first copy");
    assert!(matches!(
        repaired.item,
        SendItemOutcome::Sent { task_run_id, .. } | SendItemOutcome::Replayed { task_run_id, .. }
            if task_run_id == id
    ));
    assert_eq!(count_runs(&fixture, id).await, 1);
}

#[tokio::test]
async fn a_repeat_of_a_send_that_never_committed_writes_it_once() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let op = SendTask::prepare(&item(&fixture, "plain_task", b"{\"a\":1}"), &config())
        .expect("prepares");
    let id = op.task_run_id().uuid();
    dispatch(&on, op, REPEAT_MODE, &FaultSeam::Production)
        .await
        .expect("the repeat applies the exact request now");
    assert_eq!(count_runs(&fixture, id).await, 1);
}

#[tokio::test]
async fn a_repeat_after_the_id_window_closed_is_refused_first_call_not_committed() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let op = SendTask::prepare(&item(&fixture, "plain_task", b"{\"a\":1}"), &config())
        .expect("prepares");
    fixture.advance_clock(Duration::from_secs(2 * 86_400)).await;
    close_eligible_ranges(&fixture.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close the period ranges that ended");
    let failure = op
        .clone()
        .apply(&on, REPEAT_MODE)
        .await
        .expect_err("the repeat cannot find the first call");
    match failure {
        Failure::Refused { kind, .. } => {
            assert_eq!(kind, RefusalKind::RepeatRefusedFirstCallNotCommitted);
        }
        Failure::Defect(defect) => panic!("expected a refusal, got {defect:?}"),
    }
}

#[tokio::test]
async fn the_same_keyed_send_again_answers_sent_and_another_request_with_the_key_answers_replayed()
{
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let mut first = item(&fixture, "plain_task", b"{\"same\":1}");
    first.once = Some(SendOnce::new("k-same-call", 60).expect("a key"));
    let first = SendTask::prepare(&first, &config()).expect("prepares");
    let id = first.task_run_id().uuid();
    let sent = run_send(&on, first.clone()).await.expect("the first send");
    assert!(matches!(sent.item, SendItemOutcome::Sent { task_run_id, .. } if task_run_id == id));
    let again = run_send(&on, first).await.expect("the same call again");
    assert!(
        matches!(again.item, SendItemOutcome::Sent { task_run_id, .. } if task_run_id == id),
        "a lost-reply repair of this call answers Sent: {:?}",
        again.item
    );
    let mut other = item(&fixture, "plain_task", b"{\"same\":1}");
    other.once = Some(SendOnce::new("k-same-call", 60).expect("a key"));
    let other = SendTask::prepare(&other, &config()).expect("prepares");
    let replayed = run_send(&on, other)
        .await
        .expect("another request with the key");
    assert!(
        matches!(replayed.item, SendItemOutcome::Replayed { task_run_id, .. } if task_run_id == id),
        "another request with the key answers Replayed: {:?}",
        replayed.item
    );
    assert_eq!(count_runs(&fixture, id).await, 1);
}

#[tokio::test]
async fn a_repaired_keyed_send_answers_the_first_limit_disposition_after_the_queue_changes() {
    use perennial_core_store::broker::enqueue_task::SendLimitDisposition;

    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;

    // A WAIT run limit with one open place: the filler holds it, the keyed
    // send waits in state 6.
    let mut filler_item = item(&fixture, "wait_reuse_task", b"{}");
    filler_item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_reuse"));
    let filler = SendTask::prepare(&filler_item, &config()).expect("filler prepares");
    let _ = run_send(&on, filler).await.expect("filler holds the place");
    let mut waiting = item(&fixture, "wait_reuse_task", b"{\"wait\":1}");
    waiting.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_reuse"));
    waiting.once = Some(SendOnce::new("k-wait-first-answer", 60).expect("a key"));
    let waiting = SendTask::prepare(&waiting, &config()).expect("waiting send prepares");
    let waiting_id = waiting.task_run_id().uuid();
    let first = run_send(&on, waiting.clone())
        .await
        .expect("the waiting send answers");
    assert!(
        matches!(
            first.item,
            SendItemOutcome::Sent {
                limit: SendLimitDisposition::WaitingForPlace { .. },
                ..
            }
        ),
        "the first answer is WaitingForPlace: {:?}",
        first.item
    );
    sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 1, parked_at = NULL, limit_wait_seq = NULL WHERE task_run_id = $1",
    )
    .bind(waiting_id)
    .execute(&fixture.pool)
    .await
    .expect("move the waiting entry to state 1");
    let repaired = run_send(&on, waiting)
        .await
        .expect("the repaired send answers");
    assert_eq!(repaired.item, first.item);

    // A delayed limited send enters state 7 (ArrivesWhenDue); a drain moves
    // the entry to state 1, and the repair still answers ArrivesWhenDue.
    let mut delayed = item(&fixture, "wait_delayed_task", b"{\"delayed\":1}");
    delayed.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_delayed"));
    delayed.due = TaskSendDue::AfterDelay(Duration::from_secs(60));
    delayed.once = Some(SendOnce::new("k-delayed-first-answer", 60).expect("a key"));
    let delayed = SendTask::prepare(&delayed, &config()).expect("delayed send prepares");
    let delayed_id = delayed.task_run_id().uuid();
    let first_delayed = run_send(&on, delayed.clone())
        .await
        .expect("the delayed send answers");
    assert!(
        matches!(
            first_delayed.item,
            SendItemOutcome::Sent {
                limit: SendLimitDisposition::ArrivesWhenDue { .. },
                ..
            }
        ),
        "the first answer is ArrivesWhenDue: {:?}",
        first_delayed.item
    );
    sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 1, parked_at = NULL, arrives_at = NULL WHERE task_run_id = $1",
    )
    .bind(delayed_id)
    .execute(&fixture.pool)
    .await
    .expect("move the delayed entry to state 1");
    let repaired_delayed = run_send(&on, delayed)
        .await
        .expect("the repaired delayed send answers");
    assert_eq!(repaired_delayed.item, first_delayed.item);
}

#[tokio::test]
async fn two_calls_with_the_same_preassigned_run_id_are_the_same_call() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let mut first_item = item(&fixture, "plain_task", b"{\"same-call\":1}");
    first_item.once = Some(SendOnce::new("k-same-call-identity", 60).expect("a key"));
    let first = SendTask::prepare(&first_item, &config()).expect("prepares");
    let id = first.task_run_id().uuid();
    let sent = run_send(&on, first).await.expect("the first send");
    assert!(matches!(sent.item, SendItemOutcome::Sent { task_run_id, .. } if task_run_id == id));

    let mut second_item = item(&fixture, "plain_task", b"{\"same-call\":1}");
    second_item.task_run_id = Some(id);
    second_item.once = Some(SendOnce::new("k-same-call-identity", 60).expect("a key"));
    let second = SendTask::prepare(&second_item, &config()).expect("prepares");
    let again = run_send(&on, second)
        .await
        .expect("the same call by its run id");
    assert!(
        matches!(again.item, SendItemOutcome::Sent { task_run_id, .. } if task_run_id == id),
        "the same pre-assigned run id is the same call by definition: {:?}",
        again.item
    );
    assert_eq!(count_runs(&fixture, id).await, 1);
}

#[tokio::test]
async fn a_send_batch_writes_every_item_or_none() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let items: Vec<TaskSendItem> = (0..3)
        .map(|n| item(&fixture, "plain_task", format!("{{\"n\":{n}}}").as_bytes()))
        .collect();
    let op = SendTaskBatch::prepare(&TaskSendBatch::new(items), &config()).expect("prepares");
    let ids: Vec<Uuid> = op.prepared().items.iter().map(|i| i.task_run_id).collect();
    let answer = dispatch(&on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production)
        .await
        .expect("the batch answers");
    assert_eq!(answer.items.len(), 3);
    for id in ids {
        assert_eq!(count_runs(&fixture, id).await, 1);
    }
}

#[tokio::test]
async fn a_send_batch_with_one_key_conflict_names_the_item_and_writes_nothing() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let mut keyed = item(&fixture, "plain_task", b"{\"a\":1}");
    keyed.once = Some(SendOnce::new("batch-key", 60).expect("a key"));
    let first = SendTask::prepare(&keyed, &config()).expect("prepares");
    run_send(&on, first).await.expect("the first send answers");
    let mut conflicting = item(&fixture, "plain_task", b"{\"a\":2}");
    conflicting.once = Some(SendOnce::new("batch-key", 60).expect("a key"));
    let plain = item(&fixture, "plain_task", b"{\"b\":1}");
    let op = SendTaskBatch::prepare(&TaskSendBatch::new(vec![plain, conflicting]), &config())
        .expect("prepares");
    let first_id = op.prepared().items[0].task_run_id;
    let kind =
        refused_kind(dispatch(&on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production).await);
    let RefusalKind::BatchItemKeyConflict { item, .. } = kind else {
        panic!("expected BatchItemKeyConflict, got {kind:?}");
    };
    assert_eq!(item.get(), 1);
    assert_eq!(count_runs(&fixture, first_id).await, 0);
}

#[tokio::test]
async fn a_send_batch_over_a_full_refuse_limit_names_the_item() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let mut limited = item(&fixture, "refuse_whole_task", b"{}");
    limited.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_whole"));
    let batch = TaskSendBatch::new(vec![
        item(&fixture, "plain_task", b"{}"),
        limited.clone(),
        limited,
    ]);
    let op = SendTaskBatch::prepare(&batch, &config()).expect("prepares");
    let kind =
        refused_kind(dispatch(&on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production).await);
    let RefusalKind::BatchItemRunLimitFull { item, limit } = kind else {
        panic!("expected BatchItemRunLimitFull, got {kind:?}");
    };
    assert_eq!(item.get(), 2);
    assert_eq!(limit.as_str(), "refuse_whole");
}

#[tokio::test]
async fn an_empty_send_batch_is_refused_invalid_call_before_dispatch() {
    let refusal = SendTaskBatch::prepare(&TaskSendBatch::new(Vec::new()), &config())
        .expect_err("an empty batch is refused");
    assert!(matches!(
        refusal.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::BatchEmpty,
            ..
        }
    ));
}

#[tokio::test]
async fn the_lost_reply_of_a_send_batch_parses_back_with_every_item() {
    let fixture = TaskSendFixture::new().await;
    let items: Vec<TaskSendItem> = (0..4)
        .map(|n| item(&fixture, "plain_task", format!("{{\"n\":{n}}}").as_bytes()))
        .collect();
    let op = SendTaskBatch::prepare(&TaskSendBatch::new(items), &config()).expect("prepares");
    let LostReplyRepair::Repeat(record) = op.lost_reply() else {
        panic!("a batch repairs its lost reply by a repeat");
    };
    assert_eq!(record.new_runs().ids().len(), 4);
    let parsed =
        OutcomeUnknownTaskSendBatch::parse(record.text().as_str()).expect("the text parses");
    assert_eq!(&parsed.batch, op.prepared());
}

/// Sends and fails a plain task, and gives its run id.
async fn failed_source(fixture: &TaskSendFixture) -> Uuid {
    sql::query(
        "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
         VALUES (9101, 'CUSTOM_FAIL') ON CONFLICT (code) DO NOTHING",
    )
    .execute(&fixture.pool)
    .await
    .expect("seed an error code");
    let prepared =
        prepare_task_send(&item(fixture, "plain_task", b"{\"s\":1}"), &config()).expect("prepares");
    let id = match send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the source sends")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let generation: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(id)
    .bind(fixture.ids.worker_id)
    .fetch_one(&fixture.pool)
    .await
    .expect("begin the attempt");
    let status: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'CUSTOM_FAIL', \
             p_error_message => 'boom')",
    )
    .bind(id)
    .bind(fixture.period_14d_class)
    .bind(fixture.ids.worker_id)
    .bind(generation)
    .fetch_one(&fixture.pool)
    .await
    .expect("end the attempt as failed");
    assert_eq!(status, "APPLIED");
    id
}

async fn run_rerun(on: &Connected, request: TaskRerunRequest) -> Result<TaskRerunAnswer, Refusal> {
    let op =
        RerunTaskRun::prepare(request, "billing_task".to_owned()).expect("a valid rerun prepares");
    dispatch(on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production).await
}

#[tokio::test]
async fn a_rerun_of_a_failed_run_creates_a_new_run_and_a_repeat_finds_it() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let source = failed_source(&fixture).await;
    let request = TaskRerunRequest::new(source, fixture.period_14d_class, "retry");
    let op = RerunTaskRun::prepare(request, "billing_task".to_owned()).expect("prepares");
    let new_id = op.new_run().uuid();
    let answer = dispatch(
        &on,
        op.clone(),
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect("the rerun answers");
    assert!(
        matches!(answer, TaskRerunAnswer::Enqueued { new_task_run_id, .. } if new_task_run_id == new_id)
    );
    let repeated = dispatch(&on, op, REPEAT_MODE, &FaultSeam::Production)
        .await
        .expect("the repeat finds the first call");
    assert!(
        matches!(repeated, TaskRerunAnswer::AlreadyApplied { new_task_run_id, .. } if new_task_run_id == new_id)
    );
    assert_eq!(count_runs(&fixture, new_id).await, 1);
}

#[tokio::test]
async fn a_rerun_of_a_completed_run_is_refused_source_completed() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let prepared = prepare_task_send(&item(&fixture, "plain_task", b"{}"), &config()).expect("p");
    send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("sends");
    fixture
        .end_task_run_completed(prepared.task_run_id, fixture.period_14d_class)
        .await;
    let request = TaskRerunRequest::new(prepared.task_run_id, fixture.period_14d_class, "again");
    let kind = refused_kind(run_rerun(&on, request).await);
    assert_eq!(kind, RefusalKind::RerunRefusedSourceCompleted);
}

#[tokio::test]
async fn a_rerun_of_a_run_that_has_not_ended_is_refused_source_not_ended() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let prepared = prepare_task_send(&item(&fixture, "plain_task", b"{}"), &config()).expect("p");
    send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("sends");
    let request = TaskRerunRequest::new(prepared.task_run_id, fixture.period_14d_class, "early");
    let kind = refused_kind(run_rerun(&on, request).await);
    assert_eq!(kind, RefusalKind::RerunRefusedSourceNotEnded);
}

#[tokio::test]
async fn a_rerun_of_a_run_that_does_not_exist_is_refused_run_not_found_or_may_still_commit() {
    let fixture = TaskSendFixture::new().await;
    let on = connected(&fixture).await;
    let missing = perennial_core_store::history::identity::uuid7::mint_task_id().expect("an id");
    let request = TaskRerunRequest::new(missing, fixture.period_14d_class, "missing");
    let kind = refused_kind(run_rerun(&on, request).await);
    assert!(
        matches!(
            kind,
            RefusalKind::RunNotFound | RefusalKind::RunNotFoundMayStillCommit
        ),
        "got {kind:?}"
    );
}

#[tokio::test]
async fn a_rerun_with_an_empty_reason_is_refused_invalid_call() {
    let request = TaskRerunRequest::new(Uuid::from_u128(1), 1, "");
    let refusal = RerunTaskRun::prepare(request, "billing_task".to_owned())
        .expect_err("an empty reason is refused");
    assert!(matches!(
        refusal.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::TextSizeOutOfRange,
            ..
        }
    ));
}

#[test]
fn a_task_rerun_text_form_round_trips_and_refuses_another_subtag() {
    let mut request = TaskRerunRequest::new(Uuid::from_u128(7), 3, "because");
    request.command_id = Some(Uuid::from_u128(8));
    request.new_task_run_id = Some(Uuid::from_u128(9));
    request.input_override = Some(b"{\"x\":1}".to_vec());
    request.queue_override = Some("secondary".to_owned());
    request.priority = Some(10);
    request.once = Some(SendOnce::new("k", 5).expect("a key"));
    request.due =
        perennial_core_store::history::enqueue::TaskSendDue::AfterDelay(Duration::from_secs(3));
    let text = OutcomeUnknownTaskRerun {
        request: request.clone(),
        task_name: "billing_task".to_owned(),
    }
    .to_text()
    .expect("the text encodes");
    let parsed = OutcomeUnknownTaskRerun::parse(&text).expect("the text parses");
    assert_eq!(parsed.request, request);
    let send_text = OutcomeUnknownTaskSend {
        send: prepare_task_send(
            &TaskSendItem::new("plain_task", 1, b"{}".to_vec()),
            &config(),
        )
        .expect("prepares"),
        options: OptionsOfLostSend::AsTheCallReadThem,
    }
    .to_text()
    .expect("encodes");
    assert!(OutcomeUnknownTaskRerun::parse(&send_text).is_err());
}

#[test]
fn a_text_over_the_byte_cap_is_refused_before_it_is_decoded() {
    use perennial_core_model::core::id_texts::{encode_text_form, TextFormError, TextFormKind};
    let kind = TextFormKind::OutcomeUnknown;
    let mut text = encode_text_form(kind, &[]).expect("encodes");
    text.extend(std::iter::repeat_n('A', kind.max_bytes()));
    assert!(matches!(
        OutcomeUnknownTaskRerun::parse(&text),
        Err(TextFormError::TooLarge { .. })
    ));
}

#[test]
fn every_refusal_set_of_the_task_sends_holds_the_creating_deploy_code() {
    for set in [
        refusals::SEND_REFUSALS,
        refusals::SEND_BATCH_REFUSALS,
        refusals::RERUN_TASK_REFUSALS,
    ] {
        assert!(set.contains(&RefusalCode::SendsAndStartsTurnedOff));
        assert!(set.contains(&RefusalCode::OutcomeUnknown));
    }
}

#[test]
fn the_run_id_of_a_task_run_reads_back() {
    let id = TaskRunId::new(Uuid::from_u128(5));
    assert_eq!(id.uuid(), Uuid::from_u128(5));
}

fn write_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn refusal_kind_of(failure: Failure) -> RefusalKind {
    match failure {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a defect, not a refusal: {defect:?}"),
    }
}

/// A send can come before the first worker of a new database has opened the id
/// ranges. Its text says who opens them. A range that exists and is not open
/// has a text of its own.
#[test]
fn a_send_with_no_open_id_range_says_who_opens_it() {
    let text_of = |range_id: Option<i32>| {
        SendTaskError::IdRangeNotOpen {
            item_index: 0,
            retention_class_id: 3,
            range_id,
        }
        .to_string()
    };

    assert_eq!(
        text_of(None),
        "item 0: retention class 3 has no open id range for the new run; a worker opens the \
         ranges when it starts, and keeps them ahead while it runs"
    );
    assert_eq!(
        text_of(Some(17)),
        "item 0: id range 17 of retention class 3 is not open"
    );
}

/// A task that is registered and not queued is not a task that is not
/// registered: two deploy codes.
#[test]
fn a_task_that_is_not_queued_and_a_task_that_is_not_registered_answer_two_codes() {
    let site = write_site(CallName::Send);
    let not_registered = refusal_kind_of(
        SendTaskError::TaskNotRegistered {
            item_index: 0,
            task_name: "t".to_owned(),
        }
        .failure(&site),
    );
    let not_queued = refusal_kind_of(
        SendTaskError::TaskNotQueued {
            item_index: 0,
            task_name: "t".to_owned(),
        }
        .failure(&site),
    );
    assert_eq!(
        not_registered,
        RefusalKind::Deploy(DeployCode::TaskNotRegistered)
    );
    assert_eq!(not_queued, RefusalKind::Deploy(DeployCode::TaskNotQueued));
}

/// An invalid task name, an invalid queue name, an empty batch, a batch over
/// its maximum and a failed mint of a run id answer five codes.
#[test]
fn each_boundary_cause_of_a_refused_send_answers_its_own_code() {
    let site = write_site(CallName::Send);
    let invalid = |error: SendValidationError| refusal_kind_of(error.failure(&site));
    assert_eq!(
        invalid(SendValidationError::InvalidTaskName {
            name: String::new()
        }),
        RefusalKind::InvalidCall {
            code: InvalidCallCode::NameInvalid,
            field: CallField::Task
        }
    );
    assert_eq!(
        invalid(SendValidationError::InvalidQueueName {
            name: String::new()
        }),
        RefusalKind::InvalidCall {
            code: InvalidCallCode::QueueNameInvalid,
            field: CallField::Queue
        }
    );
    assert_eq!(
        invalid(SendValidationError::BatchEmpty),
        RefusalKind::InvalidCall {
            code: InvalidCallCode::BatchEmpty,
            field: CallField::Items
        }
    );
    assert_eq!(
        invalid(SendValidationError::BatchOverMaximum {
            count: 1001,
            maximum: 1000
        }),
        RefusalKind::InvalidCall {
            code: InvalidCallCode::CountOutOfRange,
            field: CallField::Items
        }
    );
    assert_eq!(
        invalid(SendValidationError::IdGenerationFailed(
            Uuid7Error::ClockOutOfRange
        )),
        RefusalKind::InvalidCall {
            code: InvalidCallCode::IdGenerationFailed,
            field: CallField::Id
        }
    );
}

/// Enters at the prepare of the rerun operation, the caller of `assigned_ids`:
/// with no ids in the request, the command id is the new run id, and it takes
/// the group of the source.
#[test]
fn a_rerun_prepares_its_new_run_in_the_group_of_its_source() {
    use perennial_core_store::history::identity::placement_group::PlacementGroup;
    use perennial_core_store::history::identity::uuid7::mint_task_id;
    for _ in 0..8 {
        let source = mint_task_id().expect("an id");
        let request = TaskRerunRequest::new(source, 1, "retry");
        let op = RerunTaskRun::prepare(request, "billing_task".to_owned()).expect("prepares");
        assert_eq!(
            PlacementGroup::of_id(op.new_run().uuid()),
            PlacementGroup::of_id(source)
        );
    }
}
