//! Live PostgreSQL tests of a relayed command whose run belongs to an id range
//! that is missing or closed. The caller committed the command days before the
//! relay reaches it: the command is applied, the commands after it are applied
//! too, and a range that retention took stays as it is.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Days, Duration as ChronoDuration, Utc};
use uuid::Uuid;

use super::worker_pass_tests::{
    commit_outbox_call, held_answer, hold_keyed_send, outbox_answer, outbox_ids, relay_world_with,
    OutboxCall, RelayWorld, WorldWake,
};
use super::{
    relay_app_outbox, relay_same_db_commands, CallOfNewerVersion, CallWithoutRange, RelayPassReport,
};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, TaskHandlerOutcome,
};
use perennial_core_model::core::config::app_databases::OutboxSchema;
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use perennial_core_store::broker::outbox::{
    encode_workflow_rerun_payload, outbox_send_batch_in_tx, outbox_signal_or_start_in_tx,
    outbox_start_batch_in_tx, CallAnswerOutcome, CallRefusedAtApply, CallerCommandKind,
    HeldCallOrigin, WorkflowRerunCommand, FIXTURE_RETENTION,
};
use perennial_core_store::broker::partition_maintenance::{
    close_eligible_ranges, ensure_partition_coverage, lookup_range_for_id,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::commands::{CloseOptions, CoverageOptions};
use perennial_core_store::history::enqueue::{
    prepare_task_send, prepare_task_send_batch, PrepareSendConfig, PreparedTaskSend, TaskSendBatch,
    TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::mint_task_id_at;
use perennial_core_store::history::outcomes::{PartitionRangeRow, RangeState};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal_or_start, PreparedSignalOrStart, SignalDedup, SignalMatchKey,
    SignalOrStartRequest, SignalSender,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PreparedWorkflowStart,
    WorkflowStartBatch, WorkflowStartItem,
};

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("run_range_tests_checkout", "SELECT 1", &[]);

const SECONDS_PER_DAY: i64 = 86_400;

/// A relay world whose relay does not run by itself.
async fn world() -> RelayWorld {
    let wake = WorldWake::Poll(Duration::from_secs(1));
    relay_world_with(wake, OutboxSchema::public()).await
}

/// One relay pass over the outbox of the app database.
async fn outbox_pass(world: &RelayWorld) -> RelayPassReport {
    let (perennial, app, log) = (&world.h.pool, &world.app_pool, StatementLog::Off);
    relay_app_outbox(perennial, app, &world.outbox, log, None, None, RELAY_BATCH)
        .await
        .expect("a relay pass over the outbox")
}

/// One relay pass over the held commands of the Perennial database.
async fn held_pass(world: &RelayWorld) -> RelayPassReport {
    relay_same_db_commands(&world.h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("a relay pass over the held commands")
}

async fn database_now(h: &GraphTestHarness) -> DateTime<Utc> {
    h.db.client()
        .query_one("SELECT perennial.perennial_now()", &[])
        .await
        .expect("read the clock of the database")
        .get(0)
}

/// A run id with a time `days` days from the clock of the database.
async fn id_of_day(h: &GraphTestHarness, days: i64) -> Uuid {
    let at = database_now(h).await + ChronoDuration::days(days);
    mint_task_id_at(at.timestamp_millis()).expect("a run id")
}

fn send_item(h: &GraphTestHarness, run: Uuid) -> TaskSendItem {
    let mut item = TaskSendItem::new("t.echo", h.task_class_id, b"{\"order\":1}".to_vec());
    item.task_run_id = Some(run);
    item
}

fn send_of(h: &GraphTestHarness, run: Uuid) -> PreparedTaskSend {
    prepare_task_send(&send_item(h, run), &PrepareSendConfig::default()).expect("a valid send")
}

fn keyed_send_of(h: &GraphTestHarness, run: Uuid, input: &[u8]) -> PreparedTaskSend {
    let mut item = send_item(h, run);
    item.plain_input = input.to_vec();
    item.once = Some(SendOnce::new("order-7", 3_600).expect("a key"));
    prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid keyed send")
}

fn start_item(h: &GraphTestHarness, run: Uuid) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new("wf.sig", Some(1), h.workflow_class_id, b"{}".to_vec());
    item.workflow_run_id = Some(run);
    item
}

fn start_of(h: &GraphTestHarness, run: Uuid) -> PreparedWorkflowStart {
    prepare_workflow_start(&start_item(h, run), &Default::default()).expect("a valid start")
}

fn signal_or_start_of(h: &GraphTestHarness, run: Uuid) -> PreparedSignalOrStart {
    let mut keyed = start_item(h, run);
    keyed.once = Some(SendOnce::new("ask-7", 3_600).expect("a key"));
    let request = SignalOrStartRequest {
        start: prepare_workflow_start(&keyed, &Default::default()).expect("a valid keyed start"),
        signal_name: "ask".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
    };
    prepare_signal_or_start(request, SignalSender::Caller).expect("a valid signal-or-start")
}

/// The id range that holds `run` in `class`.
async fn range_of(h: &GraphTestHarness, class: i16, run: Uuid) -> Option<PartitionRangeRow> {
    let deadline = h.pool.caller_work_deadline();
    lookup_range_for_id(&h.pool, StatementLog::Off, class, run, deadline)
        .await
        .expect("read the id range of a run")
}

async fn state_of_range(h: &GraphTestHarness, class: i16, run: Uuid) -> Option<RangeState> {
    range_of(h, class, run).await.map(|range| range.state)
}

fn assert_closed(state: Option<RangeState>) {
    assert!(
        matches!(
            state,
            Some(RangeState::Closed {
                purged_at: None,
                ..
            })
        ),
        "the range of the call is closed: {state:?}"
    );
}

async fn cover(h: &GraphTestHarness, options: &CoverageOptions) {
    let covered = ensure_partition_coverage(&h.pool, StatementLog::Off, options)
        .await
        .expect("a coverage pass");
    assert!(covered.failures.is_empty(), "{:?}", covered.failures);
}

/// Makes the id ranges of today and of the `days` days after it.
async fn cover_the_next(h: &GraphTestHarness, days: u64) {
    let today = database_now(h).await.date_naive();
    let last = today + Days::new(days);
    let options = CoverageOptions {
        explicit_dates: Some((today, last)),
        ..CoverageOptions::default()
    };
    cover(h, &options).await;
}

async fn close_ended_ranges(h: &GraphTestHarness) {
    let closed = close_eligible_ranges(&h.pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    assert!(closed.failures.is_empty(), "{:?}", closed.failures);
}

/// Lets `days` days pass with no relay. Then a worker makes the id ranges of
/// today, and closes the ranges of the days that are over.
async fn days_pass(h: &GraphTestHarness, days: i64) {
    h.advance_clock(days * SECONDS_PER_DAY).await;
    cover(h, &CoverageOptions::default()).await;
    close_ended_ranges(h).await;
}

fn assert_applied(answer: &CallAnswerOutcome) {
    assert!(
        matches!(answer, CallAnswerOutcome::Applied(_)),
        "the call is applied: {answer:?}"
    );
}

// ---------------------------------------------------------------------------
// No range
// ---------------------------------------------------------------------------

/// All workers were stopped on the day of the calls, so no coverage pass made
/// the ranges of that day.
#[tokio::test]
async fn a_call_of_a_day_that_never_got_an_id_range_is_applied_and_so_is_the_call_after_it() {
    let world = world().await;
    let h = &world.h;
    let late_send = send_of(h, id_of_day(h, -3).await);
    let late_start = start_of(h, id_of_day(h, -3).await);
    let fresh_send = send_of(h, id_of_day(h, 0).await);
    assert_eq!(
        range_of(h, h.task_class_id, late_send.task_run_id).await,
        None
    );
    let calls = [
        commit_outbox_call(&world, OutboxCall::Send(&late_send)).await,
        commit_outbox_call(&world, OutboxCall::Start(&late_start)).await,
        commit_outbox_call(&world, OutboxCall::Send(&fresh_send)).await,
    ];

    let pass = outbox_pass(&world).await;

    assert_eq!((pass.applied, pass.transient_deferred), (3, 0), "{pass:?}");
    for call in &calls {
        assert_applied(&outbox_answer(&world, call).await);
    }
    assert!(outbox_ids(&world).await.is_empty(), "each row is deleted");
    for (class, run) in [
        (h.task_class_id, late_send.task_run_id),
        (h.workflow_class_id, late_start.workflow_run_id),
    ] {
        assert_eq!(
            state_of_range(h, class, run).await,
            Some(RangeState::Open),
            "the range of the run {run} was made"
        );
    }
    let mut claimed = Vec::new();
    while let Some(running) = h.claim_and_begin_one_task().await {
        claimed.push(running.claimed.task_run_id);
    }
    claimed.sort_unstable();
    assert_eq!(claimed, [late_send.task_run_id, fresh_send.task_run_id]);
    world.teardown().await;
}

/// In a rolling deploy, a worker of the old version reads a call that a client of
/// the new version wrote. The call waits for a worker of the new version, which
/// the last pass stands for, with the row as this version writes it.
#[tokio::test]
async fn a_call_of_a_newer_client_waits_for_a_newer_worker_and_is_never_refused() {
    const NEWER_VERSION: u8 = 200;
    let world = world().await;
    let h = &world.h;
    let of_newer = send_of(h, id_of_day(h, 0).await);
    let of_this = send_of(h, id_of_day(h, 0).await);
    let waiting = commit_outbox_call(&world, OutboxCall::Send(&of_newer)).await;
    let behind = commit_outbox_call(&world, OutboxCall::Send(&of_this)).await;
    let this_version = change_version(&world, waiting.command_id, NEWER_VERSION).await;

    let pass = outbox_pass(&world).await;

    assert_eq!((pass.applied, pass.refused.len()), (1, 0), "{pass:?}");
    let left = CallOfNewerVersion {
        command_id: waiting.command_id,
        payload_version: NEWER_VERSION,
    };
    assert_eq!(pass.waiting_for_newer_worker, [left]);
    assert_applied(&outbox_answer(&world, &behind).await);
    assert_eq!(outbox_ids(&world).await, [waiting.command_id]);

    let _newer = change_version(&world, waiting.command_id, this_version).await;
    let by_newer_worker = outbox_pass(&world).await;
    assert_eq!(by_newer_worker.applied, 1, "{by_newer_worker:?}");
    assert_applied(&outbox_answer(&world, &waiting).await);
    world.teardown().await;
}

/// Writes the payload version `version` into the outbox row `command_id`. Gives
/// the version that it had.
async fn change_version(world: &RelayWorld, command_id: Uuid, version: u8) -> u8 {
    let read = "SELECT get_byte(payload, 0) FROM public.perennial_app_outbox WHERE command_id = $1";
    let row = world.app_db.client().query_one(read, &[&command_id]).await;
    let before: i32 = row.expect("read the version of the row").get(0);
    let write = "UPDATE public.perennial_app_outbox SET payload = set_byte(payload, 0, $2) \
                 WHERE command_id = $1";
    let changed = world
        .app_db
        .client()
        .execute(write, &[&command_id, &i32::from(version)])
        .await
        .expect("change the version of the row");
    assert_eq!(changed, 1);
    u8::try_from(before).expect("one byte")
}

/// The clock of the caller was ten days ahead: no range of that day exists,
/// and none is made before the day begins.
#[tokio::test]
async fn a_call_ahead_of_every_id_range_waits_for_its_day_and_does_not_hold_back_the_call_after_it()
{
    let world = world().await;
    let h = &world.h;
    h.install_test_clock().await;
    let ahead = send_of(h, id_of_day(h, 10).await);
    let fresh = send_of(h, id_of_day(h, 0).await);
    let waiting = commit_outbox_call(&world, OutboxCall::Send(&ahead)).await;
    let behind = commit_outbox_call(&world, OutboxCall::Send(&fresh)).await;

    let pass = outbox_pass(&world).await;

    assert_eq!((pass.applied, pass.transient_deferred), (1, 0), "{pass:?}");
    let without_range = CallWithoutRange {
        command_id: waiting.command_id,
        retention_class_id: h.task_class_id,
        run_id: ahead.task_run_id,
    };
    assert_eq!(pass.waiting_for_range, [without_range]);
    assert_applied(&outbox_answer(&world, &behind).await);
    assert_eq!(
        outbox_answer(&world, &waiting).await,
        CallAnswerOutcome::NotYetApplied
    );
    assert_eq!(
        range_of(h, h.task_class_id, ahead.task_run_id).await,
        None,
        "no range is made before its day begins"
    );

    h.advance_clock(10 * SECONDS_PER_DAY).await;
    let on_its_day = outbox_pass(&world).await;
    assert_eq!(on_its_day.applied, 1, "{on_its_day:?}");
    assert_applied(&outbox_answer(&world, &waiting).await);
    world.teardown().await;
}

// ---------------------------------------------------------------------------
// A closed range
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_held_call_whose_id_range_closed_before_the_relay_reached_it_is_applied_and_the_range_closes_again(
) {
    let world = world().await;
    let h = &world.h;
    h.install_test_clock().await;
    let send = keyed_send_of(h, id_of_day(h, 0).await, b"{\"order\":1}");
    let call = hold_keyed_send(h, &send).await;
    days_pass(h, 2).await;
    let (class, run) = (h.task_class_id, send.task_run_id);
    assert_closed(state_of_range(h, class, run).await);

    let pass = held_pass(&world).await;

    assert_eq!((pass.applied, pass.refused.len()), (1, 0), "{pass:?}");
    assert_applied(&held_answer(&world, &call).await);
    assert_eq!(state_of_range(h, class, run).await, Some(RangeState::Open));
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("a worker claims the run of the call");
    assert_eq!(running.claimed.task_run_id, run);
    close_ended_ranges(h).await;
    assert_eq!(
        state_of_range(h, class, run).await,
        Some(RangeState::Open),
        "the open run holds its range"
    );
    let completed = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&running, completed, None).await;
    close_ended_ranges(h).await;
    assert_closed(state_of_range(h, class, run).await);
    world.teardown().await;
}

/// The runs of the calls of [`commit_a_call_of_each_kind`], each in the range
/// of a day of its own.
struct RunsOfCalls {
    tasks: Vec<Uuid>,
    workflows: Vec<Uuid>,
}

/// Commits one call of each kind that makes a run into the outbox. No two
/// calls share an id range.
async fn commit_a_call_of_each_kind(world: &RelayWorld) -> RunsOfCalls {
    let h = &world.h;
    let send = send_of(h, id_of_day(h, 0).await);
    let batch = [id_of_day(h, 1).await, id_of_day(h, 2).await];
    let start = start_of(h, id_of_day(h, 0).await);
    let start_batch = [id_of_day(h, 1).await, id_of_day(h, 2).await];
    let signal_or_start = signal_or_start_of(h, id_of_day(h, 3).await);
    let tasks = vec![send.task_run_id, batch[0], batch[1]];
    let workflows = vec![
        start.workflow_run_id,
        start_batch[0],
        start_batch[1],
        signal_or_start.new_run_id(),
    ];
    let _sent = commit_outbox_call(world, OutboxCall::Send(&send)).await;
    let _started = commit_outbox_call(world, OutboxCall::Start(&start)).await;
    let batch = prepare_task_send_batch(
        &TaskSendBatch::new(batch.map(|run| send_item(h, run)).to_vec()),
        &PrepareSendConfig::default(),
    )
    .expect("a valid send batch");
    let start_batch = prepare_workflow_start_batch(
        &WorkflowStartBatch::new(start_batch.map(|run| start_item(h, run)).to_vec()),
        &Default::default(),
    )
    .expect("a valid start batch");

    let deadline = world.app_pool.caller_work_deadline();
    let mut conn = checkout_batch(&world.app_pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection on the app database");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let (log, outbox, retention) = (StatementLog::Off, &world.outbox, FIXTURE_RETENTION);
    let _batch = outbox_send_batch_in_tx(&mut tx, log, outbox, &batch, None, retention, deadline)
        .await
        .expect("the send batch");
    let _start_batch = outbox_start_batch_in_tx(
        &mut tx,
        log,
        outbox,
        &start_batch,
        None,
        retention,
        deadline,
    )
    .await
    .expect("the start batch");
    let _signal_or_start = outbox_signal_or_start_in_tx(
        &mut tx,
        log,
        outbox,
        None,
        &signal_or_start,
        retention,
        deadline,
    )
    .await
    .expect("the signal-or-start");
    tx.commit(deadline).await.expect("commit the caller");
    RunsOfCalls { tasks, workflows }
}

#[tokio::test]
async fn an_outbox_call_of_each_kind_whose_id_range_closed_is_applied() {
    let world = world().await;
    let h = &world.h;
    h.install_test_clock().await;
    cover_the_next(h, 4).await;
    let runs = commit_a_call_of_each_kind(&world).await;
    days_pass(h, 6).await;
    let of_tasks = runs.tasks.iter().map(|run| (h.task_class_id, *run));
    let of_workflows = runs.workflows.iter().map(|run| (h.workflow_class_id, *run));
    let ranges: Vec<(i16, Uuid)> = of_tasks.chain(of_workflows).collect();
    for (class, run) in &ranges {
        assert_closed(state_of_range(h, *class, *run).await);
    }

    let pass = outbox_pass(&world).await;

    assert_eq!(
        (pass.applied, pass.refused.len(), pass.transient_deferred),
        (5, 0, 0),
        "{pass:?}"
    );
    assert!(outbox_ids(&world).await.is_empty(), "each row is deleted");
    for (class, run) in &ranges {
        assert_eq!(
            state_of_range(h, *class, *run).await,
            Some(RangeState::Open),
            "the range of the run {run}"
        );
    }
    world.teardown().await;
}

/// Holds a rerun of a workflow run, as the call of a keyed rerun writes its
/// row. The relay does not read the source of a held rerun again.
async fn hold_workflow_rerun(h: &GraphTestHarness, run: Uuid) {
    let source = id_of_day(h, 0).await;
    let command = WorkflowRerunCommand {
        source: WorkflowRunLocation {
            workflow_run_id: source,
            retention_class_id: h.workflow_class_id,
        },
        rerun_root_workflow_run_id: source,
        start: start_of(h, run),
    };
    let payload =
        encode_workflow_rerun_payload(&command, HeldCallOrigin::Caller).expect("a payload");
    let kind = CallerCommandKind::WorkflowRerun.to_db_code();
    h.db.client()
        .execute(
            "INSERT INTO perennial.perennial_caller_commands \
                 (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail) \
             VALUES ($1, perennial.perennial_now(), NULL, $2, 1, NULL, $3, NULL)",
            &[&run, &kind, &payload],
        )
        .await
        .expect("hold the rerun");
}

#[tokio::test]
async fn a_held_workflow_rerun_whose_id_range_closed_is_applied() {
    let world = world().await;
    let h = &world.h;
    h.install_test_clock().await;
    let run = id_of_day(h, 0).await;
    hold_workflow_rerun(h, run).await;
    days_pass(h, 2).await;
    assert_closed(state_of_range(h, h.workflow_class_id, run).await);

    let pass = held_pass(&world).await;

    assert_eq!((pass.applied, pass.refused.len()), (1, 0), "{pass:?}");
    assert_eq!(
        state_of_range(h, h.workflow_class_id, run).await,
        Some(RangeState::Open)
    );
    world.teardown().await;
}

#[tokio::test]
async fn a_call_that_ends_with_a_refusal_leaves_its_closed_id_range_as_it_was() {
    let world = world().await;
    let h = &world.h;
    h.install_test_clock().await;
    let late = keyed_send_of(h, id_of_day(h, 0).await, b"{\"order\":1}");
    let call = hold_keyed_send(h, &late).await;
    days_pass(h, 2).await;
    let closed = state_of_range(h, h.task_class_id, late.task_run_id).await;
    assert_closed(closed);
    let another_request = keyed_send_of(h, id_of_day(h, 0).await, b"{\"order\":2}");
    let sent = send_task(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &another_request,
        SendMode::Fresh,
    )
    .await;
    assert!(sent.is_ok(), "another request takes the key: {sent:?}");

    let pass = held_pass(&world).await;

    assert_eq!((pass.applied, pass.refused.len()), (0, 1), "{pass:?}");
    let answer = held_answer(&world, &call).await;
    assert!(
        matches!(
            answer,
            CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::KeyConflict { .. })
        ),
        "the refusal of the send is the answer: {answer:?}"
    );
    assert_eq!(
        state_of_range(h, h.task_class_id, late.task_run_id).await,
        closed
    );
    world.teardown().await;
}

// ---------------------------------------------------------------------------
// A range that retention took, and a call that was applied before
// ---------------------------------------------------------------------------

/// The columns of a closed range after a purge, during and after its drop, and
/// while a purge works on it beside an open run.
const TAKEN_BY_RETENTION: [&str; 4] = [
    "purged_at = perennial.perennial_clock_timestamp()",
    "state = 3",
    "state = 4, dropped_at = perennial.perennial_clock_timestamp()",
    "state = 5, closed_at = NULL, purged_at = perennial.perennial_clock_timestamp()",
];

#[tokio::test]
async fn a_call_whose_id_range_retention_took_is_refused_and_the_range_stays_as_it_is() {
    let world = world().await;
    let h = &world.h;
    h.install_test_clock().await;
    cover_the_next(h, 4).await;
    let mut calls = Vec::new();
    for day in 0..4 {
        let send = send_of(h, id_of_day(h, day).await);
        let call = commit_outbox_call(&world, OutboxCall::Send(&send)).await;
        calls.push((call, send.task_run_id));
    }
    days_pass(h, 6).await;
    let mut taken = Vec::new();
    for ((_call, run), columns) in calls.iter().zip(TAKEN_BY_RETENTION) {
        let range = range_of(h, h.task_class_id, *run).await.expect("a range");
        h.db.client()
            .execute(
                &format!(
                    "UPDATE perennial.perennial_partition_ranges SET {columns} WHERE range_id = $1"
                ),
                &[&range.range_id],
            )
            .await
            .expect("let retention take the range");
        taken.push(range_of(h, h.task_class_id, *run).await);
    }

    let pass = outbox_pass(&world).await;

    assert_eq!((pass.applied, pass.refused.len()), (0, 4), "{pass:?}");
    for ((call, run), range) in calls.iter().zip(taken) {
        let answer = outbox_answer(&world, call).await;
        assert!(
            matches!(
                answer,
                CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::IdRangeClosed { .. })
            ),
            "{range:?}: {answer:?}"
        );
        assert_eq!(range_of(h, h.task_class_id, *run).await, range);
    }
    world.teardown().await;
}

/// The delete of the outbox row was lost for longer than the record of the
/// applied command is kept, and the run of the call ended.
#[tokio::test]
async fn a_call_that_was_applied_before_makes_no_second_run_when_its_closed_id_range_opens_again() {
    let world = world().await;
    let h = &world.h;
    h.install_test_clock().await;
    let send = send_of(h, id_of_day(h, 0).await);
    let _applied = commit_outbox_call(&world, OutboxCall::Send(&send)).await;
    assert_eq!(outbox_pass(&world).await.applied, 1);
    let running = h.claim_and_begin_one_task().await.expect("the run");
    let completed = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&running, completed, None).await;
    let client = h.db.client();
    let swept = client
        .execute(
            "DELETE FROM perennial.perennial_caller_commands WHERE command_id = $1",
            &[&send.task_run_id],
        )
        .await
        .expect("sweep the record of the applied command");
    assert_eq!(swept, 1);
    let call = commit_outbox_call(&world, OutboxCall::Send(&send)).await;
    days_pass(h, 2).await;
    let closed = state_of_range(h, h.task_class_id, send.task_run_id).await;
    assert_closed(closed);

    let pass = outbox_pass(&world).await;

    assert_eq!((pass.applied, pass.refused.len()), (0, 1), "{pass:?}");
    assert_eq!(
        outbox_answer(&world, &call).await,
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::TaskRunIdConflict {
            task_run_id: send.task_run_id
        })
    );
    let runs: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1",
            &[&send.task_run_id],
        )
        .await
        .expect("count the runs of the call")
        .get(0);
    assert_eq!(runs, 1);
    assert_eq!(
        state_of_range(h, h.task_class_id, send.task_run_id).await,
        closed
    );
    world.teardown().await;
}
