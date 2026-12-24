//! The run list against PostgreSQL: every filter, paging, the snapshot
//! position, the live scan bound and the refusals.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod ended_runs;
mod open_runs;

use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::statements::{
    HELD_TASK_RUNS, OPEN_WORKFLOW_RUNS, STOPPED_WORKFLOW_RUNS, TASK_RUNS, WORKFLOW_RUNS,
};
use super::{
    list_runs, NotCompletedEnd, OpenTaskState, RunFilter, RunForm, RunListCursor, RunListRequest,
    RunListRequestError, RunPage, RunPageScan, RunState, RunSubject, RunsBefore, TaskRunScope,
    TaskTarget, WorkflowRunScope, WorkflowTarget,
};
use crate::broker::claims::{
    claim_attempts, ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::registries::{
    ExecutionMode, RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
    WaitTarget,
};
use crate::broker::task_run_cancel::{cancel_task_run, CancelScope, TaskRunCancel};
use crate::catalog::{
    EndingTaskPolicy, PauseReason, QuarantineReason, RunEndKind, TaskRunStateCode,
    WorkflowRunStateCode,
};
use crate::client::IdClock;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::core::history::reads::pages::PageRequestError;
use crate::db::{ParameterType, TypedStatement};
use crate::test_support::partitions::covered_workflow_range;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::workflow_engine::change_waiters::TaskRunLocation;
use crate::workflow_engine::durable::recorded_calls::RecordedTaskRunCancel;
use crate::workflow_engine::durable::{
    DatabaseStepConfig, DatabaseStepTarget, DurableBodyError, DurableBodyResult,
    DurableChildRequest, DurableContext, DurableTaskRequest, InlineStepConfig,
};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::lifecycle::{CommandIssuer, WorkflowRunCommandAction};
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{GraphTestHarness, HarnessConfig};

fn request(filter: RunFilter, size: usize) -> RunListRequest {
    RunListRequest::new(filter, size, None).expect("a valid request")
}

fn one_task_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new("t.echo"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

/// A short pause so that two ids minted in turn sort in that order.
async fn tick() {
    tokio::time::sleep(Duration::from_millis(3)).await;
}

async fn feed_head(url: &str) -> i64 {
    let client = crate::test_support::connect(url).await;
    client
        .query_one(
            "SELECT next_position - 1 FROM horsies.horsies_feed_counter",
            &[],
        )
        .await
        .expect("read the feed counter")
        .get(0)
}

fn ids(page: &RunPage) -> Vec<Uuid> {
    page.items
        .iter()
        .map(|item| match item.subject {
            RunSubject::TaskRun(id) | RunSubject::WorkflowRun(id) => id,
        })
        .collect()
}

fn workflow_filter(scope: WorkflowRunScope, target: WorkflowTarget) -> RunFilter {
    RunFilter::WorkflowRuns {
        target,
        scope,
        before: RunsBefore::NoBound,
    }
}

async fn page_of(pool: &crate::db::CorePool, filter: RunFilter, size: usize) -> RunPage {
    list_runs(pool, StatementLog::Off, &request(filter, size))
        .await
        .expect("list the runs")
}

fn named(name: &str) -> WorkflowTarget {
    WorkflowTarget::AllVersions {
        name: name.to_owned(),
    }
}

/// A harness with two runs of `wf.main`, one of `wf.child` and a paused run
/// of `wf.grandchild`, in that order.
async fn four_runs() -> (GraphTestHarness, [Uuid; 4]) {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| Ok(one_task_graph()));
    let first = h.start_graph("wf.main", 1, b"{}").await;
    tick().await;
    let second = h.start_graph("wf.main", 1, b"{}").await;
    tick().await;
    let third = h.start_graph("wf.child", 1, b"{}").await;
    let paused = h.start_graph("wf.grandchild", 1, b"{}").await;
    h.command_applies(paused, WorkflowRunCommandAction::Pause)
        .await;
    (h, [first, second, third, paused])
}

/// Every workflow filter and the position of the feed.
#[tokio::test]
async fn list_runs_all_filter_variants() {
    let (h, [first, second, third, paused]) = four_runs().await;
    let head = feed_head(h.db.url()).await;
    let every_run = workflow_filter(WorkflowRunScope::EveryRun, WorkflowTarget::EveryWorkflow);

    let every = page_of(&h.pool, every_run.clone(), 10).await;
    assert_eq!(ids(&every), [paused, third, second, first], "newest first");
    assert_eq!(
        every.position.group, head,
        "the page and the position share a snapshot"
    );
    assert_eq!(every.scan, RunPageScan::Complete);
    assert_eq!(every.next_after, None);

    let by_name = page_of(
        &h.pool,
        workflow_filter(WorkflowRunScope::EveryRun, named("wf.main")),
        10,
    )
    .await;
    assert_eq!(ids(&by_name), [second, first]);
    let version_two = WorkflowTarget::OneVersion {
        name: "wf.main".to_owned(),
        version: 2,
    };
    let none = page_of(
        &h.pool,
        workflow_filter(WorkflowRunScope::EveryRun, version_two),
        10,
    )
    .await;
    assert!(none.items.is_empty());
    assert_eq!(
        none.position.group, head,
        "an empty page still has its position"
    );

    let paused_only = page_of(
        &h.pool,
        workflow_filter(
            WorkflowRunScope::InState(WorkflowRunStateCode::Paused),
            WorkflowTarget::EveryWorkflow,
        ),
        10,
    )
    .await;
    assert_eq!(ids(&paused_only), [paused]);
    assert_eq!(
        paused_only.items[0].state,
        RunState::Workflow(WorkflowRunStateCode::Paused)
    );
    assert_eq!(
        paused_only.items[0].pause_reason,
        Some(PauseReason::Operator),
        "a paused run names why"
    );
    assert!(
        every
            .items
            .iter()
            .filter(|item| item.subject != RunSubject::WorkflowRun(paused))
            .all(|item| item.pause_reason.is_none()),
        "a run that is not paused names no reason"
    );
    assert!(
        every.items.iter().all(|item| item.form == RunForm::Graph),
        "a run of a graph lists as a graph"
    );
    h.teardown().await;
}

/// A page with a cursor, through the text form of the cursor.
#[tokio::test]
async fn a_workflow_list_pages_with_a_cursor_in_text_form() {
    let (h, [first, _, _, _]) = four_runs().await;
    let every_run = workflow_filter(WorkflowRunScope::EveryRun, WorkflowTarget::EveryWorkflow);
    let first_page = page_of(&h.pool, every_run.clone(), 3).await;
    let cursor = first_page.next_after.expect("a next page");
    let parsed = RunListCursor::parse(&cursor.to_text().expect("cursor text")).expect("parses");
    assert_eq!(parsed, cursor);
    let second_request = RunListRequest::new(every_run, 3, Some(parsed)).expect("request");
    let second_page = list_runs(&h.pool, StatementLog::Off, &second_request)
        .await
        .expect("second page");
    assert_eq!(ids(&second_page), [first]);
    assert_eq!(second_page.next_after, None);
    h.teardown().await;
}

/// After the runs end: the ended filter, the steps of a run, and the empty
/// children and reruns of it.
#[tokio::test]
async fn a_completed_run_lists_its_steps_and_has_no_children_or_reruns() {
    let (mut h, [first, second, _, _]) = four_runs().await;
    h.register_builder("wf.child", 1, |_| Ok(one_task_graph()));
    h.register_builder("wf.grandchild", 1, |_| Ok(one_task_graph()));
    h.drive_until_quiescent(None, 20).await;
    let ended = page_of(
        &h.pool,
        workflow_filter(
            WorkflowRunScope::EndedAs(RunEndKind::Completed),
            named("wf.main"),
        ),
        10,
    )
    .await;
    assert_eq!(ids(&ended), [second, first]);
    assert!(ended
        .items
        .iter()
        .all(|item| item.end == Some(RunEndKind::Completed)));

    let steps = page_of(&h.pool, RunFilter::StepsOf { run: first }, 10).await;
    assert_eq!(steps.items.len(), 1);
    assert_eq!(steps.items[0].name, "t.echo");
    assert_eq!(
        steps.items[0].state,
        RunState::Task(TaskRunStateCode::Ended)
    );
    assert_eq!(steps.items[0].end, Some(RunEndKind::Completed));
    let children = page_of(&h.pool, RunFilter::ChildrenOf { parent: first }, 10).await;
    assert!(children.items.is_empty());
    let source = RunSubject::WorkflowRun(first);
    let reruns = page_of(&h.pool, RunFilter::RerunsOf { source }, 10).await;
    assert!(reruns.items.is_empty());
    h.teardown().await;
}

/// A cancelled run lists in the not-completed workflow list, by end.
#[tokio::test]
async fn a_cancelled_workflow_run_lists_as_not_completed_and_a_quarantined_one_in_its_own_list() {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| Ok(one_task_graph()));
    let cancelled = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(
        cancelled,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
        },
    )
    .await;
    h.drive_until_quiescent(None, 20).await;

    let not_completed = |end| RunFilter::NotCompletedWorkflowRuns {
        target: WorkflowTarget::EveryWorkflow,
        end,
        before: RunsBefore::NoBound,
    };
    let listed = list_runs(
        &h.pool,
        StatementLog::Off,
        &request(not_completed(None), 10),
    )
    .await
    .expect("not completed");
    assert_eq!(ids(&listed), [cancelled]);
    assert_eq!(listed.items[0].end, Some(RunEndKind::Cancelled));
    let failed_only = list_runs(
        &h.pool,
        StatementLog::Off,
        &request(not_completed(Some(NotCompletedEnd::Failed)), 10),
    )
    .await
    .expect("failed only");
    assert!(failed_only.items.is_empty());

    let quarantined_filter = RunFilter::Quarantined {
        target: WorkflowTarget::EveryWorkflow,
        reasons: vec![QuarantineReason::WorkflowCodeRaised],
        before: RunsBefore::NoBound,
    };
    let none = list_runs(&h.pool, StatementLog::Off, &request(quarantined_filter, 10))
        .await
        .expect("quarantined");
    assert!(none.items.is_empty());
    assert_eq!(none.position.group, feed_head(h.db.url()).await);
    h.teardown().await;
}

async fn send_plain(fixture: &TaskSendFixture, name: &str) -> Uuid {
    let item = TaskSendItem::new(name, fixture.period_14d_class, br#"{"n":1}"#.to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let sent = send_task(
        &fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send");
    match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

async fn claim_one(fixture: &TaskSendFixture) {
    let queue = fixture.ids.queues["default"];
    let client = crate::test_support::connect(fixture.pool.url()).await;
    let route: i32 = client
        .query_one(
            "SELECT route_id FROM horsies.horsies_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&queue],
        )
        .await
        .expect("route")
        .get(0);
    let claimed = claim_attempts(
        &fixture.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fixture.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id: route,
                queue_id: queue,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim");
    assert_eq!(claimed.claimed.len(), 1);
}

fn task_filter(scope: TaskRunScope) -> RunFilter {
    RunFilter::TaskRuns {
        target: TaskTarget::EveryTask,
        scope,
        before: RunsBefore::NoBound,
    }
}

/// The id of the one attempt entry in queue state `state`.
async fn entry_in_state(fixture: &TaskSendFixture, state: i16) -> Uuid {
    let client = crate::test_support::connect(fixture.pool.url()).await;
    client
        .query_one(
            "SELECT task_run_id FROM horsies.horsies_attempt_queue WHERE state = $1 \
             ORDER BY task_run_id LIMIT 1",
            &[&state],
        )
        .await
        .expect("an entry in the state")
        .get(0)
}

/// Three sent task runs, one claimed and one cancelled; returns the claimed
/// and the cancelled run.
async fn claimed_waiting_and_cancelled() -> (TaskSendFixture, Uuid, Uuid) {
    let fixture = TaskSendFixture::new().await;
    for _ in 0..3 {
        send_plain(&fixture, "plain_task").await;
        tick().await;
    }
    claim_one(&fixture).await;
    let claimed = entry_in_state(&fixture, 2).await;
    let cancelled = entry_in_state(&fixture, 1).await;
    let cancel = TaskRunCancel {
        task_run_id: cancelled,
        retention_class_id: Some(fixture.period_14d_class),
        scope: CancelScope::OnlyIfNotRunning,
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "operator".to_owned(),
        issuer: CommandIssuer::Operator,
    };
    cancel_task_run(&fixture.core, StatementLog::Off, &cancel, None)
        .await
        .expect("cancel the task run");
    (fixture, claimed, cancelled)
}

/// The task run list reads both phases and pages across them with its cursor.
#[tokio::test]
async fn the_task_run_list_reads_open_then_ended_runs_across_pages() {
    let (fixture, claimed, cancelled) = claimed_waiting_and_cancelled().await;
    let both = page_of(
        &fixture.core,
        task_filter(TaskRunScope::OpenAndNotCompleted),
        10,
    )
    .await;
    assert_eq!(both.items.len(), 3, "{:?}", both.items);
    assert_eq!(both.items[2].state, RunState::Task(TaskRunStateCode::Ended));
    assert_eq!(both.items[2].end, Some(RunEndKind::Cancelled));
    assert!(ids(&both).contains(&claimed));

    let paged = page_of(
        &fixture.core,
        task_filter(TaskRunScope::OpenAndNotCompleted),
        2,
    )
    .await;
    assert_eq!(paged.items.len(), 2);
    let cursor = paged.next_after.expect("the ended phase follows");
    assert!(matches!(cursor, RunListCursor::OpenTask { .. }));
    let parsed = RunListCursor::parse(&cursor.to_text().expect("text")).expect("parse");
    let rest_request = RunListRequest::new(
        task_filter(TaskRunScope::OpenAndNotCompleted),
        2,
        Some(parsed),
    )
    .expect("request");
    let rest = list_runs(&fixture.core, StatementLog::Off, &rest_request)
        .await
        .expect("second page");
    assert_eq!(ids(&rest), [cancelled]);
    assert_eq!(rest.next_after, None);
}

/// The scopes of the task run list, the live list, and the reruns of a run.
#[tokio::test]
async fn the_task_lists_read_open_ended_and_live_task_runs() {
    let (fixture, claimed, cancelled) = claimed_waiting_and_cancelled().await;
    let pool = &fixture.core;
    let ended_scope = |end| task_filter(TaskRunScope::NotCompleted(end));
    let ended_only = page_of(pool, ended_scope(Some(NotCompletedEnd::Cancelled)), 1).await;
    assert_eq!(ids(&ended_only), [cancelled]);
    assert_eq!(ended_only.next_after, None);
    let failed_only = page_of(pool, ended_scope(Some(NotCompletedEnd::Failed)), 10).await;
    assert!(failed_only.items.is_empty());

    let in_state = |state| task_filter(TaskRunScope::OpenInState(state));
    let in_claimed = page_of(pool, in_state(OpenTaskState::Claimed), 10).await;
    assert_eq!(ids(&in_claimed), [claimed]);
    assert_eq!(in_claimed.items[0].form, RunForm::Task);
    assert_eq!(in_claimed.items[0].pause_reason, None);
    let in_waiting = page_of(pool, in_state(OpenTaskState::Waiting), 10).await;
    assert_eq!(in_waiting.items.len(), 1);

    // Pages of one run walk the open phase and then the ended phase
    // through the cursor: each page holds a run that no earlier page held.
    let every = task_filter(TaskRunScope::OpenAndNotCompleted);
    let whole = ids(&page_of(pool, every.clone(), 10).await);
    assert_eq!(whole.len(), 3);
    let mut walked: Vec<Uuid> = Vec::new();
    let mut after = None;
    for _ in 0..whole.len() {
        let request = RunListRequest::new(every.clone(), 1, after).expect("request");
        let one = list_runs(pool, StatementLog::Off, &request)
            .await
            .expect("a page of one");
        walked.extend(ids(&one));
        after = one.next_after;
    }
    assert_eq!(walked, whole, "the pages of one run give the whole list");
    assert_eq!(after, None, "the last page has no next page");

    let live_filter = RunFilter::LiveTaskRuns {
        target: TaskTarget::EveryTask,
        before: RunsBefore::NoBound,
    };
    let live = page_of(pool, live_filter, 10).await;
    assert_eq!(ids(&live), [claimed]);
    assert_eq!(
        live.items[0].state,
        RunState::Task(TaskRunStateCode::Claimed)
    );
    assert_eq!(live.scan, RunPageScan::Complete);
    let source = RunSubject::TaskRun(cancelled);
    let reruns = page_of(pool, RunFilter::RerunsOf { source }, 10).await;
    assert!(reruns.items.is_empty());
}

#[tokio::test]
async fn a_page_size_out_of_range_a_bad_name_and_a_cursor_of_another_list_are_refused() {
    let every = || workflow_filter(WorkflowRunScope::EveryRun, WorkflowTarget::EveryWorkflow);
    assert!(matches!(
        RunListRequest::new(every(), 0, None),
        Err(RunListRequestError::Page(
            PageRequestError::SizeOutOfRange { size: 0 }
        ))
    ));
    assert!(matches!(
        RunListRequest::new(every(), 1_001, None),
        Err(RunListRequestError::Page(
            PageRequestError::SizeOutOfRange { size: 1_001 }
        ))
    ));
    let nameless = RunFilter::TaskRuns {
        target: TaskTarget::Task {
            name: String::new(),
        },
        scope: TaskRunScope::OpenAndNotCompleted,
        before: RunsBefore::NoBound,
    };
    assert!(matches!(
        RunListRequest::new(nameless, 10, None),
        Err(RunListRequestError::Filter(_))
    ));
    let fixture = TaskSendFixture::new().await;
    let wrong = RunListRequest::new(every(), 10, Some(RunListCursor::Step { step_seq: 3 }))
        .expect("the request is valid");
    let refusal = list_runs(&fixture.core, StatementLog::Off, &wrong)
        .await
        .expect_err("a step cursor on a run list");
    assert!(matches!(
        refusal,
        super::read::ListRunsError::Page(PageRequestError::CursorOfAnotherList)
    ));
}

#[test]
fn a_cursor_of_a_newer_version_is_not_a_malformed_cursor() {
    use crate::broker::repeat::PageCursorText;
    use crate::catalog::InvalidCallCode;

    let code_of = |version: u8| {
        let text = PageCursorText(vec![version, 1, 0, 0])
            .to_text()
            .expect("text");
        RunListCursor::parse(&text)
            .expect_err("no cursor of this version")
            .invalid_call_code()
    };
    assert_eq!(code_of(0), InvalidCallCode::TextFormMalformed);
    assert_eq!(code_of(2), InvalidCallCode::TextFromNewerFormat);
}

#[test]
fn every_cursor_round_trips_through_its_text_form() {
    let run_id = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
    for cursor in [
        RunListCursor::RunId { run_id, class: 3 },
        RunListCursor::OpenTask { run_id, class: 4 },
        RunListCursor::EndedRun {
            end_position: 9_000_000_000,
            run_id,
            class: 5,
        },
        RunListCursor::Step { step_seq: 12 },
    ] {
        let text = cursor.to_text().expect("text");
        assert_eq!(RunListCursor::parse(&text).expect("parse"), cursor);
    }
    assert!(RunListCursor::parse("pc_not-a-cursor").is_err());
}

/// A live scan that reads its bound of open entries with no live entry among
/// them answers an empty page, says so, and continues after the last entry
/// that it scanned. The one live entry is the oldest of three, beyond the
/// bound of two: a scan with no bound would find it on the first page.
#[tokio::test]
async fn the_live_scan_stops_at_its_bound_and_continues_after_the_last_scanned_entry() {
    let fixture = TaskSendFixture::new().await;
    send_plain(&fixture, "plain_task").await;
    tick().await;
    claim_one(&fixture).await;
    let claimed = entry_in_state(&fixture, 2).await;
    for _ in 0..2 {
        send_plain(&fixture, "plain_task").await;
        tick().await;
    }
    let live_request = |after| {
        RunListRequest::new(
            RunFilter::LiveTaskRuns {
                target: TaskTarget::EveryTask,
                before: RunsBefore::NoBound,
            },
            10,
            after,
        )
        .expect("a request")
    };
    let target = TaskTarget::EveryTask;
    let first = super::read::live_page(
        &fixture.core,
        StatementLog::Off,
        &live_request(None),
        &target,
        RunsBefore::NoBound,
        2,
    )
    .await
    .expect("first scan");
    assert!(
        first.items.is_empty(),
        "the 2 newest entries are waiting; the live entry is past the bound"
    );
    assert_eq!(first.scan, RunPageScan::ScanLimitReached);
    let cursor = first
        .next_after
        .expect("a cursor after the scanned entries");
    let second = super::read::live_page(
        &fixture.core,
        StatementLog::Off,
        &live_request(Some(cursor)),
        &target,
        RunsBefore::NoBound,
        2,
    )
    .await
    .expect("second scan");
    assert_eq!(ids(&second), [claimed], "the scan continues past the bound");
    assert_eq!(
        second.scan,
        RunPageScan::Complete,
        "one entry is left: under the bound"
    );
    assert_eq!(second.next_after, None);
}

/// The `before` bound of the task run list is upper-bound exclusive: a run
/// strictly before the bound is listed, and one at or after it is left out
/// (both open and ended not-completed task runs).
#[tokio::test]
async fn task_runs_before_excludes_runs_at_or_after_its_upper_bound() {
    let fixture = TaskSendFixture::new().await;
    let first_open = send_plain(&fixture, "plain_task").await;
    tick().await;
    let second_open = send_plain(&fixture, "plain_task").await;
    let second_birth: chrono::DateTime<chrono::Utc> =
        crate::test_support::sql::query_scalar("SELECT horsies.horsies_uuid_time($1)")
            .bind(second_open)
            .fetch_one(&fixture.pool)
            .await
            .expect("birth time of the second run");

    let open_before = page_of(
        &fixture.core,
        RunFilter::TaskRuns {
            target: TaskTarget::EveryTask,
            scope: TaskRunScope::OpenInState(OpenTaskState::Waiting),
            before: RunsBefore::Before(second_birth),
        },
        10,
    )
    .await;
    assert_eq!(ids(&open_before), [first_open]);

    let ended_first = send_plain(&fixture, "plain_task").await;
    let ended_second = send_plain(&fixture, "plain_task").await;
    for id in [ended_first, ended_second] {
        let cancel = TaskRunCancel {
            task_run_id: id,
            retention_class_id: Some(fixture.period_14d_class),
            scope: CancelScope::StopIfRunning,
            command_id: mint_workflow_id().expect("command id"),
            issuer: CommandIssuer::Operator,
            operator_reason: "end for before bound".to_owned(),
        };
        let _ended = cancel_task_run(&fixture.core, StatementLog::Off, &cancel, None)
            .await
            .expect("cancel");
        tick().await;
    }
    let second_ended_at: chrono::DateTime<chrono::Utc> = crate::test_support::sql::query_scalar(
        "SELECT ended_at FROM horsies.horsies_task_run_ends WHERE task_run_id = $1",
    )
    .bind(ended_second)
    .fetch_one(&fixture.pool)
    .await
    .expect("ended_at of the second ended run");

    let ended_before = page_of(
        &fixture.core,
        RunFilter::TaskRuns {
            target: TaskTarget::EveryTask,
            scope: TaskRunScope::NotCompleted(Some(NotCompletedEnd::Cancelled)),
            before: RunsBefore::Before(second_ended_at),
        },
        10,
    )
    .await;
    assert_eq!(ids(&ended_before), [ended_first]);
}

/// The `before` bound of the workflow run list is upper-bound exclusive.
#[tokio::test]
async fn workflow_runs_before_excludes_runs_at_or_after_its_upper_bound() {
    let (h, [wf_first, wf_second, _, _]) = four_runs().await;
    let client = crate::test_support::connect(h.db.url()).await;
    let wf_second_birth: chrono::DateTime<chrono::Utc> =
        crate::test_support::sql::query_scalar("SELECT horsies.horsies_uuid_time($1)")
            .bind(wf_second)
            .fetch_one(&client)
            .await
            .expect("birth time of the second workflow run");
    let wf_before = page_of(
        &h.pool,
        RunFilter::WorkflowRuns {
            target: WorkflowTarget::EveryWorkflow,
            scope: WorkflowRunScope::EveryRun,
            before: RunsBefore::Before(wf_second_birth),
        },
        10,
    )
    .await;
    assert_eq!(ids(&wf_before), [wf_first]);
    h.teardown().await;
}

#[test]
fn each_workflow_form_lists_as_its_own_run_form() {
    use crate::broker::registries::WorkflowForm;
    assert_eq!(RunForm::of_workflow(WorkflowForm::Graph), RunForm::Graph);
    assert_eq!(
        RunForm::of_workflow(WorkflowForm::DurableFunction),
        RunForm::DurableFunction
    );
}

/// Every run of the list of `filter`, read in pages of one run.
async fn ids_page_by_page(pool: &crate::db::CorePool, filter: &RunFilter) -> Vec<Uuid> {
    /// More pages than a list of these tests has.
    const PAGES_AT_MOST: usize = 20;
    let mut found = Vec::new();
    let mut after = None;
    for _page in 0..PAGES_AT_MOST {
        let request = RunListRequest::new(filter.clone(), 1, after).expect("a valid request");
        let page = list_runs(pool, StatementLog::Off, &request)
            .await
            .expect("list one page");
        found.extend(ids(&page));
        after = page.next_after;
        if after.is_none() {
            return found;
        }
    }
    panic!("the list has more than {PAGES_AT_MOST} pages: {found:?}")
}

/// The list of each state is the part of the list of every run that is in this
/// state, in the same order, also page by page. The runs here are active, ending
/// and paused.
#[tokio::test]
async fn the_list_of_each_workflow_state_is_the_part_of_the_whole_list_in_this_state() {
    let (h, [first, _, _, _]) = four_runs().await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(first, cancel).await;
    let every_run = workflow_filter(WorkflowRunScope::EveryRun, WorkflowTarget::EveryWorkflow);
    let every = page_of(&h.pool, every_run, 10).await;
    assert_eq!(every.items.len(), 4);

    for code in WorkflowRunStateCode::ALL {
        let of_state = workflow_filter(
            WorkflowRunScope::InState(code),
            WorkflowTarget::EveryWorkflow,
        );
        let expected: Vec<Uuid> = ids(&every)
            .into_iter()
            .zip(&every.items)
            .filter(|(_id, item)| item.state == RunState::Workflow(code))
            .map(|(id, _item)| id)
            .collect();
        assert_eq!(
            ids_page_by_page(&h.pool, &of_state).await,
            expected,
            "{code:?}"
        );
    }
    h.teardown().await;
}

/// The highest place of a list by id, as SQL values: the run and the class.
const TOP: &str = "'ffffffff-ffff-ffff-ffff-ffffffffffff', 32767::int2";

/// The rows that one run of `statement` with `values` reads and then leaves out,
/// by the generic plan that every statement of a pool gets.
async fn rows_left_out(
    client: &tokio_postgres::Client,
    statement: &TypedStatement,
    values: &str,
) -> i64 {
    let types: Vec<&str> = statement
        .parameter_types()
        .iter()
        .map(|parameter| ParameterType::sql_name(*parameter))
        .collect();
    let prepare = format!(
        "SET plan_cache_mode = force_generic_plan; PREPARE list_page ({}) AS {}",
        types.join(", "),
        statement.sql()
    );
    client
        .batch_execute(&prepare)
        .await
        .expect("prepare the list");
    let plan = client
        .query(
            &format!("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) EXECUTE list_page ({values})"),
            &[],
        )
        .await
        .expect("explain the list");
    client
        .batch_execute("DEALLOCATE list_page")
        .await
        .expect("forget the list");
    plan.iter()
        .filter_map(|row| {
            let line: &str = row.get(0);
            line.trim().strip_prefix("Rows Removed by Filter: ")
        })
        .map(|rows| rows.parse::<i64>().expect("a count of rows"))
        .sum()
}

/// The ended runs or the waiting entries beside the few that a list wants.
const MANY: i32 = 5_000;

/// The most rows that a list may read in vain here: far below [`MANY`], and above
/// the rows of the fixture in another state.
const FEW: i64 = 20;

/// An active run, a paused run and [`MANY`] newer cancelled runs.
async fn few_open_runs_below_many_ended_ones() -> (GraphTestHarness, tokio_postgres::Client) {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| Ok(one_task_graph()));
    let ended = h.start_graph("wf.main", 1, b"{}").await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(ended, cancel).await;
    h.drive_until_quiescent(None, 20).await;
    let _active = h.start_graph("wf.main", 1, b"{}").await;
    let paused = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(paused, WorkflowRunCommandAction::Pause)
        .await;
    tick().await;
    let _covered = covered_workflow_range(&h.pool, h.workflow_class_id, chrono::Utc::now()).await;
    let newer: Vec<Uuid> = (0..MANY)
        .map(|_| mint_workflow_id().expect("a run id"))
        .collect();
    let client = crate::test_support::connect(h.db.url()).await;
    let copied = client
        .execute(
            "INSERT INTO horsies.horsies_workflow_runs \
                 (id, root_workflow_run_id, request_digest, run_trace_id, \
                  started_at, due_at, ended_at, ending_started_at, ended_xact_id, \
                  workflow_version_id, shape_id, open_steps, failed_steps, \
                  next_ended_rank, run_span_id, state, state_change_seq, form, \
                  depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, \
                  wake_up_placement, build_stage, origin, ending_task_policy, \
                  ending_cause, retention_class_id, input) \
             SELECT made.id, made.id, w.request_digest, w.run_trace_id, w.started_at, \
                    w.due_at, w.ended_at, w.ending_started_at, w.ended_xact_id, \
                    w.workflow_version_id, w.shape_id, w.open_steps, w.failed_steps, \
                    w.next_ended_rank, w.run_span_id, w.state, w.state_change_seq, \
                    w.form, w.depth, w.wake_up_state, w.wake_up_crash_count, \
                    w.wake_up_suspect_count, w.wake_up_placement, w.build_stage, \
                    w.origin, w.ending_task_policy, w.ending_cause, \
                    w.retention_class_id, w.input \
             FROM unnest($2::uuid[]) AS made(id) \
             CROSS JOIN horsies.horsies_workflow_runs w \
             WHERE w.id = $1 AND w.ended_at IS NOT NULL",
            &[&ended, &newer],
        )
        .await
        .expect("copy the ended run");
    assert_eq!(usize::try_from(copied).expect("a count"), newer.len());
    client
        .batch_execute("ANALYZE horsies.horsies_workflow_runs")
        .await
        .expect("analyze the runs");
    (h, client)
}

/// A list of open or stopped runs reads no ended run: the statement names the
/// predicate of the index that holds them. A page that starts below the ended
/// runs reads none of them either.
#[tokio::test]
async fn a_list_of_few_open_workflow_runs_does_not_read_the_ended_runs() {
    let (h, client) = few_open_runs_below_many_ended_ones().await;

    let active = format!("NULL, NULL, 1::int2, {TOP}, 11");
    let left_out = rows_left_out(&client, &OPEN_WORKFLOW_RUNS, &active).await;
    assert!(left_out <= FEW, "active: {left_out}");
    let paused = format!("NULL, NULL, 2::int2, {TOP}, 11");
    let left_out = rows_left_out(&client, &STOPPED_WORKFLOW_RUNS, &paused).await;
    assert!(left_out <= FEW, "paused: {left_out}");
    let below_the_ended: Uuid = client
        .query_one(
            "SELECT id FROM horsies.horsies_workflow_runs WHERE ended_at IS NULL \
             ORDER BY id DESC LIMIT 1",
            &[],
        )
        .await
        .expect("the newest open run")
        .get(0);
    let second_page = format!("NULL, NULL, NULL, '{below_the_ended}', 32767::int2, 11");
    let left_out = rows_left_out(&client, &WORKFLOW_RUNS, &second_page).await;
    assert!(left_out <= FEW, "a later page: {left_out}");
    h.teardown().await;
}

/// The same for the task run list: the claimed entry is found beside many
/// waiting ones, and a page of open runs starts at its place.
#[tokio::test]
async fn a_list_of_few_held_task_runs_does_not_read_the_waiting_entries() {
    let fixture = TaskSendFixture::new().await;
    let _run = send_plain(&fixture, "plain_task").await;
    claim_one(&fixture).await;
    let client = crate::test_support::connect(fixture.pool.url()).await;
    client
        .execute(
            "INSERT INTO horsies.horsies_attempt_queue ( \
                 task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
                 origin, suspect_count, retention_class_id \
             ) SELECT gen_random_uuid(), q.due_at, q.route_id, q.task_name_id, q.priority, 1, 1, 0, \
                      1, 0, q.retention_class_id \
               FROM horsies.horsies_attempt_queue q, generate_series(1, $1)",
            &[&MANY],
        )
        .await
        .expect("make waiting entries");
    client
        .batch_execute("ANALYZE horsies.horsies_attempt_queue")
        .await
        .expect("analyze the entries");

    let claimed = format!("NULL, 2::int2, {TOP}, 11");
    let left_out = rows_left_out(&client, &HELD_TASK_RUNS, &claimed).await;
    assert!(left_out <= FEW, "claimed: {left_out}");
    let near_the_end: Uuid = client
        .query_one(
            "SELECT task_run_id FROM horsies.horsies_attempt_queue ORDER BY task_run_id \
             OFFSET 2 LIMIT 1",
            &[],
        )
        .await
        .expect("an open run near the end of the list")
        .get(0);
    let last_page = format!(
        "2::int2, NULL, NULL, '{{2,3,4}}', NULL, '{near_the_end}', 32767::int2, \
         9223372036854775807, {TOP}, 11"
    );
    let left_out = rows_left_out(&client, &TASK_RUNS, &last_page).await;
    assert!(left_out <= FEW, "the last page: {left_out}");
}

/// The durable function of the tests of the steps and of the children of a run.
const DURABLE: &str = "dur.lists";

/// What the body of [`steps_between_recorded_calls`] needs from its test.
struct StepsBodyFacts {
    task_class: i16,
    workflow_class: i16,
    database: DatabaseStepTarget,
}

/// A queued step, a recorded send, an inline step, a recorded cancel that names
/// the queued step and is refused, a database step and a last queued step.
async fn steps_between_recorded_calls(
    ctx: &mut DurableContext,
    facts: StepsBodyFacts,
) -> Result<DurableBodyResult, DurableBodyError> {
    let queued = ctx
        .start_task(DurableTaskRequest::new("t.echo", b"1".to_vec()))
        .await?;
    let _sent = ctx
        .send(TaskSendItem::new("t.echo", facts.task_class, b"2".to_vec()))
        .await?;
    let _inline = ctx
        .inline_step(
            "t.a",
            b"3".to_vec(),
            InlineStepConfig::default(),
            &[],
            |input| async move { Ok(input) },
        )
        .await?;
    let first_step = TaskRunLocation {
        task_run_id: queued.task_run_id.expect("a queued step has a task run"),
        retention_class_id: facts.workflow_class,
    };
    let cancel = ctx
        .cancel_task_run(first_step, CancelScope::OnlyIfNotRunning, "a step")
        .await?;
    assert!(
        matches!(
            cancel,
            RecordedTaskRunCancel::TaskRunIsStepOfWorkflowRun { .. }
        ),
        "{cancel:?}"
    );
    let _database = ctx
        .database_step(
            &facts.database,
            "t.database",
            b"4".to_vec(),
            DatabaseStepConfig::default(),
            &[],
            |_tx| Box::pin(async move { Ok(b"4".to_vec()) }),
        )
        .await?;
    let _last = ctx
        .start_task(DurableTaskRequest::new("t.b", b"5".to_vec()))
        .await?;
    Ok(DurableBodyResult::Yield)
}

/// The ids that `sql` gives for the run `$1`.
async fn ids_by_sql(h: &GraphTestHarness, sql: &str, run: Uuid) -> Vec<Uuid> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query(sql, &[&run])
        .await
        .expect("read the ids")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A recorded send and a recorded cancel name task runs that are no steps. The
/// list leaves them out before it counts a page: a page that meets one is full,
/// names the next page, and lists no step twice.
#[tokio::test]
async fn the_steps_of_a_run_are_listed_to_the_last_one_across_its_recorded_calls() {
    let cfg = HarnessConfig::default()
        .with_database_step_task("t.database")
        .with_workflow(durable_spec(DURABLE));
    let h = GraphTestHarness::new(cfg).await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let facts = StepsBodyFacts {
        task_class: h.task_class_id,
        workflow_class: h.workflow_class_id,
        database: DatabaseStepTarget {
            pool: Arc::clone(&h.pool),
            app_database: AppDatabaseName::parse("main").expect("an app database name"),
            ids: IdClock::Wall,
        },
    };
    let report = h
        .durable_turn_of(DURABLE, move |ctx| {
            Box::pin(steps_between_recorded_calls(ctx, facts))
        })
        .await;
    let steps = ids_by_sql(
        &h,
        "SELECT id FROM horsies.horsies_task_runs WHERE workflow_run_id = $1 ORDER BY step_seq",
        run,
    )
    .await;
    assert_eq!(steps.len(), 4, "{:?}", report.outcome);

    let filter = RunFilter::StepsOf { run };
    let first = page_of(&h.pool, filter.clone(), 2).await;
    assert_eq!(ids(&first), steps[..2]);
    assert!(
        first.next_after.is_some(),
        "two more steps follow the first page"
    );
    assert_eq!(ids_page_by_page(&h.pool, &filter).await, steps);
    let whole = page_of(&h.pool, filter, steps.len()).await;
    assert_eq!(ids(&whole), steps);
    assert_eq!(whole.next_after, None, "no step follows the last page");
    h.teardown().await;
}

const FREE_CHILD: &str = "dur.free_child";
const LIMITED_CHILD: &str = "dur.limited_child";

/// Starts a child, a child that takes the one place of its limit, a child that
/// the full limit refuses, and one more child.
async fn children_beside_a_refused_one(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    for child in [FREE_CHILD, LIMITED_CHILD, LIMITED_CHILD, FREE_CHILD] {
        let _started = ctx
            .start_child(DurableChildRequest::new(child, b"{}".to_vec()))
            .await?;
    }
    Ok(DurableBodyResult::Yield)
}

/// A child that was refused at its start has no run: the list of the children
/// leaves it out and goes on after it.
#[tokio::test]
async fn the_children_of_a_run_are_listed_to_the_last_one_across_a_refused_child() {
    let one_place = RunLimitDeclaration {
        name: "lim.one_child".to_owned(),
        initial_max_open: 1,
        place_reuse_after: None,
        when_full: RunLimitWhenFull::Refuse,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    };
    let limited = durable_spec(LIMITED_CHILD)
        .with_run_limit(RunLimitBinding {
            limit_name: one_place.name.clone(),
            scope: one_place.scope,
        })
        .with_step_definitions(Vec::new());
    let children = [FREE_CHILD, LIMITED_CHILD].map(|name| WaitTarget::Workflow(name.to_owned()));
    let cfg = HarnessConfig::default()
        .with_run_limit(one_place)
        .with_workflow(durable_spec(FREE_CHILD).with_step_definitions(Vec::new()))
        .with_workflow(limited)
        .with_workflow(durable_spec(DURABLE).with_step_definitions(children.to_vec()));
    let h = GraphTestHarness::new(cfg).await;
    let parent = h.start_graph(DURABLE, 1, b"{}").await;
    let report = h
        .durable_turn_of(DURABLE, |ctx| Box::pin(children_beside_a_refused_one(ctx)))
        .await;
    let started = ids_by_sql(
        &h,
        "SELECT id FROM horsies.horsies_workflow_runs WHERE parent_workflow_run_id = $1 \
         ORDER BY parent_step_seq",
        parent,
    )
    .await;
    assert_eq!(started.len(), 3, "{:?}", report.outcome);

    let filter = RunFilter::ChildrenOf { parent };
    assert_eq!(ids_page_by_page(&h.pool, &filter).await, started);
    let whole = page_of(&h.pool, filter, started.len()).await;
    assert_eq!(ids(&whole), started);
    assert_eq!(whole.next_after, None, "no child follows the last page");
    h.teardown().await;
}
