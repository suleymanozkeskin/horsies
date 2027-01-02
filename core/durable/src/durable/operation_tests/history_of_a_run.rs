//! The history of a workflow run on a database: the events of every table in
//! one ordered stream, each typed, with a page cut by a cursor that names a
//! time, a source and a row.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use uuid::Uuid;

use super::workflow_world::{completes, durable_turn, run_id, world, yields};
use crate::durable::waits::{SignalArrival, WaitFirstAnswer, WaitMember, WaitUntil};
use crate::durable::DurableBodyResult;
use crate::durable_test_support::run_end::send_test_signal;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::catalog::{
    CancelCause, RunEndKind, WorkflowRunStateCode, WorkflowStateChangeCause,
};
use perennial_core_model::events::{
    EndRequestReasonNotice, FeedEventNotice, WorkflowEndCauseNotice, WorkflowRunNotice,
};
use perennial_core_model::refusal::RefusalKind;
use perennial_core_operations::operations::reads::answers::HistoryEventRead;
use perennial_core_operations::operations::reads::history::ReadHistory;
use perennial_core_operations::operations::reads::paging::PageAsked;
use perennial_core_operations::operations::reads::target::ExpectedDefinition;
use perennial_core_operations::operations::reads::tests::support::{
    connect_app, refusal_of, run, ErasableCodec,
};
use perennial_core_operations::operations::wire::families::reads::PageSize;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::expected_run::ExpectedForm;
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::lifecycle::CommandIssuer as EndRequestIssuer;
use perennial_core_store::workflow_engine::lifecycle::{CommandAnswer, WorkflowRunCommandAction};
use perennial_core_store::workflow_engine::signals::{request_end, EndRequestCommand};

/// The name of the event kind of `event`, as a test compares it.
fn label(event: &HistoryEventRead) -> &'static str {
    let FeedEventNotice::WorkflowRun { event } = &event.notice.event else {
        return "not a workflow run event";
    };
    match event {
        WorkflowRunNotice::Started { .. } => "started",
        WorkflowRunNotice::SignalAccepted { .. } => "signal_accepted",
        WorkflowRunNotice::EndRequested { .. } => "end_requested",
        WorkflowRunNotice::SignalConsumed { .. } => "signal_consumed",
        WorkflowRunNotice::WakeUpEnded { .. } => "wake_up_ended",
        WorkflowRunNotice::Ended { .. } => "ended",
        WorkflowRunNotice::StateChanged { .. } => "state_changed",
        WorkflowRunNotice::Quarantined { .. } => "quarantined",
        WorkflowRunNotice::CommandApplied { .. } => "command_applied",
        WorkflowRunNotice::EndHookNotStarted { .. } => "end_hook_not_started",
        WorkflowRunNotice::StepRecorded { .. } => "step_recorded",
        WorkflowRunNotice::ChildStepKeptRunning { .. } => "child_step_kept_running",
        WorkflowRunNotice::SignalNotConsumedAtEnd { .. } => "signal_not_consumed_at_end",
        WorkflowRunNotice::DuplicateInboxItemDropped { .. } => "duplicate_inbox_item_dropped",
        WorkflowRunNotice::VersionMoved { .. } => "version_moved",
        WorkflowRunNotice::VersionMoveRefused { .. } => "version_move_refused",
    }
}

fn page(
    size: usize,
    after: Option<perennial_core_model::core::id_texts::PageCursorText>,
) -> PageAsked {
    PageAsked {
        size: PageSize(size),
        after,
    }
}

fn history_of(id: Uuid, page: PageAsked) -> ReadHistory {
    ReadHistory {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        page,
    }
}

#[tokio::test]
async fn the_history_of_a_run_lists_every_source_in_time_order_each_event_typed() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, yields).await;
    h.command_applies(id, WorkflowRunCommandAction::Pause).await;
    h.command_applies(id, WorkflowRunCommandAction::Resume)
        .await;
    send_test_signal(&h, id, "dur.w", "ask", b"1")
        .await
        .expect("the signal is accepted");
    request_end(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &EndRequestCommand {
            target: WorkflowRunLocation {
                workflow_run_id: id,
                retention_class_id: h.workflow_class_id,
            },
            window: Duration::from_secs(3_600),
            command_id: perennial_core_store::history::identity::uuid7::mint_workflow_id()
                .expect("a command id"),
            operator_reason: "typed history".to_owned(),
            issuer: EndRequestIssuer::Operator,
        },
    )
    .await
    .expect("the end request is recorded");
    let all = run(&on, history_of(id, page(1_000, None)))
        .await
        .expect("the history");
    assert_eq!(all.next, None);
    let labels: Vec<&str> = all.items.iter().map(label).collect();
    assert_eq!(labels.first(), Some(&"started"), "{labels:?}");
    for wanted in [
        "wake_up_ended",
        "state_changed",
        "signal_accepted",
        "end_requested",
    ] {
        assert!(labels.contains(&wanted), "{wanted} is missing: {labels:?}");
    }
    let times: Vec<_> = all.items.iter().map(|event| event.at).collect();
    let mut sorted = times.clone();
    sorted.sort();
    assert_eq!(times, sorted, "the events are in time order");
    h.teardown().await;
}

#[tokio::test]
async fn a_state_change_reads_back_the_state_after_it_and_its_cause() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, yields).await;
    h.command_applies(id, WorkflowRunCommandAction::Pause).await;
    h.command_applies(id, WorkflowRunCommandAction::Resume)
        .await;
    let all = run(&on, history_of(id, page(1_000, None)))
        .await
        .expect("the history");
    let changes: Vec<(WorkflowStateChangeCause, WorkflowRunStateCode)> = all
        .items
        .iter()
        .filter_map(|event| match &event.notice.event {
            FeedEventNotice::WorkflowRun {
                event: WorkflowRunNotice::StateChanged { cause, state, .. },
            } => Some((*cause, *state)),
            FeedEventNotice::WorkflowRun { .. }
            | FeedEventNotice::TaskRun { .. }
            | FeedEventNotice::ChildProcessIncident { .. }
            | FeedEventNotice::ScheduleFireRefused { .. }
            | FeedEventNotice::TaskPlacementChanged { .. }
            | FeedEventNotice::HeldCallRefused { .. } => None,
        })
        .collect();
    assert_eq!(
        changes,
        vec![
            (
                WorkflowStateChangeCause::PausedByOperator,
                WorkflowRunStateCode::Paused,
            ),
            (
                WorkflowStateChangeCause::ResumedByOperator,
                WorkflowRunStateCode::Active,
            ),
        ]
    );
    h.teardown().await;
}

#[tokio::test]
async fn pages_of_every_size_cut_the_history_into_the_same_list() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, yields).await;
    h.command_applies(id, WorkflowRunCommandAction::Pause).await;
    h.command_applies(id, WorkflowRunCommandAction::Resume)
        .await;
    send_test_signal(&h, id, "dur.w", "ask", b"1")
        .await
        .expect("the signal is accepted");
    let all = run(&on, history_of(id, page(1_000, None)))
        .await
        .expect("the history");
    assert!(all.items.len() >= 5, "{} events", all.items.len());
    for size in [1, 2, 3] {
        let mut collected: Vec<HistoryEventRead> = Vec::new();
        let mut after = None;
        loop {
            let read = run(&on, history_of(id, page(size, after)))
                .await
                .expect("a page");
            assert!(read.items.len() <= size);
            collected.extend(read.items);
            match read.next {
                Some(cursor) => after = Some(cursor),
                None => break,
            }
        }
        assert_eq!(collected, all.items, "pages of {size}");
    }
    h.teardown().await;
}

/// The run row holds the version that the run has now. The started event names
/// the version that the run started with, also on a page that does not reach
/// the first move.
#[tokio::test]
async fn the_started_event_of_a_moved_run_names_the_version_that_the_run_started_with() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, yields).await;
    for moved_to in [2, 3] {
        let answer = h
            .command(
                id,
                WorkflowRunCommandAction::MoveToVersion { version: moved_to },
            )
            .await
            .expect("the move command");
        assert!(
            matches!(answer, CommandAnswer::VersionMoveRecorded { version, .. } if version == moved_to),
            "{answer:?}"
        );
        durable_turn(&h, yields).await;
        assert_eq!(h.read_run(id, None).await.run.version, moved_to);
        for size in [1, 1_000] {
            let read = run(&on, history_of(id, page(size, None)))
                .await
                .expect("the first page");
            assert_eq!(started_version(&read.items[0]), 1, "a page of {size}");
        }
    }
    h.teardown().await;
}

/// The version that the started event `event` names.
fn started_version(event: &HistoryEventRead) -> u16 {
    let FeedEventNotice::WorkflowRun {
        event: WorkflowRunNotice::Started {
            workflow_version, ..
        },
    } = &event.notice.event
    else {
        panic!("not a started event: {event:?}");
    };
    u16::try_from(workflow_version.get()).expect("a version")
}

#[tokio::test]
async fn a_durable_run_that_returns_with_no_open_step_has_an_ended_event_in_its_history() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, completes).await;
    let all = run(&on, history_of(id, page(1_000, None)))
        .await
        .expect("the history");
    let labels: Vec<&str> = all.items.iter().map(label).collect();
    assert_eq!(
        labels.iter().filter(|label| **label == "ended").count(),
        1,
        "{labels:?}"
    );
    assert!(!labels.contains(&"state_changed"), "{labels:?}");
    h.teardown().await;
}

/// The run takes its end request and returns `end_run_cancelled()` with no open
/// step, so it ends in one step. Its history tells the end and the cause.
#[tokio::test]
async fn a_run_that_ends_by_its_end_request_in_one_step_has_an_ended_event_with_that_cause() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    request_end(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &EndRequestCommand {
            target: WorkflowRunLocation {
                workflow_run_id: id,
                retention_class_id: h.workflow_class_id,
            },
            window: Duration::from_secs(3_600),
            command_id: perennial_core_store::history::identity::uuid7::mint_workflow_id()
                .expect("a command id"),
            operator_reason: "release the slot".to_owned(),
            issuer: EndRequestIssuer::Operator,
        },
    )
    .await
    .expect("the end request is recorded");
    durable_turn(&h, |ctx| {
        Box::pin(async move {
            let until = WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(60)));
            let answer = ctx
                .wait_first(&[WaitMember::Signal(SignalArrival::EndRequest)], until)
                .await?;
            let WaitFirstAnswer::EndRequested { requested, .. } = answer else {
                panic!("the wait takes the end request, not {answer:?}");
            };
            Ok(DurableBodyResult::CancelledByEndRequest(
                requested.end_run_cancelled(),
            ))
        })
    })
    .await;

    let all = run(&on, history_of(id, page(1_000, None)))
        .await
        .expect("the history");
    let ends: Vec<(RunEndKind, &WorkflowEndCauseNotice)> = all
        .items
        .iter()
        .filter_map(|event| match &event.notice.event {
            FeedEventNotice::WorkflowRun {
                event: WorkflowRunNotice::Ended { end, cause, .. },
            } => Some((*end, cause)),
            FeedEventNotice::WorkflowRun { .. }
            | FeedEventNotice::TaskRun { .. }
            | FeedEventNotice::ChildProcessIncident { .. }
            | FeedEventNotice::ScheduleFireRefused { .. }
            | FeedEventNotice::TaskPlacementChanged { .. }
            | FeedEventNotice::HeldCallRefused { .. } => None,
        })
        .collect();
    let by_its_code = WorkflowEndCauseNotice::Cancel {
        cause: CancelCause::EndRequestAcceptedByCode,
    };
    assert_eq!(ends, vec![(RunEndKind::Cancelled, &by_its_code)]);
    h.teardown().await;
}

#[tokio::test]
async fn an_end_request_with_an_erased_key_says_so_and_the_history_stays_readable() {
    let (h, plain) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let codec = ErasableCodec::new();
    let codec_ref: &dyn perennial_core_model::core::value_codec::ValueCodec = codec.as_ref();
    request_end(
        &h.pool,
        StatementLog::Off,
        None,
        Some(codec_ref),
        &EndRequestCommand {
            target: WorkflowRunLocation {
                workflow_run_id: id,
                retention_class_id: h.workflow_class_id,
            },
            window: Duration::from_secs(3_600),
            command_id: perennial_core_store::history::identity::uuid7::mint_workflow_id()
                .expect("a command id"),
            operator_reason: "encoded end request".to_owned(),
            issuer: EndRequestIssuer::Operator,
        },
    )
    .await
    .expect("the end request is recorded");
    assert_eq!(
        refusal_of(&plain, history_of(id, page(1_000, None))).await,
        RefusalKind::Deploy(DeployCode::ValueCodecRefused),
        "no codec reads an encoded end request"
    );
    let keyed = connect_app(h.db.url(), std::sync::Arc::<ErasableCodec>::clone(&codec)).await;
    let readable = run(&keyed, history_of(id, page(1_000, None)))
        .await
        .expect("the key is there");
    let (window_ends_at, reason) = end_request_of(&readable.items);
    let EndRequestReasonNotice::Given { value } = reason else {
        panic!("the key is there, and the reason is {reason:?}");
    };
    assert_eq!(value.as_str(), "encoded end request");
    codec.erase();
    let erased = run(&keyed, history_of(id, page(1_000, None)))
        .await
        .expect("the history stays readable");
    assert_eq!(
        end_request_of(&erased.items),
        (window_ends_at, EndRequestReasonNotice::Erased),
        "the event keeps the end of its window"
    );
    assert_eq!(
        erased.items.iter().map(label).collect::<Vec<_>>(),
        readable.items.iter().map(label).collect::<Vec<_>>(),
        "every other event is there"
    );
    h.teardown().await;
}

/// The end of the window and the reason of the one end request of a history.
fn end_request_of(
    events: &[HistoryEventRead],
) -> (chrono::DateTime<chrono::Utc>, EndRequestReasonNotice) {
    let requests: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.notice.event {
            FeedEventNotice::WorkflowRun {
                event:
                    WorkflowRunNotice::EndRequested {
                        window_ends_at,
                        reason,
                        ..
                    },
            } => Some((*window_ends_at, reason.clone())),
            FeedEventNotice::WorkflowRun { .. }
            | FeedEventNotice::TaskRun { .. }
            | FeedEventNotice::ChildProcessIncident { .. }
            | FeedEventNotice::ScheduleFireRefused { .. }
            | FeedEventNotice::TaskPlacementChanged { .. }
            | FeedEventNotice::HeldCallRefused { .. } => None,
        })
        .collect();
    let [request] = requests.as_slice() else {
        panic!("one end request is due: {requests:?}");
    };
    request.clone()
}

/// How many runs end while their history is read, and by how many readers.
const RUNS_THAT_END: usize = 12;
const READERS: usize = 4;

/// The labels of the history of `id`, read again and again until the read
/// after `ended` is set.
async fn histories_until_the_end(
    on: &Connected,
    id: Uuid,
    ended: &AtomicBool,
) -> Vec<Vec<&'static str>> {
    let mut seen = Vec::new();
    loop {
        let last = ended.load(Ordering::SeqCst);
        let read = run(on, history_of(id, page(1_000, None)))
            .await
            .expect("the history of a run that ends now");
        seen.push(read.items.iter().map(label).collect());
        if last {
            return seen;
        }
    }
}

/// A run can end while a caller reads its history. The answer is the history
/// at one moment: it has the end, or it does not. The run row and the events
/// must come from one snapshot for that. The run of this test ends in one
/// step, so its history never has a state change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_history_that_is_read_while_the_run_ends_has_the_end_or_does_not() {
    let (h, on) = world().await;
    for _ in 0..RUNS_THAT_END {
        let id = h.start_graph("dur.w", 1, b"{}").await;
        let ended = AtomicBool::new(false);
        let readers = futures::future::join_all(
            (0..READERS).map(|_| histories_until_the_end(&on, id, &ended)),
        );
        let ends = async {
            durable_turn(&h, completes).await;
            ended.store(true, Ordering::SeqCst);
        };
        let (histories, ()) = tokio::join!(readers, ends);
        for labels in histories.iter().flatten() {
            assert!(!labels.contains(&"state_changed"), "{labels:?}");
        }
        for reader in &histories {
            let last = reader.last().expect("a reader reads at least once");
            assert_eq!(
                last.iter().filter(|label| **label == "ended").count(),
                1,
                "{last:?}"
            );
        }
    }
    h.teardown().await;
}
