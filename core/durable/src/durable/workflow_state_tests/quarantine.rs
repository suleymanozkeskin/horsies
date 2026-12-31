//! Live PostgreSQL tests of the quarantine transition: the run row facts, the typed event, the current quarantine row and the wake-up record, from each state that wake-ups run in.

use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_db::db::{CheckoutClass, IsolationLevel};
use perennial_core_model::catalog::{
    EndingTaskPolicy, PauseReason, QuarantineReason, WorkflowEventKind, WorkflowRunState,
    WorkflowStateChangeCause,
};
use perennial_core_model::core::wake_up_fence::WakeUpFence;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::test_support::quarantine_detail::sample_detail;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::quarantine::detail::{
    render_quarantine_detail, QuarantineDetail,
};
use perennial_core_store::workflow_engine::quarantine::{
    quarantine_run_in, CurrentQuarantine, QuarantineRequest, QuarantineWrite, QuarantinedState,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, StepsRecorded};
use uuid::Uuid;

fn at(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

/// Claims and begins the one due wake-up, which must be of `run`.
async fn begin_for(h: &GraphTestHarness, run: Uuid) -> BegunWakeUp {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let entry = claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim")
        .claimed
        .into_iter()
        .next()
        .expect("a wake-up is due");
    assert_eq!(
        entry.workflow_run_id, run,
        "the due wake-up is of another run"
    );
    let begin = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    match begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("begin")
    {
        BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => begun,
        other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("unexpected begin {other:?}"),
    }
}

async fn quarantine(
    h: &GraphTestHarness,
    run: Uuid,
    reason: QuarantineReason,
    fence: WakeUpFence,
) -> QuarantineWrite {
    let detail = sample_detail(reason);
    let request = QuarantineRequest {
        run: at(h, run),
        detail: &detail,
        fence,
        steps_recorded: StepsRecorded::Known(0),
    };
    let deadline = h.pool.caller_work_deadline();
    let mut conn = h
        .pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let written = quarantine_run_in(&mut tx, StatementLog::Off, &request, deadline)
        .await
        .expect("quarantine");
    tx.commit(deadline).await.expect("commit");
    written
}

fn fence_of(begun: &BegunWakeUp) -> WakeUpFence {
    WakeUpFence {
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
    }
}

async fn harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        Err(
            perennial_core_store::workflow_engine::graph_runtime::GraphBuildUserError::new(
                "never built in these tests",
            ),
        )
    });
    h
}

async fn scalar(h: &GraphTestHarness, sql: &str, run: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client.query_one(sql, &[&run]).await.expect("scalar").get(0)
}

const QUARANTINE_ROW: &str = "SELECT count(*) FROM perennial.perennial_workflow_run_quarantines q \
     JOIN perennial.perennial_workflow_runs w ON w.id = q.workflow_run_id \
     WHERE q.workflow_run_id = $1 AND q.quarantine_reason = w.quarantine_reason \
       AND q.quarantine_event_seq = w.quarantine_event_seq \
       AND q.quarantined_at = w.quarantined_at \
       AND q.workflow_version_id = w.workflow_version_id";

const QUARANTINE_EVENT: &str = "SELECT count(*) FROM perennial.perennial_workflow_run_events e \
     JOIN perennial.perennial_workflow_runs w ON w.id = e.workflow_run_id \
     WHERE e.workflow_run_id = $1 AND e.kind = 2 AND e.seq = w.quarantine_event_seq \
       AND e.code = w.quarantine_reason";

const WAKE_UP_RECORD: &str = "SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups \
     WHERE workflow_run_id = $1 AND ended_how = 5";

const WAKE_UP_ENTRY: &str =
    "SELECT count(*) FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1";

/// The stored detail on the run row decodes to `expected`, and the typed
/// event's data is its event form.
pub(crate) async fn assert_stored_detail_and_event_data(
    h: &GraphTestHarness,
    run: Uuid,
    expected: &QuarantineDetail,
) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT w.quarantine_detail, e.data FROM perennial.perennial_workflow_runs w \
             JOIN perennial.perennial_workflow_run_events e \
               ON e.workflow_run_id = w.id AND e.seq = w.quarantine_event_seq AND e.kind = 2 \
             WHERE w.id = $1",
            &[&run],
        )
        .await
        .expect("the stored detail and the event data");
    let stored: Vec<u8> = row.get(0);
    let data: Option<Vec<u8>> = row.get(1);
    let decoded = QuarantineDetail::decode(&stored).expect("the stored detail decodes");
    assert_eq!(&decoded, expected, "stored detail of run {run}");
    assert_eq!(data, Some(expected.event_data()), "event data of run {run}");
    assert_eq!(
        render_quarantine_detail(&decoded),
        render_quarantine_detail(expected)
    );
}

#[tokio::test]
async fn every_reason_quarantines_an_active_run_with_its_row_facts_typed_event_and_current_row() {
    let h = harness().await;
    for reason in QuarantineReason::ALL {
        let run = h.start_graph("wf.main", 1, b"{}").await;
        let begun = begin_for(&h, run).await;
        let written = quarantine(&h, run, reason, fence_of(&begun)).await;
        let QuarantineWrite::Quarantined(current) = written else {
            panic!("{reason:?}: expected Quarantined, got {written:?}");
        };
        assert_eq!(current.state, QuarantinedState::Quarantined, "{reason:?}");
        let detail = h.read_run(run, None).await.run;
        assert_eq!(detail.state, WorkflowRunState::Quarantined, "{reason:?}");
        assert_eq!(detail.quarantine_reason, Some(reason));
        assert_eq!(
            detail.quarantine_event_seq,
            Some(current.quarantine.event_seq())
        );
        assert_eq!(detail.quarantined_at, Some(current.quarantined_at));
        assert_stored_detail_and_event_data(&h, run, &sample_detail(reason)).await;
        assert_eq!(
            scalar(&h, QUARANTINE_ROW, run).await,
            1,
            "{reason:?}: current quarantine row"
        );
        assert_eq!(
            scalar(&h, QUARANTINE_EVENT, run).await,
            1,
            "{reason:?}: typed event"
        );
        assert_eq!(
            scalar(&h, WAKE_UP_RECORD, run).await,
            1,
            "{reason:?}: wake-up record"
        );
        assert_eq!(
            scalar(&h, WAKE_UP_ENTRY, run).await,
            0,
            "{reason:?}: no timer, no entry"
        );
        let event = h
            .read_events(run)
            .await
            .into_iter()
            .find(|e| e.kind == WorkflowEventKind::Quarantined)
            .expect("quarantined event");
        assert_eq!(event.code, Some(reason.to_db_code()));
    }
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    h.teardown().await;
}

#[tokio::test]
async fn the_four_wake_up_reasons_stop_a_paused_run_while_paused_and_an_ending_run_while_ending() {
    let h = harness().await;
    for reason in [
        QuarantineReason::WakeUpCrashLimitReached,
        QuarantineReason::RecordUnreadable,
        QuarantineReason::WakeUpEndNotRecorded,
        QuarantineReason::DatabaseStatementRefused,
    ] {
        let paused = h.start_graph("wf.main", 1, b"{}").await;
        h.command_applies(paused, WorkflowRunCommandAction::Pause)
            .await;
        let begun = begin_for(&h, paused).await;
        let written = quarantine(&h, paused, reason, fence_of(&begun)).await;
        assert!(matches!(
            written,
            QuarantineWrite::Quarantined(CurrentQuarantine {
                state: QuarantinedState::QuarantinedWhilePaused,
                ..
            })
        ));
        let run = h.read_run(paused, None).await.run;
        assert_eq!(
            (run.state, run.pause_reason, run.quarantine_reason),
            (
                WorkflowRunState::QuarantinedWhilePaused,
                Some(PauseReason::Operator),
                Some(reason)
            )
        );
        assert_eq!(scalar(&h, QUARANTINE_ROW, paused).await, 1);

        let ending = h.start_graph("wf.main", 1, b"{}").await;
        let finish = EndingTaskPolicy::WaitingOrClaimedOnly;
        h.command_applies(
            ending,
            WorkflowRunCommandAction::Cancel {
                running_steps: finish,
            },
        )
        .await;
        let begun = begin_for(&h, ending).await;
        let written = quarantine(&h, ending, reason, fence_of(&begun)).await;
        assert!(matches!(
            written,
            QuarantineWrite::Quarantined(CurrentQuarantine {
                state: QuarantinedState::QuarantinedWhileEnding,
                ..
            })
        ));
        let run = h.read_run(ending, None).await.run;
        assert_eq!(
            (run.state, run.intended_end, run.ending_task_policy),
            (
                WorkflowRunState::QuarantinedWhileEnding,
                Some(WorkflowRunState::Cancelled),
                Some(finish)
            )
        );
        assert_eq!(scalar(&h, QUARANTINE_ROW, ending).await, 1);
        assert_eq!(
            scalar(&h, WAKE_UP_ENTRY, ending).await,
            0,
            "no timer acts in an ending"
        );
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_stale_claim_a_quarantined_run_and_an_ended_run_take_no_second_quarantine() {
    let h = harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let begun = begin_for(&h, run).await;
    let stale = WakeUpFence {
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation + 1,
    };
    let reason = QuarantineReason::JournalMismatch;
    assert_eq!(
        quarantine(&h, run, reason, stale).await,
        QuarantineWrite::LostClaim
    );
    assert_eq!(scalar(&h, QUARANTINE_ROW, run).await, 0);
    let QuarantineWrite::Quarantined(current) = quarantine(&h, run, reason, fence_of(&begun)).await
    else {
        panic!("expected Quarantined");
    };
    assert_eq!(
        quarantine(&h, run, QuarantineReason::SegmentFull, fence_of(&begun)).await,
        QuarantineWrite::AlreadyQuarantined(current)
    );

    let ended = h.start_graph("wf.main", 1, b"{}").await;
    let stop = EndingTaskPolicy::IncludeRunning;
    h.command_applies(
        ended,
        WorkflowRunCommandAction::Cancel {
            running_steps: stop,
        },
    )
    .await;
    let _ = h.drive_until_quiescent(None, 10).await;
    assert_eq!(
        quarantine(&h, ended, reason, fence_of(&begun)).await,
        QuarantineWrite::AlreadyEnded(WorkflowRunState::Cancelled)
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_reason_of_an_active_run_that_meets_a_paused_run_writes_nothing_and_answers_its_status() {
    let h = harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let begun = begin_for(&h, run).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let reason = QuarantineReason::StepInputChanged.to_db_code();
    let row = client
        .query_one(
            "SELECT write_status, run_state FROM perennial.perennial_quarantine_workflow_run($1, $2, $3, '\\x7b7d'::bytea, $4, $5, 0, NULL)",
            &[&run, &h.workflow_class_id, &reason, &begun.worker_id, &begun.claim_generation],
        )
        .await
        .expect("quarantine call");
    let status: String = row.get(0);
    let state: Option<i16> = row.get(1);
    assert_eq!(
        (status.as_str(), state),
        ("REASON_NOT_ALLOWED_IN_STATE", Some(2))
    );
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Paused
    );
    assert_eq!(scalar(&h, QUARANTINE_ROW, run).await, 0);
    assert_eq!(
        quarantine(
            &h,
            run,
            QuarantineReason::StepInputChanged,
            fence_of(&begun)
        )
        .await,
        QuarantineWrite::StateKept(WorkflowRunState::Paused)
    );

    let ending = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(
        ending,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
        },
    )
    .await;
    let begun = begin_for(&h, ending).await;
    assert_eq!(
        quarantine(
            &h,
            ending,
            QuarantineReason::StepInputChanged,
            fence_of(&begun)
        )
        .await,
        QuarantineWrite::StateKept(WorkflowRunState::Ending)
    );
    assert_eq!(
        h.read_run(ending, None).await.run.state,
        WorkflowRunState::Ending
    );
    assert_eq!(scalar(&h, QUARANTINE_ROW, ending).await, 0);
    h.teardown().await;
}

/// The cause that the run row stores for the ending of `run`.
async fn stored_ending_cause(h: &GraphTestHarness, run: Uuid) -> Option<i16> {
    perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT ending_cause FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the ending cause")
        .get(0)
}

#[tokio::test]
async fn a_quarantined_run_never_ends_on_its_own_and_its_deadline_moves_it_to_ending_and_expired() {
    let h = harness().await;
    let mut item = perennial_core_store::workflow_engine::start::WorkflowStartItem::new(
        "wf.main",
        Some(1),
        h.workflow_class_id,
        b"{}".to_vec(),
    );
    item.deadline = perennial_core_store::workflow_engine::start::WorkflowStartDeadline::AfterDue(
        std::time::Duration::from_secs(2),
    );
    let config =
        perennial_core_store::workflow_engine::start::PrepareWorkflowStartConfig::default();
    let prepared =
        perennial_core_store::workflow_engine::start::prepare_workflow_start(&item, &config)
            .expect("prepare");
    let started = perennial_core_store::workflow_engine::start_statement::start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        perennial_core_store::workflow_engine::start_statement::StartMode::Fresh,
    )
    .await
    .expect("start");
    let perennial_core_store::workflow_engine::start_statement::StartWorkflowItemOutcome::Started {
        workflow_run_id: run,
        ..
    } = started.item
    else {
        panic!("expected Started");
    };
    let begun = begin_for(&h, run).await;
    let written = quarantine(
        &h,
        run,
        QuarantineReason::StepInputChanged,
        fence_of(&begun),
    )
    .await;
    assert!(matches!(written, QuarantineWrite::Quarantined(_)));
    assert_eq!(
        scalar(&h, WAKE_UP_ENTRY, run).await,
        1,
        "the entry waits for the deadline"
    );
    assert!(
        h.pump_one_wake_up(None).await.is_none(),
        "no wake-up before the deadline"
    );
    tokio::time::sleep(std::time::Duration::from_millis(2_500)).await;
    let _ = h.drive_until_quiescent(None, 10).await;
    let ended = h.read_run(run, None).await.run;
    assert_eq!(ended.state, WorkflowRunState::Expired);
    let current_rows =
        "SELECT count(*) FROM perennial.perennial_workflow_run_quarantines WHERE workflow_run_id = $1";
    assert_eq!(scalar(&h, current_rows, run).await, 0);
    let ending = h.read_events(run).await.into_iter().find(|e| {
        e.kind == WorkflowEventKind::StateChange
            && e.code == Some(WorkflowStateChangeCause::EndingByDeadline.to_db_code())
    });
    assert!(ending.is_some(), "the run entered ending by its deadline");
    assert_eq!(
        stored_ending_cause(&h, run).await,
        Some(WorkflowStateChangeCause::EndingByDeadline.to_db_code()),
        "the begin of a wake-up of a quarantined run stores the cause that entered its ending"
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_begin_and_the_release_at_the_crash_limit_store_the_typed_detail_and_its_event_data() {
    use crate::durable::wake_up::{
        record_wake_up_crash_or_quarantine, WakeUpCrashRecordRequest, WakeUpFailureKind,
    };
    use perennial_core_model::catalog::SeatEndCode;
    use perennial_core_store::workflow_engine::unbegun_wake_up::{
        StepsRecorded, WakeUpReleaseOutcome,
    };

    let h = harness().await;
    let at_begin = h.start_graph("wf.main", 1, b"{}").await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let _updated = client
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET wake_up_crash_count = 3, wake_up_placement = 2 \
             WHERE id = $1",
            &[&at_begin],
        )
        .await
        .expect("crash count at the limit");
    let begun = h
        .claim_and_begin_wake_up(Some(3))
        .await
        .expect("a wake-up is due");
    assert!(
        matches!(begun, BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }),
        "{begun:?}"
    );
    let expected = QuarantineDetail::WakeUpCrashLimitReached {
        crash_count: 3,
        crash_limit: 3,
    };
    assert_stored_detail_and_event_data(&h, at_begin, &expected).await;

    let at_release = h.start_graph("wf.main", 1, b"{}").await;
    let begun = begin_for(&h, at_release).await;
    let request = WakeUpCrashRecordRequest {
        workflow_run_id: at_release,
        retention_class_id: h.workflow_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        crash_limit: 1,
        failure: WakeUpFailureKind::BlamedCrash {
            ended_how: SeatEndCode::TimeLimitAloneInOwnCode,
            exit: None,
            steps_recorded: StepsRecorded::Known(0),
            next_due_at: None,
            next_route_id: None,
        },
    };
    let released = record_wake_up_crash_or_quarantine(&h.pool, StatementLog::Off, &request)
        .await
        .expect("release at the crash limit");
    assert_eq!(released, WakeUpReleaseOutcome::Quarantined);
    let expected = QuarantineDetail::WakeUpCrashLimitReached {
        crash_count: 1,
        crash_limit: 1,
    };
    assert_stored_detail_and_event_data(&h, at_release, &expected).await;
    assert_eq!(
        render_quarantine_detail(&expected),
        "the wake-up crash count reached 1; the crash limit is 1"
    );
    let _events =
        perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    h.teardown().await;
}
