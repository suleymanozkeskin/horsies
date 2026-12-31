//! The tests of `workflow_engine::quarantine::list` that use the layer durable.

use crate::durable::graph_steps::GraphWakeUpOutcome;
use crate::durable_test_support::graph_harness::{GraphTestHarness, TaskHandlerOutcome};
use chrono::{DateTime, Utc};
use perennial_core_db::db::{CheckoutClass, IsolationLevel};
use perennial_core_model::catalog::{QuarantineReason, WorkflowEventKind, WorkflowRunState};
use perennial_core_model::core::wake_up_fence::WakeUpFence;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::database_time::read_database_time;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::test_support::broken_rows::{breach_text, change_one_row, lift_checks};
use perennial_core_store::test_support::quarantine_detail::sample_detail;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildUserError, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::{CommandAnswer, WorkflowRunCommandAction};
use perennial_core_store::workflow_engine::quarantine::detail::render_quarantine_detail;
use perennial_core_store::workflow_engine::quarantine::list::{
    first_quarantined_of, list_quarantined_runs, QuarantinedBefore, QuarantinedRun,
    QuarantinedRunCursor, QuarantinedRunListRequest, QuarantinedRunPage, ReasonFilter,
    VersionFilter,
};
use perennial_core_store::workflow_engine::quarantine::{
    quarantine_run_in, QuarantineRequest, QuarantineWrite, QuarantinedState,
};
use serde_json::json;
use uuid::Uuid;

/// Starts a run of `workflow` and quarantines it from its first wake-up with
/// the sample detail of `reason`.
async fn quarantined_run(
    h: &GraphTestHarness,
    workflow: &str,
    reason: QuarantineReason,
) -> (Uuid, DateTime<Utc>) {
    let run = h.start_graph(workflow, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(workflow).await;
    assert_eq!(
        begun.workflow_run_id, run,
        "the due wake-up is of another run"
    );
    let detail = sample_detail(reason);
    let request = QuarantineRequest {
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        detail: &detail,
        fence: WakeUpFence {
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
        },
        steps_recorded:
            perennial_core_store::workflow_engine::unbegun_wake_up::StepsRecorded::Known(0),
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
    let QuarantineWrite::Quarantined(current) = written else {
        panic!("run {run}: expected Quarantined, got {written:?}")
    };
    (run, current.quarantined_at)
}

async fn page(h: &GraphTestHarness, request: &QuarantinedRunListRequest) -> QuarantinedRunPage {
    list_quarantined_runs(&h.pool, StatementLog::Off, request)
        .await
        .expect("list quarantined runs")
}

fn ids(page: &QuarantinedRunPage) -> Vec<Uuid> {
    page.runs
        .iter()
        .map(|run| run.run.workflow_run_id)
        .collect()
}

/// Every run of every page, in page order.
async fn every_page(h: &GraphTestHarness, first: QuarantinedRunListRequest) -> Vec<QuarantinedRun> {
    let mut runs = Vec::new();
    let mut request = first;
    for _ in 0..100 {
        let read = page(h, &request).await;
        runs.extend(read.runs.iter().cloned());
        match read.next {
            Some(cursor) => request = request.next(cursor, 2).expect("page size"),
            None => return runs,
        }
    }
    panic!("the list did not end within 100 pages")
}

#[tokio::test]
async fn the_list_pages_the_current_quarantines_in_key_order_and_filters_by_reason_version_and_time(
) {
    let h = GraphTestHarness::default_harness().await;
    let (unreadable, _) = quarantined_run(&h, "wf.main", QuarantineReason::RecordUnreadable).await;
    let (main_first, _) =
        quarantined_run(&h, "wf.main", QuarantineReason::WorkflowCodeRaised).await;
    let (child, _) = quarantined_run(&h, "wf.child", QuarantineReason::WorkflowCodeRaised).await;
    let (main_last, last_at) =
        quarantined_run(&h, "wf.main", QuarantineReason::WorkflowCodeRaised).await;

    let all = every_page(&h, QuarantinedRunListRequest::first(2).expect("size")).await;
    let keys: Vec<(i16, i32, DateTime<Utc>, Uuid)> = all
        .iter()
        .map(|run| {
            (
                run.quarantine.detail.reason().to_db_code(),
                run.workflow_version_id,
                run.quarantine.since,
                run.run.workflow_run_id,
            )
        })
        .collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(keys, sorted, "the page order is the key order");
    assert_eq!(all.len(), 4);
    for run in &all {
        let read = h.read_run(run.run.workflow_run_id, None).await.run;
        assert_eq!(read.quarantined_at, Some(run.quarantine.since));
        assert_eq!(
            Some(run.quarantine.id.event_seq()),
            read.quarantine_event_seq
        );
        assert_eq!(
            run.quarantine.detail,
            sample_detail(run.quarantine.detail.reason())
        );
        assert_eq!(run.state, QuarantinedState::Quarantined);
    }

    let first = page(&h, &QuarantinedRunListRequest::first(2).expect("size")).await;
    let cursor = first.next.expect("a next page");
    assert_eq!(
        QuarantinedRunCursor::parse(&cursor.to_text().expect("text")),
        Ok(cursor)
    );

    let mut only_unreadable = QuarantinedRunListRequest::first(10).expect("size");
    only_unreadable.reasons = ReasonFilter::Only(vec![QuarantineReason::RecordUnreadable]);
    assert_eq!(ids(&page(&h, &only_unreadable).await), vec![unreadable]);

    let mut of_child = QuarantinedRunListRequest::first(10).expect("size");
    of_child.versions = VersionFilter::OfName("wf.child".to_owned());
    assert_eq!(ids(&page(&h, &of_child).await), vec![child]);

    let mut main_v1 = QuarantinedRunListRequest::first(10).expect("size");
    main_v1.versions = VersionFilter::One {
        workflow_name: "wf.main".to_owned(),
        version: 1,
    };
    main_v1.reasons = ReasonFilter::Only(vec![QuarantineReason::WorkflowCodeRaised]);
    assert_eq!(ids(&page(&h, &main_v1).await), vec![main_first, main_last]);
    main_v1.before = QuarantinedBefore::Before(last_at);
    assert_eq!(ids(&page(&h, &main_v1).await), vec![main_first]);

    let mut unknown = QuarantinedRunListRequest::first(10).expect("size");
    unknown.versions = VersionFilter::OfName("wf.unknown".to_owned());
    assert!(page(&h, &unknown).await.runs.is_empty());
    h.teardown().await;
}

#[tokio::test]
async fn a_run_quarantined_while_paused_is_listed_with_its_state_and_its_stored_detail() {
    let h = GraphTestHarness::default_harness().await;
    let run = h.start_graph("wf.main", 1, b"{}").await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let begun = h.begin_next_wake_up_of("wf.main").await;
    let detail = sample_detail(QuarantineReason::WakeUpEndNotRecorded);
    let request = QuarantineRequest {
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        detail: &detail,
        fence: WakeUpFence {
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
        },
        steps_recorded:
            perennial_core_store::workflow_engine::unbegun_wake_up::StepsRecorded::Known(0),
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
    assert!(matches!(written, QuarantineWrite::Quarantined(_)));
    let listed = page(&h, &QuarantinedRunListRequest::first(10).expect("size")).await;
    assert_eq!(listed.runs.len(), 1);
    assert_eq!(
        listed.runs[0].state,
        QuarantinedState::QuarantinedWhilePaused
    );
    assert_eq!(listed.runs[0].quarantine.detail, detail);
    assert_eq!(
        render_quarantine_detail(&listed.runs[0].quarantine.detail),
        "the wake-up of generation 77 ended with no recorded end"
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_first_quarantined_run_of_a_list_is_the_first_in_the_order_of_the_list() {
    let h = GraphTestHarness::default_harness().await;
    let (earlier, _) = quarantined_run(&h, "wf.main", QuarantineReason::RecordUnreadable).await;
    let (later, _) = quarantined_run(&h, "wf.main", QuarantineReason::RecordUnreadable).await;
    let open = h.start_graph("wf.main", 1, b"{}").await;
    let first_of = async |runs: &[Uuid]| {
        first_quarantined_of(&h.pool, StatementLog::Off, runs)
            .await
            .expect("the first quarantined run")
    };

    assert_eq!(first_of(&[open, later, earlier]).await, Some(later));
    assert_eq!(first_of(&[earlier, open, later]).await, Some(earlier));
    assert_eq!(first_of(&[open]).await, None);
    assert_eq!(first_of(&[]).await, None);
    h.teardown().await;
}

/// One repair loop: pages the quarantines of `reason` on `workflow` before
/// `bound` and unblocks each by its quarantine id; returns the runs it
/// unblocked.
async fn repair_loop(
    h: &GraphTestHarness,
    workflow: &str,
    reason: QuarantineReason,
    bound: DateTime<Utc>,
) -> Vec<Uuid> {
    let mut request = QuarantinedRunListRequest::first(2).expect("size");
    request.reasons = ReasonFilter::Only(vec![reason]);
    request.versions = VersionFilter::OfName(workflow.to_owned());
    request.before = QuarantinedBefore::Before(bound);
    let mut unblocked = Vec::new();
    for _ in 0..100 {
        let read = page(h, &request).await;
        for run in &read.runs {
            let answer = h
                .command(
                    run.run.workflow_run_id,
                    WorkflowRunCommandAction::Unblock {
                        quarantine: run.quarantine.id,
                    },
                )
                .await;
            assert!(
                matches!(answer, Ok(CommandAnswer::Applied { .. })),
                "unblock of {}: {answer:?}",
                run.run.workflow_run_id
            );
            unblocked.push(run.run.workflow_run_id);
        }
        match read.next {
            Some(cursor) => request = request.next(cursor, 2).expect("size"),
            None => return unblocked,
        }
    }
    panic!("the repair loop did not end within 100 pages")
}

#[tokio::test]
async fn a_repair_loop_unblocks_each_quarantine_before_the_database_time_once_and_leaves_a_later_one(
) {
    let h = GraphTestHarness::default_harness().await;
    let mut before = Vec::new();
    for _ in 0..5 {
        let (run, _) = quarantined_run(&h, "wf.main", QuarantineReason::WorkflowCodeRaised).await;
        before.push(run);
    }
    let bound = read_database_time(&h.pool, StatementLog::Off)
        .await
        .expect("database time");
    let (later, later_at) =
        quarantined_run(&h, "wf.main", QuarantineReason::WorkflowCodeRaised).await;
    assert!(later_at >= bound);

    let mut unblocked =
        repair_loop(&h, "wf.main", QuarantineReason::WorkflowCodeRaised, bound).await;
    unblocked.sort();
    before.sort();
    assert_eq!(unblocked, before);
    for run in &before {
        assert_eq!(
            h.read_run(*run, None).await.run.state,
            WorkflowRunState::Active
        );
    }
    assert_eq!(
        h.read_run(later, None).await.run.state,
        WorkflowRunState::Quarantined
    );
    assert!(
        repair_loop(&h, "wf.main", QuarantineReason::WorkflowCodeRaised, bound)
            .await
            .is_empty(),
        "a second loop with the same bound finds nothing to unblock"
    );
    let next_bound = read_database_time(&h.pool, StatementLog::Off)
        .await
        .expect("database time");
    assert_eq!(
        repair_loop(
            &h,
            "wf.main",
            QuarantineReason::WorkflowCodeRaised,
            next_bound
        )
        .await,
        vec![later]
    );
    h.teardown().await;
}

fn one_task_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

async fn step_rows(h: &GraphTestHarness, run: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("step task runs")
        .get(0)
}

/// The breach that refuses the first page of the list.
async fn refused_page(h: &GraphTestHarness) -> String {
    let request = QuarantinedRunListRequest::first(2).expect("size");
    let refused = list_quarantined_runs(&h.pool, StatementLog::Off, &request)
        .await
        .expect_err("a broken quarantine");
    breach_text(&refused)
}

/// The quarantine row and the run row are two copies of one quarantine: a run
/// row that is not quarantined, or that holds another quarantine, refuses the
/// page.
#[tokio::test]
async fn a_quarantine_that_its_run_row_does_not_hold_refuses_the_page() {
    let h = GraphTestHarness::default_harness().await;
    let (run, _) = quarantined_run(&h, "wf.main", QuarantineReason::RecordUnreadable).await;
    let client = h.db.client();
    let quarantine: i64 = client
        .query_one(
            "SELECT quarantine_event_seq FROM perennial.perennial_workflow_run_quarantines \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the run has a current quarantine")
        .get(0);
    lift_checks(
        client,
        "perennial_workflow_runs",
        &["perennial_workflow_runs_quarantine_by_state"],
    )
    .await;

    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_runs SET state = 1 WHERE id = $1",
        &[&run],
    )
    .await;
    assert_eq!(
        refused_page(&h).await,
        format!(
            "workflow run {run} breaks its contract: it is Active and has a current quarantine row"
        )
    );

    let another = quarantine + 1;
    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_runs SET quarantine_event_seq = $2 WHERE id = $1",
        &[&run, &another],
    )
    .await;
    assert_eq!(
        refused_page(&h).await,
        format!(
            "quarantine {quarantine} of workflow run {run} breaks its contract: it is the current \
             one, and the run row names Some({another})"
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_deploy_bug_quarantines_every_run_at_the_build_and_the_fix_with_the_loop_restores_each_once(
) {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        Err(GraphBuildUserError::new("a deploy bug"))
    });
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("done")));
    let mut runs = Vec::new();
    for _ in 0..3 {
        runs.push(h.start_graph("wf.main", 1, b"{}").await);
    }
    let report = h.drive_until_quiescent(None, 10).await;
    let quarantined = report
        .wake_up_outcomes
        .iter()
        .filter(|(_, outcome)| {
            matches!(
                outcome,
                GraphWakeUpOutcome::Quarantined {
                    reason: QuarantineReason::WorkflowCodeRaised,
                    ..
                }
            )
        })
        .count();
    assert_eq!(
        quarantined, 3,
        "every run stops at the same place: the build"
    );
    for run in &runs {
        let events = h.read_events(*run).await;
        assert!(events
            .iter()
            .any(|e| e.kind == WorkflowEventKind::Quarantined));
    }

    h.register_builder("wf.main", 1, |_| Ok(one_task_graph()));
    let bound = read_database_time(&h.pool, StatementLog::Off)
        .await
        .expect("database time");
    let mut unblocked =
        repair_loop(&h, "wf.main", QuarantineReason::WorkflowCodeRaised, bound).await;
    unblocked.sort();
    runs.sort();
    assert_eq!(unblocked, runs);
    let _ = h.drive_until_quiescent(None, 40).await;
    for run in &runs {
        assert_eq!(
            h.read_run(*run, None).await.run.state,
            WorkflowRunState::Completed
        );
        assert_eq!(
            step_rows(&h, *run).await,
            1,
            "run {run}: one step task run, no repeat"
        );
    }
    h.teardown().await;
}
