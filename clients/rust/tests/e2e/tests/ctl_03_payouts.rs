//! Scenario CTL-03: durable parents with every kind of child failed by the operator or ended by the deadline.

#[path = "support/payouts.rs"]
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    DurableFunction, ReasonCode, RunDeadline, RunEndKind, StateChangeCause, WaitError,
    WorkflowRunEvent,
};
use perennial_e2e::flt_helpers::start_run;
use perennial_e2e::harness::{Scenario, producer, wait_for_workers};
use perennial_e2e::helpers::{wait_body_keys, wait_for_end};
use perennial_e2e::invariants::{self, body_key, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::payouts::{self as program, ChildForm, ROLES, child_label};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

use support::*;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ctl03")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selected = Selection::standard(Program::Payouts, mode);
    let _worker = scenario
        .workers
        .start(selected, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    wait_for_workers(&app, 1).await;

    let failed = [
        failed_batch(&app, mode, &url, "FD", ChildForm::Durable).await,
        failed_batch(&app, mode, &url, "FG", ChildForm::Graph).await,
    ];
    let late = [
        deadline_batch(&app, mode, &url, "TD", ChildForm::Durable).await,
        deadline_batch(&app, mode, &url, "TG", ChildForm::Graph).await,
    ];

    for batch in &failed {
        check_root_failed_by_operator(&app, batch).await;
        let causes = invariants::state_causes(&app, &batch.root).await;
        // guarantee: R42p
        // guarantee: W3
        assert!(
            causes.contains(&StateChangeCause::EndingByOperatorFail),
            "{}: {causes:?}",
            batch.label
        );
    }
    for batch in &late {
        check_root_deadline_passed(&app, batch).await;
        let causes = invariants::state_causes(&app, &batch.root).await;
        // guarantee: D18p
        // guarantee: R52p
        assert!(
            causes.contains(&StateChangeCause::EndingByDeadline),
            "{}: {causes:?}",
            batch.label
        );
    }
    for batch in failed.iter().chain(late.iter()) {
        let events = invariants::history(&app, &batch.root).await;
        let ending: Vec<usize> = events
            .iter()
            .enumerate()
            .filter_map(|(index, row)| match &row.event {
                WorkflowRunEvent::StateChanged {
                    run_id: run, cause, ..
                } if run == batch.root.id()
                    && matches!(
                        cause,
                        StateChangeCause::EndingByOperatorFail | StateChangeCause::EndingByDeadline
                    ) =>
                {
                    Some(index)
                }
                _ => None,
            })
            .collect();
        let ended: Vec<usize> = events
            .iter()
            .enumerate()
            .filter_map(|(index, row)| match &row.event {
                WorkflowRunEvent::Ended { run_id: run, .. } if run == batch.root.id() => {
                    Some(index)
                }
                _ => None,
            })
            .collect();
        // guarantee: R32p
        assert!(
            ending.len() == 1 && ended.len() == 1 && ending[0] < ended[0],
            "{}: ending {ending:?}, ended {ended:?}",
            batch.label
        );
        check_cancelled_children(&app, batch).await;
        check_payout_steps_match_effects(&app, &url, batch).await;
        check_lineage(&app, batch).await;
    }
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    for batch in &failed {
        check_root_failed_by_operator(&fresh, batch).await;
    }
    for batch in &late {
        check_root_deadline_passed(&fresh, batch).await;
    }
    fresh.close().await;

    let keeps: BTreeSet<String> = failed
        .iter()
        .chain(late.iter())
        .map(|batch| child_label(batch.label, "keep"))
        .collect();
    let keep_refs: Vec<&str> = keeps.iter().map(String::as_str).collect();
    invariants::check_effects_once(
        &url,
        &effect_set(&[("payout", &keep_refs), ("close", &keep_refs)]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for batch in failed.iter().chain(late.iter()) {
        for role in ROLES {
            let _previous = starts.insert(body_key("payout", &child_label(batch.label, role)), 1);
        }
    }
    for key in &keeps {
        let _previous = starts.insert(body_key("close", key), 1);
    }
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => ctl_03_durable_parents_with_every_kind_of_child_failed_by_the_operator_or_ended_by_the_deadline_isolated,
        SharedAsync => ctl_03_durable_parents_with_every_kind_of_child_failed_by_the_operator_or_ended_by_the_deadline_shared_async,
    ]
);

/// How far a deadline that counts from the start is before the right one.
const START_DELAY: Duration = Duration::from_secs(3);

/// Time for the step to stand at its gate before the deadline: a due run and a new step can each wait for one claim poll of
/// 5 s. It is above `START_DELAY` too: the run table takes no deadline at or before the due time, so a longer delay would
/// hide a deadline that counts from the start behind a refused start.
const DEADLINE_OF_THE_DELAYED_RUN: Duration = Duration::from_secs(12);

/// The run is due three seconds after its start. Its step stands at a gate, so the run ends at its deadline: the due time
/// and the time that the start gave, and not the start time and that time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_03_the_deadline_of_a_delayed_start_counts_from_its_due_time() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "ctl03_delayed")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let _worker = scenario
        .workers
        .start(Selection::standard(Program::Payouts, mode), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    let run = start_run(&app, || {
        program::shared_async::ChildDurable::call(program::Label {
            label: "delayed".to_owned(),
        })
        .delay(START_DELAY)
        .deadline(RunDeadline::After(DEADLINE_OF_THE_DELAYED_RUN))
    })
    .await;
    let facts = app
        .state(&run)
        .await
        .unwrap_or_else(|reason| panic!("the delayed run: {reason}"));
    // A run starts at the start of its transaction, and its delay counts from the time of the call, a moment later.
    assert!(facts.due_at >= facts.started_at + START_DELAY, "{facts:?}");
    let deadline = facts.due_at + DEADLINE_OF_THE_DELAYED_RUN;
    // guarantee: R52p
    assert_eq!(
        facts.deadline,
        Some(deadline),
        "the deadline of the delayed start: {facts:?}"
    );

    // The step stands at its gate from the due time on: only the deadline ends the run.
    wait_body_keys(&url, "payout", &["delayed"], 1).await;
    let starts = ledger::start_times(&url, "payout")
        .await
        .expect("read the starts of payout");
    assert!(
        starts["delayed"].iter().all(|began| *began >= facts.due_at),
        "{starts:?}, {facts:?}"
    );
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    // guarantee: R52p
    assert!(matches!(&end, Err(WaitError::NotCompleted(_))), "{end:?}");
    invariants::check_workflow_not_completed(
        &app,
        &run,
        RunEndKind::DeadlinePassed,
        ReasonCode::WorkflowRunDeadlinePassed,
    )
    .await;
    let (ended_at, _) = invariants::end_event(&app, &run).await;
    // guarantee: R52p
    assert!(
        ended_at >= deadline,
        "ended at {ended_at}, before the deadline of {facts:?}"
    );
    invariants::check_effects_once(&url, &effect_set(&[])).await;
    invariants::check_body_starts(&url, &BTreeMap::from([(body_key("payout", "delayed"), 1)]))
        .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
