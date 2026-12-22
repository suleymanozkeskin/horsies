//! Scenario CTL-03: durable parents with every kind of child failed by the operator or ended by the deadline.

#[path = "support/payouts.rs"]
mod support;

use std::collections::{BTreeMap, BTreeSet};

use horsies::{StateChangeCause, WorkflowRunEvent};
use horsies_e2e::harness::{Scenario, producer, wait_for_workers};
use horsies_e2e::invariants::{self, body_key, effect_set};
use horsies_e2e::programs::payouts::{self as program, ChildForm, ROLES, child_label};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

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
                WorkflowRunEvent::StateChanged { run, cause, .. }
                    if run == batch.root.id()
                        && matches!(
                            cause,
                            StateChangeCause::EndingByOperatorFail
                                | StateChangeCause::EndingByDeadline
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
                WorkflowRunEvent::Ended { run, .. } if run == batch.root.id() => Some(index),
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
