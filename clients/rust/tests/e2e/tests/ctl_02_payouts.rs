//! Scenario CTL-02: durable parents with every kind of child under pause and both cancel policies.

#[path = "support/payouts.rs"]
mod support;

use std::collections::{BTreeMap, BTreeSet};

use perennial::{RunningSteps, StateChangeCause};
use perennial_e2e::harness::{Scenario, producer, wait_for_workers};
use perennial_e2e::invariants::{self, body_key, effect_set};
use perennial_e2e::programs::payouts::{self as program, ChildForm, ROLES, child_label};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

use support::*;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ctl02")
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

    let paused = [
        paused_batch(&app, mode, &url, "PD", ChildForm::Durable).await,
        paused_batch(&app, mode, &url, "PG", ChildForm::Graph).await,
    ];
    let stopped = [
        cancelled_batch(
            &app,
            mode,
            &url,
            "SD",
            ChildForm::Durable,
            RunningSteps::StopRunningSteps,
        )
        .await,
        cancelled_batch(
            &app,
            mode,
            &url,
            "SG",
            ChildForm::Graph,
            RunningSteps::StopRunningSteps,
        )
        .await,
    ];
    let let_finish = [
        cancelled_batch(
            &app,
            mode,
            &url,
            "LD",
            ChildForm::Durable,
            RunningSteps::LetRunningStepsFinish,
        )
        .await,
        cancelled_batch(
            &app,
            mode,
            &url,
            "LG",
            ChildForm::Graph,
            RunningSteps::LetRunningStepsFinish,
        )
        .await,
    ];

    // outcome_everywhere, history: the six parents.
    for batch in &paused {
        check_paused_batch(&app, &url, batch).await;
    }
    for batch in stopped.iter().chain(let_finish.iter()) {
        check_root_cancelled_by_operator(&app, batch).await;
        check_cancelled_children(&app, batch).await;
        let causes = invariants::state_causes(&app, &batch.root).await;
        // guarantee: D18p
        // guarantee: D66p
        // guarantee: G20
        // guarantee: R31p
        // guarantee: R32p
        // guarantee: W3
        // guarantee: W4
        assert!(
            causes.contains(&StateChangeCause::EndingByOperatorCancel),
            "{}: {causes:?}",
            batch.label
        );
    }
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    for batch in stopped.iter().chain(let_finish.iter()) {
        check_root_cancelled_by_operator(&fresh, batch).await;
    }
    fresh.close().await;

    // effects_once and bodies_bounded.
    let mut payouts: BTreeSet<String> = BTreeSet::new();
    let mut closes: BTreeSet<String> = BTreeSet::new();
    for batch in paused.iter().chain(let_finish.iter()) {
        for role in ROLES {
            let _inserted = payouts.insert(child_label(batch.label, role));
        }
    }
    for batch in &stopped {
        let _inserted = payouts.insert(child_label(batch.label, "keep"));
    }
    for batch in &paused {
        for role in ROLES {
            let _inserted = closes.insert(child_label(batch.label, role));
        }
    }
    for batch in stopped.iter().chain(let_finish.iter()) {
        let _inserted = closes.insert(child_label(batch.label, "keep"));
    }
    let payout_refs: Vec<&str> = payouts.iter().map(String::as_str).collect();
    let close_refs: Vec<&str> = closes.iter().map(String::as_str).collect();
    invariants::check_effects_once(
        &url,
        &effect_set(&[("payout", &payout_refs), ("close", &close_refs)]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for batch in paused.iter().chain(stopped.iter()).chain(let_finish.iter()) {
        for role in ROLES {
            let _previous = starts.insert(body_key("payout", &child_label(batch.label, role)), 1);
        }
    }
    for key in &closes {
        let _previous = starts.insert(body_key("close", key), 1);
    }
    invariants::check_body_starts(&url, &starts).await;
    for batch in paused.iter().chain(stopped.iter()).chain(let_finish.iter()) {
        check_payout_steps_match_effects(&app, &url, batch).await;
        check_lineage(&app, batch).await;
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => ctl_02_durable_parents_with_every_kind_of_child_under_pause_and_both_cancel_policies_isolated,
        SharedAsync => ctl_02_durable_parents_with_every_kind_of_child_under_pause_and_both_cancel_policies_shared_async,
        SharedThread => ctl_02_durable_parents_with_every_kind_of_child_under_pause_and_both_cancel_policies_shared_thread,
    ]
);
