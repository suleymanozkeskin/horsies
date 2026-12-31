//! The tests of `broker::claims::replaced_wake_ups` that use the layer durable.

use crate::durable_test_support::claims_replaced_wake_ups::{
    break_the_wake_up_record, run_lost_in_a_reused_child,
};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_store::broker::claims::replaced_wake_ups::ReplacedWakeUp;
use perennial_core_store::broker::claims::{
    read_replaced_wake_ups, ReplacedWakeUpKey, ReplacedWakeUpRead,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use std::collections::HashMap;
use uuid::Uuid;

/// The probe of the claimed runs `runs`.
async fn probe_of_runs(h: &GraphTestHarness, runs: &[Uuid]) -> ReplacedWakeUpRead {
    let keys: Vec<ReplacedWakeUpKey> = runs
        .iter()
        .map(|run| ReplacedWakeUpKey {
            workflow_run_id: *run,
            retention_class_id: h.workflow_class_id,
        })
        .collect();
    read_replaced_wake_ups(&h.pool, StatementLog::Off, &keys)
        .await
        .expect("the probe")
}

/// Whether the next claim of `run` waits for a fresh isolated child.
async fn waits_for_a_fresh_child(h: &GraphTestHarness, run: Uuid) -> bool {
    probe_of_runs(h, &[run])
        .await
        .needs_fresh_process_confirmation(run)
}

/// Puts the command `command` into the inbox of `run`, as a cascade of its
/// parent does; a cancel has the ending policy `policy`.
async fn put_into_the_inbox(h: &GraphTestHarness, run: Uuid, command: i16, policy: Option<i16>) {
    let inserted =
        h.db.client()
            .execute(
                "INSERT INTO perennial.perennial_workflow_run_inbox ( \
                 workflow_run_id, seq, other_run_id, signal_seq, step_seq, kind, \
                 outcome_kind, command, fact_kind, ending_task_policy \
             ) VALUES ( \
                 $1, nextval('perennial.perennial_workflow_run_inbox_seq'), NULL, NULL, NULL, 4, \
                 NULL, $2, NULL, $3 \
             )",
                &[&run, &command, &policy],
            )
            .await
            .expect("insert an inbox command");
    assert_eq!(inserted, 1);
}

#[tokio::test]
async fn a_run_lost_in_a_reused_child_waits_for_a_fresh_one_until_it_is_cancelled() {
    let h = GraphTestHarness::default_harness().await;
    let run = run_lost_in_a_reused_child(&h).await;
    assert!(waits_for_a_fresh_child(&h, run).await);

    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;

    assert!(
        !waits_for_a_fresh_child(&h, run).await,
        "an ending runs no code of the run"
    );
    h.teardown().await;
}

/// A broken record is the breach of its run alone, and it does not say whether
/// the run needs a fresh process: the rule fails closed. A cancelled run needs
/// none, whatever its records say.
#[tokio::test]
async fn a_broken_record_gives_its_run_alone_a_fresh_process_until_the_run_is_cancelled() {
    let h = GraphTestHarness::default_harness().await;
    let broken = run_lost_in_a_reused_child(&h).await;
    break_the_wake_up_record(&h, broken).await;
    let good = h.start_graph("wf.child", 1, b"{}").await;

    let read = probe_of_runs(&h, &[broken, good]).await;

    assert_eq!(
        read.found,
        HashMap::from([(good, ReplacedWakeUp::FirstWakeUp)])
    );
    let breach = read.broken[&broken].to_string();
    assert!(
        breach.ends_with(&format!(
            " of workflow run {broken} has the seat end 99, outside its CHECK"
        )),
        "{breach}"
    );
    assert!(read.needs_fresh_process_confirmation(broken));
    assert!(!read.needs_fresh_process_confirmation(good));

    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(broken, cancel).await;

    assert!(!waits_for_a_fresh_child(&h, broken).await);
    let ending = HashMap::from([(broken, ReplacedWakeUp::RunsNoCode)]);
    let read = probe_of_runs(&h, &[broken]).await;
    assert_eq!((read.found, read.broken), (ending, HashMap::new()));
    h.teardown().await;
}

#[tokio::test]
async fn a_run_with_the_cancel_of_its_parent_in_its_inbox_waits_for_no_fresh_child() {
    let h = GraphTestHarness::default_harness().await;
    let run = run_lost_in_a_reused_child(&h).await;
    let (parents_pause, cancel) = (8, 3);
    put_into_the_inbox(&h, run, parents_pause, None).await;
    assert!(
        waits_for_a_fresh_child(&h, run).await,
        "a paused run runs its code after a resume"
    );

    put_into_the_inbox(&h, run, cancel, Some(2)).await;

    assert!(
        !waits_for_a_fresh_child(&h, run).await,
        "the wake-up applies the cancel before any code of the run"
    );
    h.teardown().await;
}
