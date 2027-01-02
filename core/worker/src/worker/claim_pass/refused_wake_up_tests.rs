//! Live PostgreSQL test of a wake-up claim pass that meets a run whose begin
//! the database refuses each time.
//!
//! The test repeats what the worker does between two claim passes
//! (`claim_wake_ups` in `worker/from_manifest/serve.rs`): after a pass that
//! failed or left claims, it reconciles the claimed wake-ups of the worker,
//! then it claims again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{run_wake_up_claim_and_begin_pass, RegisteredWorkflowVersions};
use perennial_core_durable::durable::wake_up::{
    release_unheld_wake_ups, ReleasedUnheldWakeUps, ReleasesEnd,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::claims::ClaimWakeUpsRequest;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::terminalization::LostWorkCause;
use perennial_core_store::test_support::registries::registration_of;

const WORKFLOW: &str = "dur.refused";

/// The claim passes of the test. Each pass is one round of the worker's loop.
const ROUNDS: usize = 6;

/// What one round did.
#[derive(Debug)]
struct Round {
    /// The reconcile before the pass: `None` when no earlier pass asked for one.
    reconciled: Option<String>,
    /// The runs whose wake-up the pass began, or the error of the pass.
    pass: Result<Vec<Uuid>, String>,
    /// The claim generation that the refused run held after the pass.
    refused_generation: Option<i64>,
    /// The state of the queue entry of the healthy run after the pass.
    healthy_entry_state: i16,
}

/// The claim generation of the entry of `refused`, and the state of the entry of
/// `healthy`.
async fn entries_after(h: &GraphTestHarness, refused: Uuid, healthy: Uuid) -> (Option<i64>, i16) {
    let reader = h.db.connect().await;
    let refused_generation: Option<i64> = reader
        .query_one(
            "SELECT claim_generation FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&refused],
        )
        .await
        .expect("the entry of the refused run")
        .get(0);
    let healthy_entry_state: i16 = reader
        .query_one(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&healthy],
        )
        .await
        .expect("the entry of the healthy run")
        .get(0);
    (refused_generation, healthy_entry_state)
}

/// One round of the worker: the reconcile that an earlier pass asked for, with
/// the runs in `held` kept, then one claim-and-begin pass.
async fn one_round(
    h: &GraphTestHarness,
    reconcile_needed: bool,
    held: &HashSet<Uuid>,
    refused: Uuid,
    healthy: Uuid,
) -> (Round, bool) {
    let reconciled = match reconcile_needed {
        false => None,
        true => Some(
            match release_unheld_wake_ups(
                &h.pool,
                StatementLog::Off,
                registration_of(&h.pool, h.ids.worker_id).await,
                held,
                LostWorkCause::NotHeldByWorker,
            )
            .await
            {
                Ok(ReleasedUnheldWakeUps {
                    reconciled: done,
                    end: ReleasesEnd::WithoutAFailure,
                }) => format!(
                    "released {} kept {} skipped {}",
                    done.released_unhosted, done.kept_hosted, done.skipped
                ),
                Ok(ReleasedUnheldWakeUps {
                    reconciled: _,
                    end: ReleasesEnd::StoppedBy(error),
                }) => format!("failed: {error}"),
                Err(error) => format!("failed: {error}"),
            },
        ),
    };
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: held.iter().copied().collect(),
    };
    let mut begun = Vec::new();
    let pass = run_wake_up_claim_and_begin_pass(
        &h.pool,
        StatementLog::Off,
        &request,
        &RegisteredWorkflowVersions::default(),
        None,
        &CancellationToken::new(),
        |wake_up| begun.push(wake_up.workflow_run_id),
    )
    .await;
    let (pass, needs_reconcile) = match pass {
        Ok(outcome) => (Ok(begun), outcome.left_claimed()),
        Err(error) => (Err(error.to_string()), true),
    };
    let (refused_generation, healthy_entry_state) = entries_after(h, refused, healthy).await;
    let round = Round {
        reconciled,
        pass,
        refused_generation,
        healthy_entry_state,
    };
    (round, needs_reconcile)
}

/// Makes the database refuse each update of the row of `run` in `leaf`, with
/// the SQLSTATE of a missing privilege (42501).
async fn refuse_updates_of(h: &GraphTestHarness, leaf: &str, run: Uuid) {
    h.db.connect()
        .await
        .batch_execute(&format!(
            "CREATE FUNCTION perennial.hunt_refuse_one_run() RETURNS trigger LANGUAGE plpgsql AS $f$ \
             BEGIN \
                 IF NEW.id = TG_ARGV[0]::uuid THEN \
                     RAISE EXCEPTION 'the test refuses each update of workflow run %', NEW.id \
                         USING ERRCODE = 'insufficient_privilege'; \
                 END IF; \
                 RETURN NEW; \
             END $f$; \
             CREATE TRIGGER hunt_refuse_one_run BEFORE UPDATE ON perennial.\"{leaf}\" \
             FOR EACH ROW EXECUTE FUNCTION perennial.hunt_refuse_one_run('{run}')"
        ))
        .await
        .expect("the trigger that refuses the run");
}

/// The database refuses each update of the row of one run. The pass claims that
/// run and a second, healthy run together. The begin of the first run fails each
/// time; the test states what then happens to the second run, and what the
/// database keeps of the refused begins.
#[tokio::test]
async fn a_run_whose_begin_is_refused_each_time_does_not_stop_the_wake_ups_after_it() {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    };
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let refused = h.start_graph(WORKFLOW, 1, b"{}").await;
    let healthy = h.start_graph(WORKFLOW, 1, b"{}").await;
    let leaf = h.run_leaf_of(refused).await;
    refuse_updates_of(&h, &leaf, refused).await;
    let admin = h.db.connect().await;

    let mut rounds: Vec<Round> = Vec::with_capacity(ROUNDS);
    let mut held: HashSet<Uuid> = HashSet::new();
    let mut reconcile_needed = false;
    for _ in 0..ROUNDS {
        let (round, needs_reconcile) =
            one_round(&h, reconcile_needed, &held, refused, healthy).await;
        if let Ok(begun) = &round.pass {
            held.extend(begun.iter().copied());
        }
        reconcile_needed = needs_reconcile;
        rounds.push(round);
    }

    let stored = admin
        .query_one(
            &format!(
                "SELECT r.wake_up_crash_count, r.state, \
                        (SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups w \
                         WHERE w.workflow_run_id = r.id), \
                        (SELECT count(*) FROM perennial.perennial_workflow_run_quarantines q \
                         WHERE q.workflow_run_id = r.id) \
                 FROM perennial.\"{leaf}\" r WHERE r.id = $1"
            ),
            &[&refused],
        )
        .await
        .expect("the row of the refused run");
    let kept: (i16, i16, i64, i64) = (stored.get(0), stored.get(1), stored.get(2), stored.get(3));
    let generations: HashSet<i64> = rounds
        .iter()
        .filter_map(|round| round.refused_generation)
        .collect();
    let healthy_began = held.contains(&healthy);
    let report = format!(
        "healthy run began: {healthy_began}; claim generations of the refused run: {}; \
         of the refused run the database keeps (crash count, run state, wake-up records, \
         quarantine rows) = {kept:?}; rounds: {rounds:?}",
        generations.len()
    );
    h.teardown().await;
    assert!(healthy_began, "{report}");
}

/// The database refuses the begin of one run with two healthy runs beside it in
/// the same claim pass: the pass puts the refused run in `refused`, leaves
/// `left_claimed` false, and hands both healthy runs over.
#[tokio::test]
async fn a_refused_begin_beside_two_healthy_runs_hands_over_both_others() {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    };
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let refused = h.start_graph(WORKFLOW, 1, b"{}").await;
    let healthy_a = h.start_graph(WORKFLOW, 1, b"{}").await;
    let healthy_b = h.start_graph(WORKFLOW, 1, b"{}").await;
    let leaf = h.run_leaf_of(refused).await;
    refuse_updates_of(&h, &leaf, refused).await;

    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    let mut begun = Vec::new();
    let outcome = run_wake_up_claim_and_begin_pass(
        &h.pool,
        StatementLog::Off,
        &request,
        &RegisteredWorkflowVersions::default(),
        None,
        &CancellationToken::new(),
        |wake_up| begun.push(wake_up.workflow_run_id),
    )
    .await
    .expect("the wake-up claim pass");

    assert!(!outcome.left_claimed());
    assert_eq!(outcome.begun_count, 2);
    assert_eq!(
        begun.into_iter().collect::<HashSet<Uuid>>(),
        HashSet::from([healthy_a, healthy_b])
    );
    let [refusal] = outcome.refused.as_slice() else {
        panic!("expected one refused wake-up: {:?}", outcome.refused);
    };
    assert_eq!(refusal.claimed.workflow_run_id, refused);
    assert_eq!(refusal.sqlstate, "42501");
    h.teardown().await;
}
