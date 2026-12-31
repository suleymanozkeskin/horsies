//! Two-session races that earlier forms of the engine's statements lost:
//! each is a test of the current statements, in a fixed lock order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::harness::{wait_until_blocked_by, Holder, LockWait};
use perennial_core_durable::durable::graph_steps::execute_graph_wake_up;
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, yield_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest, YieldWakeUpRequest,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::defaults::LOCK_NS_LIMIT_KEY;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest, ClaimedWakeUp};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::history::identity::keys::whole_limit_key_digest;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

/// A graph of one task step with its own priority.
const PRIORITIZED: &str = "wf.prioritized";
/// The priority of the step: no send of the test wrote a pair with it.
const STEP_PRIORITY: i16 = 7;

/// A step that a graph slice starts on a (route, priority) pair that no send
/// wrote is claimed: the slice writes the pair with the step's task run. A
/// claim reads the pairs of `perennial_route_priorities`, so an entry on a
/// pair that is not there would wait for ever.
#[tokio::test]
async fn a_step_task_run_on_a_route_priority_pair_that_no_send_wrote_is_claimed_by_the_next_claim()
{
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph(PRIORITIZED));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(PRIORITIZED, 1, |_| {
        let mut step = GraphTaskNodeSpec::new("t.a");
        step.priority_override = Some(STEP_PRIORITY);
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "only", step, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let observer = h.db.connect().await;
    let pairs = "SELECT count(*) FROM perennial.perennial_route_priorities WHERE priority = $1";
    let before: i64 = observer
        .query_one(pairs, &[&STEP_PRIORITY])
        .await
        .expect("count the pairs")
        .get(0);
    assert_eq!(before, 0, "no send wrote the pair");
    let run = h.start_graph(PRIORITIZED, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let after: i64 = observer
        .query_one(pairs, &[&STEP_PRIORITY])
        .await
        .expect("count the pairs")
        .get(0);
    assert_eq!(after, 1, "the slice wrote the pair of its step");
    let claimed = h
        .claim_and_begin_one_task()
        .await
        .expect("the claim takes the step on its new pair");
    let owner: Uuid = observer
        .query_one(
            "SELECT workflow_run_id FROM perennial.perennial_task_runs WHERE id = $1",
            &[&claimed.claimed.task_run_id],
        )
        .await
        .expect("the claimed task run")
        .get(0);
    assert_eq!(owner, run);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The holder deadlock: two slices that start steps of two run limits in
// opposite step order
// ---------------------------------------------------------------------------

/// The two run limits of the deadlock demo, one place each.
const LIMIT_A: &str = "races.limit_a";
const LIMIT_B: &str = "races.limit_b";
/// A task of [`LIMIT_A`] and a task of [`LIMIT_B`].
const TASK_A: &str = "t.limit_a";
const TASK_B: &str = "t.limit_b";
/// A graph whose steps are, in step order, a task of A and a task of B.
const GRAPH_A_THEN_B: &str = "wf.a_then_b";
/// The same steps in the opposite order.
const GRAPH_B_THEN_A: &str = "wf.b_then_a";

fn whole_limit(name: &str) -> RunLimitBinding {
    RunLimitBinding {
        limit_name: name.to_owned(),
        scope: RunLimitScope::WholeLimit,
    }
}

fn one_place(name: &str) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: 1,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

/// A graph of two independent task steps, in the order of `tasks`.
fn two_steps(tasks: [&'static str; 2]) -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "first", GraphTaskNodeSpec::new(tasks[0]), vec![]),
            GraphNodeSpec::task(2, "second", GraphTaskNodeSpec::new(tasks[1]), vec![]),
        ],
        end: GraphEndRule::all_of(
            Some(1),
            vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
        ),
    }
}

async fn deadlock_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_task(TASK_A, Some(whole_limit(LIMIT_A)))
        .with_task(TASK_B, Some(whole_limit(LIMIT_B)))
        .with_run_limit(one_place(LIMIT_A))
        .with_run_limit(one_place(LIMIT_B))
        .with_workflow(WorkflowSpecConfig::graph(GRAPH_A_THEN_B))
        .with_workflow(WorkflowSpecConfig::graph(GRAPH_B_THEN_A));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(GRAPH_A_THEN_B, 1, |_| Ok(two_steps([TASK_A, TASK_B])));
    h.register_builder(GRAPH_B_THEN_A, 1, |_| Ok(two_steps([TASK_B, TASK_A])));
    h
}

/// The lock key of the whole-limit key of the limit `name`.
async fn limit_key_lock(observer: &tokio_postgres::Client, name: &str) -> i32 {
    let digest = whole_limit_key_digest(name);
    observer
        .query_one(
            "SELECT perennial.perennial_run_limit_lock_key(run_limit_id, $2) \
             FROM perennial.perennial_run_limits WHERE name = $1",
            &[&name, &digest],
        )
        .await
        .expect("the lock key of the limit")
        .get(0)
}

/// How many advisory locks of the limit key namespace the backend `pid` holds
/// on the key `key`.
async fn limit_key_locks_held(observer: &tokio_postgres::Client, pid: i32, key: i32) -> i64 {
    observer
        .query_one(
            "SELECT count(*) FROM pg_locks \
             WHERE pid = $1 AND locktype = 'advisory' AND granted \
               AND classid = $2::int4::oid AND objid = $3::int4::oid",
            &[&pid, &LOCK_NS_LIMIT_KEY, &key],
        )
        .await
        .expect("read the advisory locks of the backend")
        .get(0)
}

/// Two graph slices start steps of two run limits in opposite step order.
/// A slice takes the limit key locks of all its steps in ascending key order
/// before it dispatches any step, so a slice that waits for the higher key
/// already holds the lower key, and the other slice waits for the lower key
/// holding none. No cycle forms. A session that holds the higher key forces
/// the order of the two waits.
#[tokio::test]
async fn two_slices_that_start_limited_steps_in_opposite_order_take_the_keys_in_ascending_order_and_never_deadlock(
) {
    let h = deadlock_fixture().await;
    let _ab = h.start_graph(GRAPH_A_THEN_B, 1, b"{}").await;
    let _ba = h.start_graph(GRAPH_B_THEN_A, 1, b"{}").await;
    let begun_ab = h.begin_next_wake_up_of(GRAPH_A_THEN_B).await;
    let begun_ba = h.begin_next_wake_up_of(GRAPH_B_THEN_A).await;
    let observer = h.db.connect().await;
    let key_a = limit_key_lock(&observer, LIMIT_A).await;
    let key_b = limit_key_lock(&observer, LIMIT_B).await;
    assert_ne!(key_a, key_b, "the two keys are two locks");
    let (low, high) = (key_a.min(key_b), key_a.max(key_b));

    let holder = Holder::connect(h.db.url()).await;
    holder.begin().await;
    let _taken = holder
        .query(
            "SELECT pg_advisory_xact_lock($1, $2)",
            &[&LOCK_NS_LIMIT_KEY, &high],
        )
        .await;
    let run_slice = |begun| {
        execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        )
    };
    let (first, second, ()) = tokio::join!(run_slice(&begun_ab), run_slice(&begun_ba), async {
        let waits_for_high =
            wait_until_blocked_by(&observer, holder.pid(), LockWait::Advisory).await;
        assert_eq!(
            limit_key_locks_held(&observer, waits_for_high, low).await,
            1,
            "the slice that waits for the higher key holds the lower key"
        );
        let waits_for_low =
            wait_until_blocked_by(&observer, waits_for_high, LockWait::Advisory).await;
        assert_eq!(
            limit_key_locks_held(&observer, waits_for_low, high).await,
            0,
            "the other slice waits for the lower key and holds no key"
        );
        assert_eq!(limit_key_locks_held(&observer, waits_for_low, low).await, 0);
        holder.commit().await;
    });
    let first = first.expect("the first slice has no deadlock");
    let second = second.expect("the second slice has no deadlock");
    for outcome in [first, second] {
        assert!(
            !matches!(
                outcome,
                perennial_core_durable::durable::graph_steps::GraphWakeUpOutcome::LostClaim
                    | perennial_core_durable::durable::graph_steps::GraphWakeUpOutcome::RunAbsent
            ),
            "got {outcome:?}"
        );
    }
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The claim generation of an entry that a second claim re-reads
// ---------------------------------------------------------------------------

/// The advisory lock that the stalled clock waits for.
const STALL_LOCK_NAMESPACE: i32 = 7;
const STALL_LOCK_KEY: i32 = 7;

/// Replaces `perennial_now()` with a volatile clock (the planner then does not
/// call it while it plans, so the stall is at the execution of the statement)
/// that waits for a shared advisory
/// lock at its one armed call (the call whose sequence value equals the
/// target), so a statement stops after it took its snapshot and before it
/// reaches the rows that it claims. Installed after the test clock.
const INSTALL_STALLING_CLOCK_SQL: &str = "\
CREATE SEQUENCE perennial.perennial_test_stall_calls; \
CREATE TABLE perennial.perennial_test_stall_target (target bigint NOT NULL); \
INSERT INTO perennial.perennial_test_stall_target VALUES (0); \
CREATE OR REPLACE FUNCTION perennial.perennial_now() RETURNS timestamptz LANGUAGE plpgsql VOLATILE AS $$ \
BEGIN \
    IF current_query() LIKE '%perennial_claim_generation%' THEN \
        IF nextval('perennial.perennial_test_stall_calls') = (SELECT target FROM perennial.perennial_test_stall_target) THEN \
            PERFORM pg_advisory_lock_shared(7, 7); \
            PERFORM pg_advisory_unlock_shared(7, 7); \
        END IF; \
    END IF; \
    RETURN now() + (SELECT offset_by FROM perennial.perennial_test_clock); \
END $$;";

/// Arms the clock: the next call of `perennial_now()` inside a wake-up claim
/// statement stalls. The claim statement reads the clock for the entries that
/// are due before it locks a row, and takes the generation after that lock:
/// the stall holds the statement before both.
const ARM_STALLING_CLOCK_SQL: &str = "\
SELECT setval('perennial.perennial_test_stall_calls', 1000); \
UPDATE perennial.perennial_test_stall_target SET target = 1001";

/// Begins the claimed wake-up `claimed` of `run` as the worker of the harness.
async fn begin_claimed_wake_up(
    h: &GraphTestHarness,
    run: Uuid,
    claimed: &ClaimedWakeUp,
) -> BeginWakeUpOutcome {
    begin_wake_up(
        &h.pool,
        StatementLog::Off,
        &BeginWakeUpRequest {
            workflow_run_id: run,
            retention_class_id: claimed.retention_class_id,
            worker_id: h.ids.worker_id,
            claim_generation: claimed.claim_generation,
            served_version_ids: None,
            crash_limit: None,
        },
    )
    .await
    .expect("begin the wake-up")
}

/// The first session: claims the entry, begins it, yields it, makes the
/// released entry due before the start of the stalled statement, and lets the
/// stalled statement go. Gives the generation of its claim.
async fn claim_begin_and_release_while_the_other_claim_stalls(
    h: &GraphTestHarness,
    run: Uuid,
    request: &ClaimWakeUpsRequest,
    holder: &Holder,
) -> i64 {
    let observer = h.db.connect().await;
    let _stalled = wait_until_blocked_by(&observer, holder.pid(), LockWait::Advisory).await;
    let early = claim_wake_ups(&h.pool, StatementLog::Off, request)
        .await
        .expect("the first claim")
        .claimed
        .into_iter()
        .next()
        .expect("the first claim takes the entry");
    assert_eq!(early.workflow_run_id, run);
    let begun = begin_claimed_wake_up(h, run, &early).await;
    assert!(matches!(begun, BeginWakeUpOutcome::Begun(_)), "{begun:?}");
    let _yielded = yield_wake_up(
        &h.pool,
        StatementLog::Off,
        &YieldWakeUpRequest {
            workflow_run_id: run,
            retention_class_id: early.retention_class_id,
            worker_id: h.ids.worker_id,
            claim_generation: early.claim_generation,
            steps_recorded: 0,
            next_route_id: None,
        },
    )
    .await
    .expect("the first yield");
    // The release is due at its own time, which is after the start of the
    // stalled statement: make it due before that start.
    let _backdated = observer
        .execute(
            "UPDATE perennial.perennial_wake_up_queue \
             SET due_at = due_at - interval '1 hour' WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("back-date the released entry");
    let _unlocked = holder
        .query(
            "SELECT pg_advisory_unlock($1, $2)",
            &[&STALL_LOCK_NAMESPACE, &STALL_LOCK_KEY],
        )
        .await;
    early.claim_generation
}

/// Two sessions claim the same wake-up entry. The second claim takes its
/// snapshot, then stops. The first claim takes the entry, begins it and
/// yields it, which commits a newer version of the entry (due before the
/// start of the second claim). The second claim then locks the newer version
/// (the statement re-checks the row it had planned to take) and claims it.
/// The generation is taken in the claim statement at the update of the row,
/// so the later claim has the larger one, and its begin is not refused as
/// older than the begun generation.
#[tokio::test]
async fn a_claim_that_re_reads_an_entry_a_newer_claim_took_and_released_takes_a_larger_generation()
{
    let h = deadlock_fixture().await;
    h.install_test_clock().await;
    h.db.client()
        .batch_execute(INSTALL_STALLING_CLOCK_SQL)
        .await
        .expect("install the stalling clock");
    let run = h.start_graph(GRAPH_A_THEN_B, 1, b"{}").await;
    let holder = Holder::connect(h.db.url()).await;
    let _held = holder
        .query(
            "SELECT pg_advisory_lock($1, $2)",
            &[&STALL_LOCK_NAMESPACE, &STALL_LOCK_KEY],
        )
        .await;
    holder.batch(ARM_STALLING_CLOCK_SQL).await;
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let (late, first_generation) = tokio::join!(
        claim_wake_ups(&h.pool, StatementLog::Off, &request),
        claim_begin_and_release_while_the_other_claim_stalls(&h, run, &request, &holder),
    );
    let late = late
        .expect("the second claim")
        .claimed
        .into_iter()
        .next()
        .expect("the second claim takes the released entry");
    assert_eq!(late.workflow_run_id, run);
    assert!(
        late.claim_generation > first_generation,
        "the later claim has the larger generation: {} after {first_generation}",
        late.claim_generation
    );
    let begun = begin_claimed_wake_up(&h, run, &late).await;
    assert!(
        matches!(begun, BeginWakeUpOutcome::Begun(_)),
        "the begin of the later claim is not refused: {begun:?}"
    );
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The placement of a run that was blamed, kept at the unblock
// ---------------------------------------------------------------------------

/// A run that reached its crash limit has the placement of a blamed run (its
/// wake-ups claim on the isolated route). The unblock arms its wake-up
/// through `ARM_RUN_WAKE`, which picks the route by the stored placement: the
/// entry is on the isolated route again, and the placement and the suspect
/// count stay.
#[tokio::test]
async fn an_unblock_arms_the_wake_up_of_a_blamed_run_on_the_isolated_route_of_its_placement() {
    use perennial_core_model::core::id_texts::QuarantineId;
    use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
    const CRASH_LIMIT: i16 = 3;
    const ISOLATED_MODE: i16 = 1;
    let h = deadlock_fixture().await;
    let run = h.start_graph(GRAPH_A_THEN_B, 1, b"{}").await;
    let observer = h.db.connect().await;
    let _updated = observer
        .execute(
            "UPDATE perennial.perennial_workflow_runs \
             SET wake_up_crash_count = $2, wake_up_suspect_count = 2, wake_up_placement = 2, \
                 wake_up_generation = nextval('perennial.perennial_claim_generation') \
             WHERE id = $1",
            &[&run, &CRASH_LIMIT],
        )
        .await
        .expect("a run that began, reached its crash limit and was blamed");
    let begun = h
        .claim_and_begin_wake_up(Some(CRASH_LIMIT))
        .await
        .expect("a wake-up is due");
    assert!(
        matches!(begun, BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }),
        "{begun:?}"
    );
    let event_seq: i64 = observer
        .query_one(
            "SELECT quarantine_event_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the quarantine")
        .get(0);
    h.command_applies(
        run,
        WorkflowRunCommandAction::Unblock {
            quarantine: QuarantineId::from_event_seq(event_seq),
        },
    )
    .await;
    let row = observer
        .query_one(
            "SELECT cr.execution_mode, r.wake_up_placement, r.wake_up_suspect_count, \
                    r.wake_up_crash_count \
             FROM perennial.perennial_wake_up_queue q \
             JOIN perennial.perennial_claim_routes cr ON cr.route_id = q.route_id \
             JOIN perennial.perennial_workflow_runs r ON r.id = q.workflow_run_id \
             WHERE q.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the wake-up entry after the unblock");
    assert_eq!(row.get::<_, i16>(0), ISOLATED_MODE, "the isolated route");
    assert_eq!(row.get::<_, i16>(1), 2, "the placement stays");
    assert_eq!(row.get::<_, i16>(2), 2, "the suspect count stays");
    assert_eq!(
        row.get::<_, i16>(3),
        0,
        "the unblock resets the crash count"
    );
    h.teardown().await;
}
