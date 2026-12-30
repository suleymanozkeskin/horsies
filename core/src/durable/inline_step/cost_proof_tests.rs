//! Exact-count tests, correctness proofs, and commit-bell / gating tests for
//! the per-step cost cuts of one inline durable step.
//!
//! 1. `target_counts`: exact-count assertions for the target cost of one
//!    succeeding inline step (5 round trips through a transaction pooler, 4 on
//!    a direct connection, 2 write commits, no call to
//!    `perennial_end_task_run_batch`, direct leaf inserts, and zero
//!    `perennial_end_task_run_batch` plan-cache contexts on a kept connection).
//! 2. `proof_1_waiter_look`: proves that a change wait on an inline (`invocation
//!    = 2`) or database (`invocation = 3`) step task run (open or ended, alone
//!    or in a wait on many runs) is always refused with
//!    `WaitTargetRunsInsideWakeUp` and deletes any temporary waiter row.
//! 3. `proof_2_lock_order`: proves on live PostgreSQL that the folded
//!    autocommit end statement takes the run row lock and then the exclusive
//!    run advisory lock in order, preserves concurrent pause/cancel updates,
//!    fences out lease-expiry/superseded-attempt races, refuses non-READ
//!    COMMITTED sessions, and keeps a clean generic plan with leaf writes.
//! 4. `proof_3_lost_answer`: proves with wire-level reply cuts (both before
//!    arrival and after server commit, via `ReplyRelay` and `TaskFaultProxy`)
//!    that resending the folded autocommit end statement records the end row,
//!    step outcome, feed event, outbox notice, rank, and `open_steps` exactly
//!    once.
//! 5. `commit_bell_and_gating_tests`: proves `commit_bell` rings on both `Ok`
//!    and `OutcomeUnknown` of the autocommit inline end, and `FeedTap` keeps
//!    the end transaction and captures both begin and end feed groups.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::sync::oneshot;
use tokio_postgres::Client;
use uuid::Uuid;

use super::super::database_step_fault_tests::warm_plaintext_proxy_pool;
use super::super::step_attempt_tests::long_wake_up;
use super::super::tests::DurableFixture;
use super::{
    begin_new_step_sql, InlineStepConfig, BEGIN_NEW_STEP_STATEMENT, BEGIN_NEW_STEP_TYPES,
    END_SUCCESS_STATEMENT, LOCK_RUN_CHECKOUT, LOCK_RUN_STATEMENT,
};
use crate::broker::claims::{
    claim_attempts, load_retention_classes_on, retention_leaf_name, ClaimAttemptsRequest,
    ClaimRouteInput, SkippedTaskNameIds,
};
use crate::broker::core_rows::{
    checkout_batch, query_leaf_on, query_unnamed_in, query_unnamed_on, roll_back, StatementLog,
};
use crate::broker::enqueue_task::{send_task_batch, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::pools::{
    session_core_pool_for_test_url, transaction_mode_core_pool_for_test_url,
};
use crate::broker::run_counters::counters_now_join;
use crate::broker::terminalization::{
    end_direct_step_task_in_tx, end_task_run_batch_in_tx, DirectStepTaskEnd, EndBatchOptions,
    EndBatchTime, EndTaskRunItem, EndTaskRunItemOutcome, RunKey,
};
use crate::durable::recorded_calls::TaskRunTarget;
use crate::durable::replay::compute_durable_input_digest;
use crate::durable::waits::{
    AfterOfMember, ChangeAnswer, ChangeOfMember, ChangeOfMemberRequest, OtherMembers,
    TaskFactOfMember, WaitAllAnswer, WaitAllMemberAnswer, WaitFirstAnswer, WaitMember,
    WaitMemberRequest, WaitUntil, WatchedFactRequest,
};
use crate::durable::{
    run_durable_wake_up, DatabaseStepConfig, DatabaseStepTarget, DurableBodyResult, DurableContext,
    DurableRunOptions, DurableStepOutcome, DurableTaskRequest, DurableTurnOutcome,
};
use crate::history::enqueue::{
    prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
};
use crate::history::identity::uuid7::uuid_time_birth_at;
use crate::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use crate::test_support::partitions::{covered_workflow_range, CoveredWorkflowRange};
use crate::test_support::queue_plans::{
    assert_no_whole_read_of_a_leaf_of_the_run, logged_texts_of, plan_in_a_core_session,
    relations_of,
};
use crate::test_support::LogCapture;
use crate::workflow_engine::change_waiters::confirm::{confirm_unchanged_targets_on, WaitedFact};
use crate::workflow_engine::change_waiters::{
    run_change_waiter_pass, ChangeMemberRefusal, SeenToken, TaskRunFact, TaskRunLocation,
    WatchedFact,
};
use crate::workflow_engine::expected_run::RefDefinition;
use crate::workflow_engine::graph_runtime::{mint_step_task_run_id, GraphTimerTarget};
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::workflow_engine::stored_run::{DurableStepKind, DurableStepMetadata};
use crate::workflow_engine::unbegun_wake_up::BegunWakeUp;
use perennial_core_db::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, StatementFailure,
    WorkDeadline,
};
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_db::db_test_support::reply_relay::{Passing, ReplyRelay};
use perennial_core_model::catalog::{AttemptEndedBy, RunEndKind, SeatEndCode};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::{
    BATCH_ITEM_MAXIMUM, FRONTIER_TARGETS_MAXIMUM, LOCK_NS_WORKFLOW_RUN,
};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::value_codec::NoValueCodec;

/// The leaves of one workflow run and its inline step task run.
#[derive(Debug, Clone)]
struct InlineRunLeaves {
    run: String,
    steps: String,
    outcomes: String,
    task_runs: String,
    ends: String,
    superseded: String,
    /// Guard proving the workflow range covers both workflow and task leaves.
    covered: CoveredWorkflowRange,
}

impl InlineRunLeaves {
    async fn resolve(
        pool: &CorePool,
        workflow_run_id: Uuid,
        task_run_id: Uuid,
        retention_class_id: i16,
    ) -> Self {
        let born_at = uuid_time_birth_at(workflow_run_id).expect("workflow run birth time");
        let covered = covered_workflow_range(pool, retention_class_id, born_at).await;
        let deadline = pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(pool, &LOCK_RUN_CHECKOUT, deadline)
            .await
            .expect("checkout connection");
        let classes = load_retention_classes_on(
            &mut conn,
            StatementLog::Off,
            &[retention_class_id],
            deadline,
        )
        .await
        .expect("load retention classes");
        let meta = *classes
            .get(&retention_class_id)
            .expect("registered retention class");
        let wf_leaf = |table: &str| {
            retention_leaf_name(table, workflow_run_id, retention_class_id, meta)
                .expect("workflow leaf")
        };
        let task_leaf = |table: &str| {
            retention_leaf_name(table, task_run_id, retention_class_id, meta).expect("task leaf")
        };
        Self {
            run: wf_leaf("perennial_workflow_runs"),
            steps: wf_leaf("perennial_workflow_run_steps"),
            outcomes: wf_leaf("perennial_workflow_run_step_outcomes"),
            task_runs: task_leaf("perennial_task_runs"),
            ends: task_leaf("perennial_task_run_ends"),
            superseded: task_leaf("perennial_task_run_superseded_attempts"),
            covered,
        }
    }
}

/// The parameters of the prototype folded autocommit inline end statement.
const FOLDED_END_TYPES: [ParameterType; 13] = [
    ParameterType::Uuid,        // $1 workflow_run_id
    ParameterType::Int2,        // $2 retention_class_id
    ParameterType::Int4,        // $3 worker_id
    ParameterType::Int8,        // $4 claim_generation
    ParameterType::Int4,        // $5 LOCK_NS_WORKFLOW_RUN
    ParameterType::Uuid,        // $6 task_run_id
    ParameterType::Timestamptz, // $7 claimed_at
    ParameterType::Timestamptz, // $8 began_at
    ParameterType::Int4,        // $9 task_name_id
    ParameterType::Int2,        // $10 attempt
    ParameterType::Int4,        // $11 step_seq
    ParameterType::Bytea,       // $12 stored result envelope
    ParameterType::Int4,        // $13 the rank of the next ended step
];

/// SQL template for the prototype folded autocommit inline end statement.
/// Canonical table names keep the static partition-seed scan readable;
/// [`prototype_folded_end_sql`] replaces them with resolved leaf names.
const FOLDED_END_TEMPLATE: &str = "\
    WITH iso AS MATERIALIZED ( \
        SELECT current_setting('transaction_isolation') = 'read committed' AS ok \
    ), run AS MATERIALIZED ( \
        SELECT r.state, greatest(r.next_ended_rank, $13) AS next_ended_rank \
        FROM iso \
        JOIN perennial.perennial_workflow_runs r \
          ON iso.ok \
         AND r.id = $1 AND r.retention_class_id = $2 \
         AND r.wake_up_state = 2 \
         AND r.wake_up_worker_id = $3 \
         AND r.wake_up_generation = $4 \
        FOR UPDATE OF r \
    ), locked AS MATERIALIZED ( \
        SELECT run.next_ended_rank, \
               pg_advisory_xact_lock($5, perennial.perennial_workflow_run_lock_key($1)) AS run_lock \
        FROM run \
    ), clocked AS MATERIALIZED ( \
        SELECT locked.next_ended_rank, \
               greatest(perennial.perennial_clock_timestamp(), greatest($8::timestamptz, $7::timestamptz)) AS ended_at, \
               greatest($8::timestamptz, $7::timestamptz) AS began_at, \
               pg_current_xact_id()::text::bigint AS xact_id \
        FROM locked \
    ), ended AS MATERIALIZED ( \
        INSERT INTO perennial.perennial_task_run_ends ( \
            task_run_id, xact_id, ended_at, claimed_at, began_at, \
            claim_generation, worker_id, error_code_id, exit_value, \
            task_name_id, final_attempt, claims, ended_how, exit_kind, \
            outcome, ended_by, retention_class_id, origin, \
            error_message, result, error_data \
        ) \
        SELECT \
            $6::uuid, clocked.xact_id, clocked.ended_at, $7::timestamptz, clocked.began_at, \
            $4::bigint, $3::integer, NULL, NULL, \
            $9::integer, $10::smallint, 1::smallint, 19::smallint, NULL, \
            1::smallint, 1::smallint, $2::smallint, 4::smallint, \
            NULL, NULL, NULL \
        FROM clocked \
        WHERE NOT EXISTS ( \
            SELECT 1 FROM perennial.perennial_task_run_superseded_attempts s \
            WHERE s.task_run_id = $6 AND s.retention_class_id = $2 AND s.attempt = $10 \
        ) \
        ON CONFLICT (task_run_id, retention_class_id) DO NOTHING \
        RETURNING task_run_id, xact_id, ended_at \
    ), feed AS ( \
        INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
        SELECT ended.xact_id, \
               nextval('perennial.perennial_feed_pending_seq'), \
               1::smallint, \
               perennial.perennial_feed_event( \
                   2::smallint, ended.task_run_id, $1, \
                   1::smallint, 1::smallint, 0::bigint, \
                   ended.ended_at, NULL::bytea, NULL::text \
               ) \
        FROM ended \
    ), step_outcome AS ( \
        INSERT INTO perennial.perennial_workflow_run_step_outcomes ( \
            workflow_run_id, recorded_at, signal_seq, step_seq, \
            error_code_id, outcome_kind, retention_class_id, envelope \
        ) \
        SELECT $1, ended.ended_at, NULL::bigint, $11, \
               NULL::integer, 1::smallint, $2, $12 \
        FROM ended \
        ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING \
    ), succeeded_step AS ( \
        UPDATE perennial.perennial_workflow_run_steps s \
        SET state = 4::smallint, \
            ended_at = ended.ended_at, \
            ended_rank = clocked.next_ended_rank, \
            inline_attempt_claimed_at = NULL, \
            inline_attempt_began_at = NULL, \
            inline_attempt_claim_generation = NULL \
        FROM ended \
        CROSS JOIN clocked \
        WHERE s.workflow_run_id = $1 AND s.step_seq = $11 AND s.retention_class_id = $2 \
          AND s.state = 3 \
    ) \
    SELECT \
        iso.ok AS read_committed, \
        (SELECT count(*) FROM clocked) = 1 AS claim_held, \
        ended.ended_at AS ended_at, \
        clocked.next_ended_rank AS ended_rank, \
        CASE WHEN ended.task_run_id IS NOT NULL \
             THEN perennial.perennial_owe_notice('task_done', ended.task_run_id::text) \
        END AS notice_owed \
    FROM iso \
    LEFT JOIN clocked ON true \
    LEFT JOIN ended ON true";

/// Substitutes the exact resolved leaves into [`FOLDED_END_TEMPLATE`].
fn prototype_folded_end_sql(leaves: &InlineRunLeaves) -> String {
    let _covered: CoveredWorkflowRange = leaves.covered;
    FOLDED_END_TEMPLATE
        .replace(
            "perennial.perennial_workflow_run_step_outcomes",
            &format!("perennial.{}", leaves.outcomes),
        )
        .replace(
            "perennial.perennial_workflow_run_steps",
            &format!("perennial.{}", leaves.steps),
        )
        .replace(
            "perennial.perennial_workflow_runs",
            &format!("perennial.{}", leaves.run),
        )
        .replace(
            "perennial.perennial_task_run_ends",
            &format!("perennial.{}", leaves.ends),
        )
        .replace(
            "perennial.perennial_task_run_superseded_attempts",
            &format!("perennial.{}", leaves.superseded),
        )
}

/// Decoded answer of [`prototype_folded_end_sql`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FoldedEndAnswer {
    read_committed: bool,
    claim_held: bool,
    ended_at: Option<DateTime<Utc>>,
    ended_rank: Option<i32>,
}

/// Parameters for one prototype folded end execution.
#[derive(Debug, Clone)]
struct FoldedEndCall {
    workflow_run_id: Uuid,
    retention_class_id: i16,
    worker_id: i32,
    claim_generation: i64,
    task_run_id: Uuid,
    claimed_at: DateTime<Utc>,
    began_at: DateTime<Utc>,
    task_name_id: i32,
    attempt: i16,
    step_seq: i32,
    envelope: Vec<u8>,
    next_ended_rank: i32,
}

/// Runs [`prototype_folded_end_sql`] in autocommit via `query_leaf_on`.
async fn run_folded_end_on(
    pool: &CorePool,
    leaves: &InlineRunLeaves,
    call: &FoldedEndCall,
    deadline: WorkDeadline,
) -> Result<FoldedEndAnswer, StatementFailure> {
    let mut conn = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| StatementFailure::NotSent {
            statement: END_SUCCESS_STATEMENT,
            cause: NotSentCause::Checkout(cause),
        })?;
    let sql = prototype_folded_end_sql(leaves);
    let rows = query_leaf_on(
        &mut conn,
        StatementLog::Off,
        END_SUCCESS_STATEMENT,
        &sql,
        &FOLDED_END_TYPES,
        &[
            &call.workflow_run_id,
            &call.retention_class_id,
            &call.worker_id,
            &call.claim_generation,
            &LOCK_NS_WORKFLOW_RUN,
            &call.task_run_id,
            &call.claimed_at,
            &call.began_at,
            &call.task_name_id,
            &call.attempt,
            &call.step_seq,
            &call.envelope,
            &call.next_ended_rank,
        ],
        deadline,
    )
    .await?;
    let row = rows.first().expect("folded end returns one row");
    Ok(FoldedEndAnswer {
        read_committed: row.get("read_committed"),
        claim_held: row.get("claim_held"),
        ended_at: row.get("ended_at"),
        ended_rank: row.get("ended_rank"),
    })
}

async fn read_inline_task_facts(client: &Client) -> (DateTime<Utc>, i32, i32) {
    let row = client
        .query_one(
            "SELECT perennial.perennial_clock_timestamp(), n.task_name_id, n.options_id \
             FROM perennial.perennial_task_names n WHERE n.name = 'work.inline'",
            &[],
        )
        .await
        .expect("read task facts");
    (row.get(0), row.get(1), row.get(2))
}

/// Begins a new inline step directly using the production begin statement and
/// returns the call facts needed to end it.
async fn begin_one_inline_step_in_db(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    step_seq: i32,
) -> (InlineRunLeaves, FoldedEndCall) {
    let task_run_id = mint_step_task_run_id(begun.workflow_run_id, begun.workflow_run_id, step_seq)
        .expect("mint step task run id");
    let leaves =
        InlineRunLeaves::resolve(&fx.pool, begun.workflow_run_id, task_run_id, fx.wf_rc_id).await;
    let (db_now, task_name_id, options_id) = read_inline_task_facts(fx.db.client()).await;
    let claimed_at = begun.began_at;
    let began_at = db_now.max(claimed_at);
    let sql = begin_new_step_sql(&leaves.task_runs, &leaves.steps, &leaves.run);
    let deadline = fx.pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(&fx.pool, &LOCK_RUN_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let meta = DurableStepMetadata::for_target("work.inline").encode();
    let input_digest =
        compute_durable_input_digest(DurableStepKind::InlineTask, "work.inline", b"{}");
    let rows = query_leaf_on(
        &mut conn,
        StatementLog::Off,
        BEGIN_NEW_STEP_STATEMENT,
        &sql,
        &BEGIN_NEW_STEP_TYPES,
        &[
            &begun.workflow_run_id,
            &fx.wf_rc_id,
            &began_at,
            &task_name_id,
            &options_id,
            &step_seq,
            &1_i16,
            &task_run_id,
            &b"{}".to_vec(),
            &None::<Uuid>,
            &None::<String>,
            &input_digest,
            &claimed_at,
            &begun.claim_generation,
            &1_i32,
            &meta,
            &None::<Vec<i32>>,
            &begun.wake_up_span_id,
        ],
        deadline,
    )
    .await
    .expect("begin inline step");
    assert!(!rows[0].get::<_, bool>("stop_accepted"));
    let call = FoldedEndCall {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: fx.wf_rc_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        task_run_id,
        claimed_at,
        began_at,
        task_name_id,
        attempt: 1,
        step_seq,
        envelope: b"\x00\"done\"".to_vec(),
        next_ended_rank: next_rank_of(fx.db.client(), begun.workflow_run_id).await,
    };
    (leaves, call)
}

/// The rank of the next ended step of `run`, which its wake-up keeps in memory.
async fn next_rank_of(client: &Client, run: Uuid) -> i32 {
    let counters_now = counters_now_join("r", "perennial_workflow_run_steps");
    client
        .query_one(
            &format!(
                "SELECT counters_now.next_ended_rank \
                 FROM perennial.perennial_workflow_runs r {counters_now} WHERE r.id = $1"
            ),
            &[&run],
        )
        .await
        .expect("read the next rank")
        .get(0)
}

/// Counts of every table row written by one inline step end, and the counters
/// of the run as a reader computes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct EndRowCounts {
    task_run_ends: i64,
    step_outcomes: i64,
    end_feed_events: i64,
    task_done_outbox: i64,
    step_state: i16,
    ended_rank: Option<i32>,
    open_steps: i32,
    next_ended_rank: i32,
}

async fn read_end_row_counts(
    client: &Client,
    workflow_run_id: Uuid,
    task_run_id: Uuid,
    step_seq: i32,
) -> EndRowCounts {
    let counters_now = counters_now_join("r", "perennial_workflow_run_steps");
    let row = client
        .query_one(
            &format!(
                "SELECT \
                 (SELECT count(*) FROM perennial.perennial_task_run_ends \
                  WHERE task_run_id = $2), \
                 (SELECT count(*) FROM perennial.perennial_workflow_run_step_outcomes \
                  WHERE workflow_run_id = $1 AND step_seq = $3), \
                 (SELECT count(*) FROM perennial.perennial_feed_pending \
                  WHERE substring(events FROM 1 FOR 2) = int2send(2::smallint) \
                    AND substring(events FROM 3 FOR 16) = uuid_send($2)), \
                 (SELECT count(*) FROM perennial.perennial_notice_outbox \
                  WHERE channel = 'task_done' AND payload = $2::text), \
                 s.state, s.ended_rank, counters_now.open_steps, counters_now.next_ended_rank \
             FROM perennial.perennial_workflow_runs r {counters_now} \
             JOIN perennial.perennial_workflow_run_steps s \
               ON s.workflow_run_id = r.id AND s.step_seq = $3 \
             WHERE r.id = $1"
            ),
            &[&workflow_run_id, &task_run_id, &step_seq],
        )
        .await
        .expect("read end row counts");
    EndRowCounts {
        task_run_ends: row.get(0),
        step_outcomes: row.get(1),
        end_feed_events: row.get(2),
        task_done_outbox: row.get(3),
        step_state: row.get(4),
        ended_rank: row.get(5),
        open_steps: row.get(6),
        next_ended_rank: row.get(7),
    }
}

// ---------------------------------------------------------------------------
// 1. Target exact-count tests (red before the cuts land)
// ---------------------------------------------------------------------------

mod target_counts {
    use super::*;

    const OWN_PROCESS: OwnProcess = OwnProcess::of_module(
        "durable::inline_step::cost_proof_tests::target_counts",
        "ip_",
    );

    #[derive(Debug, Clone)]
    struct StepMetrics {
        round_trips: u64,
        prepared: u64,
        logged_names: Vec<String>,
        sent_by_name: BTreeMap<&'static str, u64>,
    }

    async fn run_two_succeeding_steps(
        fx: &DurableFixture,
        pool: &Arc<CorePool>,
        capture: &LogCapture,
    ) -> (Uuid, Vec<StepMetrics>) {
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let in_body = Arc::clone(&recorded);
        let pool_in_body = Arc::clone(pool);
        let capture_in_body = capture.clone();

        let outcome = run_durable_wake_up(
            Arc::clone(pool),
            StatementLog::Info,
            &begun,
            &long_wake_up(fx),
            move |ctx| {
                Box::pin(async move {
                    for _step in 0..2 {
                        let sent_before = pool_in_body.statements_sent();
                        let prep_before = pool_in_body.leaf_statements_prepared();
                        let names_before = pool_in_body.sent_by_name().so_far();
                        let events_before = capture_in_body.events().len();
                        let step = ctx
                            .inline_step(
                                "work.inline",
                                b"{}".to_vec(),
                                InlineStepConfig::default(),
                                &[],
                                |_input| async move { Ok(b"\"done\"".to_vec()) },
                            )
                            .await?;
                        assert!(matches!(step, DurableStepOutcome::Succeeded(_)));
                        let logged_names = capture_in_body
                            .events()
                            .into_iter()
                            .skip(events_before)
                            .filter(|event| event.target == "perennial.sql")
                            .filter_map(|event| event.field("statement").map(str::to_owned))
                            .collect();
                        in_body.lock().expect("metrics").push(StepMetrics {
                            round_trips: pool_in_body.statements_sent() - sent_before,
                            prepared: pool_in_body.leaf_statements_prepared() - prep_before,
                            logged_names,
                            sent_by_name: pool_in_body.sent_by_name().since(&names_before),
                        });
                    }
                    Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
                })
            },
        )
        .await
        .expect("wake-up completes")
        .outcome;
        assert!(
            matches!(outcome, DurableTurnOutcome::Completed { .. }),
            "run_one_inline_step_with_metrics expected Completed, got {outcome:?}"
        );
        let metrics = recorded.lock().expect("metrics").clone();
        (run, metrics)
    }

    async fn distinct_feed_xact_ids_of_step(client: &Client, run: Uuid, step_seq: i32) -> i64 {
        let task_run_id = mint_step_task_run_id(run, run, step_seq).expect("mint step task run id");
        client
            .query_one(
                "SELECT count(DISTINCT xact_id) FROM perennial.perennial_feed_pending \
                 WHERE substring(events FROM 3 FOR 16) = uuid_send($1)",
                &[&task_run_id],
            )
            .await
            .expect("count distinct xact_ids")
            .get(0)
    }

    #[test]
    fn target_counts_run_in_a_process_of_their_own() {
        OWN_PROCESS.run_module();
    }

    /// Target through a transaction pooler: 5 round trips, 5 statements (begin
    /// transaction of 4 plus 1 autocommit end statement), 2 write commits, and
    /// 0 prepares.
    #[tokio::test]
    async fn succeeding_step_through_transaction_pooler_takes_five_round_trips_and_two_commits() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let fx = DurableFixture::new().await;
        let pooled = Arc::new(transaction_mode_core_pool_for_test_url(fx.db.url(), 4));
        let capture = LogCapture::new();
        let _installed = capture.set_default();

        let (run, steps) = run_two_succeeding_steps(&fx, &pooled, &capture).await;
        let second = &steps[1];
        let commits = distinct_feed_xact_ids_of_step(fx.db.client(), run, 2).await;

        assert_eq!(commits, 2, "begin and end stay 2 write commits");
        assert_eq!(second.prepared, 0, "transaction pooler prepares nothing");
        assert_eq!(
            second.round_trips, 5,
            "target is 5 round trips through a transaction pooler (4 begin + 1 autocommit end), \
             got {}: {:?}",
            second.round_trips, second.sent_by_name
        );
        assert_eq!(
            second.logged_names,
            [
                LOCK_RUN_STATEMENT,
                BEGIN_NEW_STEP_STATEMENT,
                END_SUCCESS_STATEMENT,
            ],
            "end folds its lock into one autocommit statement"
        );
        pooled.close();
    }

    /// Target on a direct connection: 4 round trips (BEGIN + lock pipelined as
    /// 1, begin write, COMMIT, autocommit end), 5 statements, 2 write commits,
    /// and 0 prepares after warmup.
    #[tokio::test]
    async fn succeeding_step_on_direct_connection_takes_four_round_trips_and_two_commits() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let fx = DurableFixture::new().await;
        let direct = Arc::new(session_core_pool_for_test_url(fx.db.url(), 1));
        let capture = LogCapture::new();
        let _installed = capture.set_default();

        let (run, steps) = run_two_succeeding_steps(&fx, &direct, &capture).await;
        let second = &steps[1];
        let commits = distinct_feed_xact_ids_of_step(fx.db.client(), run, 2).await;

        assert_eq!(commits, 2, "begin and end stay 2 write commits");
        assert_eq!(
            second.prepared, 0,
            "warm direct connection prepares nothing"
        );
        assert_eq!(
            second.round_trips, 4,
            "target is 4 round trips on a direct connection (3 begin + 1 autocommit end), \
             got {}: {:?}",
            second.round_trips, second.sent_by_name
        );
        assert_eq!(
            second.logged_names,
            [
                LOCK_RUN_STATEMENT,
                BEGIN_NEW_STEP_STATEMENT,
                END_SUCCESS_STATEMENT,
            ],
            "end folds its lock into one autocommit statement"
        );
        direct.close();
    }

    /// Target SQL shape: the inline end does not call `perennial_end_task_run_batch`,
    /// and both begin and end insert directly into their task-family leaf tables
    /// instead of the partitioned parents.
    #[tokio::test]
    async fn succeeding_step_writes_leaves_directly_and_skips_end_batch_function() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let fx = DurableFixture::new().await;
        let capture = LogCapture::new();
        let _installed = capture.set_default();

        let (run, _steps) = run_two_succeeding_steps(&fx, &fx.pool, &capture).await;
        let task_run_id = mint_step_task_run_id(run, run, 2).expect("mint step 2 task run id");
        let leaves = InlineRunLeaves::resolve(&fx.pool, run, task_run_id, fx.wf_rc_id).await;
        let texts = logged_texts_of(&capture, &[BEGIN_NEW_STEP_STATEMENT, END_SUCCESS_STATEMENT]);
        let client = fx.db.connect().await;

        let begin_sql = texts
            .iter()
            .find(|(name, _)| name == BEGIN_NEW_STEP_STATEMENT)
            .map(|(_, sql)| sql.as_str())
            .expect("begin SQL logged");
        let end_sql = texts
            .iter()
            .find(|(name, _)| name == END_SUCCESS_STATEMENT)
            .map(|(_, sql)| sql.as_str())
            .expect("end SQL logged");

        assert!(
            !end_sql.contains("perennial_end_task_run_batch"),
            "inline end still calls perennial_end_task_run_batch: {end_sql}"
        );
        let begin_plan = plan_in_a_core_session(&client, begin_sql).await;
        let begin_rels = relations_of(&begin_plan);
        assert!(
            begin_rels.contains(&leaves.task_runs.as_str())
                && !begin_rels.contains(&"perennial_task_runs"),
            "begin must insert into task_runs leaf {}, not parent: {begin_rels:?}",
            leaves.task_runs
        );
        let end_plan = plan_in_a_core_session(&client, end_sql).await;
        let end_rels = relations_of(&end_plan);
        assert!(
            end_rels.contains(&leaves.ends.as_str())
                && !end_rels.contains(&"perennial_task_run_ends"),
            "end must insert into ends leaf {}, not parent: {end_rels:?}",
            leaves.ends
        );
        assert_no_whole_read_of_a_leaf_of_the_run(&client, run, &texts).await;
    }

    /// Target plan-cache memory on one kept connection after succeeding inline
    /// steps: zero `CachedPlan` contexts from `perennial_end_task_run_batch`
    /// (`pg_backend_memory_contexts`), and prints exact kept/used bytes so
    /// before and after cuts compare directly.
    #[tokio::test]
    async fn succeeding_step_connection_plan_cache_excludes_end_batch_function() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let fx = DurableFixture::new().await;
        let direct = Arc::new(session_core_pool_for_test_url(fx.db.url(), 1));
        let capture = LogCapture::new();
        let _installed = capture.set_default();

        let (_run, _steps) = run_two_succeeding_steps(&fx, &direct, &capture).await;
        let deadline = direct.worker_parent_work_deadline();
        let mut conn = checkout_batch(&direct, &LOCK_RUN_CHECKOUT, deadline)
            .await
            .expect("checkout same kept connection");
        let end_fn_pattern = "%perennial_end_task_run_batch%";
        let end_cte_pattern = "WITH inp AS (%";
        let rows = query_unnamed_on(
            &mut conn,
            StatementLog::Off,
            "inline_plan_cache_probe",
            "SELECT count(*)::bigint AS contexts, \
                    coalesce(sum(total_bytes), 0)::bigint AS kept_bytes, \
                    coalesce(sum(used_bytes), 0)::bigint AS used_bytes, \
                    count(*) FILTER ( \
                        WHERE ident LIKE $1 OR ident LIKE $2 \
                    )::bigint AS end_batch_contexts, \
                    coalesce(sum(total_bytes) FILTER ( \
                        WHERE ident LIKE $1 OR ident LIKE $2 \
                    ), 0)::bigint AS end_batch_bytes \
             FROM pg_backend_memory_contexts \
             WHERE name IN ('CachedPlan', 'CachedPlanSource', 'CachedPlanQuery')",
            &[ParameterType::Text, ParameterType::Text],
            &[&end_fn_pattern, &end_cte_pattern],
            deadline,
        )
        .await
        .expect("query pg_backend_memory_contexts");
        let row = &rows[0];
        let contexts: i64 = row.get("contexts");
        let kept_bytes: i64 = row.get("kept_bytes");
        let used_bytes: i64 = row.get("used_bytes");
        let end_batch_contexts: i64 = row.get("end_batch_contexts");
        let end_batch_bytes: i64 = row.get("end_batch_bytes");
        eprintln!(
            "PLAN_CACHE_INLINE: contexts={contexts} kept_kb={} used_kb={} \
             end_batch_contexts={end_batch_contexts} end_batch_kb={}",
            kept_bytes / 1024,
            used_bytes / 1024,
            end_batch_bytes / 1024
        );
        drop(conn);
        direct.close();
        assert_eq!(
            end_batch_contexts,
            0,
            "kept connection still caches {end_batch_contexts} end-batch plan contexts \
             ({} kB of {} kB total across {contexts} contexts)",
            end_batch_bytes / 1024,
            kept_bytes / 1024
        );
    }
}

// ---------------------------------------------------------------------------
// 2. Proof 1: the look for a waiter
// ---------------------------------------------------------------------------

mod proof_1_waiter_look {
    use super::*;

    const OWNER: &str = "dur.owner";
    const WAITER: &str = "dur.waiter";
    const MANY: usize = FRONTIER_TARGETS_MAXIMUM + 1;

    async fn waiter_harness() -> GraphTestHarness {
        let owner = WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph(OWNER)
        };
        let waiter = WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph(WAITER)
        };
        let mut cfg = HarnessConfig::default()
            .with_database_step_task("t.db")
            .with_workflow(owner)
            .with_workflow(waiter)
            .observing_all_definitions();
        for wf in &mut cfg.workflows {
            if wf.name == WAITER {
                wf.observed_definitions.push(
                    perennial_core_model::core::declarations::WaitTarget::Task("t.db".to_owned()),
                );
            }
        }
        GraphTestHarness::new(cfg).await
    }

    fn end_member_of(loc: TaskRunLocation) -> WaitMemberRequest {
        WaitMemberRequest::Change(ChangeOfMemberRequest::Observe {
            watched: WatchedFactRequest::TaskRun {
                run: TaskRunTarget::Known(loc),
                expected: RefDefinition::NotKnown,
                fact: TaskFactOfMember::End,
            },
            after: AfterOfMember::Seen(SeenToken::NotSeenYet),
        })
    }

    fn until_hour() -> WaitUntil {
        WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(3600)))
    }

    async fn waiter_rows_for_target(client: &Client, target_id: Uuid) -> i64 {
        client
            .query_one(
                "SELECT count(*) FROM perennial.perennial_run_change_waiters WHERE target_id = $1",
                &[&target_id],
            )
            .await
            .expect("count waiter rows")
            .get(0)
    }

    async fn run_waiter_turn<F>(h: &GraphTestHarness, body: F) -> DurableTurnOutcome
    where
        F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
    {
        let begun = h.begin_next_wake_up_of(WAITER).await;
        let options = DurableRunOptions::for_test_url(h.db.url());
        Box::pin(run_durable_wake_up(
            Arc::clone(&h.pool),
            StatementLog::Off,
            &begun,
            &options,
            body,
        ))
        .await
        .expect("waiter turn runs")
        .outcome
    }

    async fn start_open_inline_step(
        h: &GraphTestHarness,
    ) -> (
        TaskRunLocation,
        oneshot::Sender<()>,
        tokio::task::JoinHandle<DurableTurnOutcome>,
    ) {
        let owner_run = h.start_graph(OWNER, 1, b"{}").await;
        let begun = h.begin_next_wake_up_of(OWNER).await;
        let (entered_tx, entered_rx) = oneshot::channel::<()>();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let pool = Arc::clone(&h.pool);
        let options = DurableRunOptions::for_test_url(h.db.url());
        let handle = tokio::spawn(async move {
            let mut entered = Some(entered_tx);
            let mut release = Some(release_rx);
            run_durable_wake_up(pool, StatementLog::Off, &begun, &options, move |ctx| {
                Box::pin(async move {
                    let _step = ctx
                        .inline_step(
                            "t.echo",
                            b"\"in\"".to_vec(),
                            InlineStepConfig::default(),
                            &[],
                            move |input| {
                                let entered = entered.take();
                                let release = release.take();
                                async move {
                                    if let Some(tx) = entered {
                                        let _sent = tx.send(());
                                    }
                                    if let Some(rx) = release {
                                        let _released = rx.await;
                                    }
                                    Ok(input)
                                }
                            },
                        )
                        .await?;
                    Ok(DurableBodyResult::Completed(b"null".to_vec()))
                })
            })
            .await
            .expect("owner turn ends")
            .outcome
        });
        entered_rx.await.expect("inline step body started");
        let row =
            h.db.client()
                .query_one(
                    "SELECT id, retention_class_id FROM perennial.perennial_task_runs \
                 WHERE workflow_run_id = $1 AND invocation = 2",
                    &[&owner_run],
                )
                .await
                .expect("open inline step task run row");
        let loc = TaskRunLocation {
            task_run_id: row.get(0),
            retention_class_id: row.get(1),
        };
        (loc, release_tx, handle)
    }

    async fn send_queued_tasks(h: &GraphTestHarness, count: usize) -> Vec<TaskRunLocation> {
        let item = TaskSendItem::new("t.echo", h.task_class_id, b"\"x\"".to_vec());
        let mut sent = Vec::with_capacity(count);
        while sent.len() < count {
            let size = (count - sent.len()).min(BATCH_ITEM_MAXIMUM);
            let batch = TaskSendBatch::new(vec![item.clone(); size]);
            let prepared =
                prepare_task_send_batch(&batch, &PrepareSendConfig::default()).expect("prepared");
            let answer = send_task_batch(
                &h.pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
            .expect("sent");
            for outcome in answer.items {
                match outcome {
                    SendItemOutcome::Sent { task_run_id, .. } => sent.push(TaskRunLocation {
                        task_run_id,
                        retention_class_id: h.task_class_id,
                    }),
                    SendItemOutcome::Replayed { .. } => panic!("unkeyed send must be fresh"),
                }
            }
        }
        sent
    }

    async fn complete_queued_tasks_and_deliver(h: &GraphTestHarness, count: usize) {
        for _ in 0..count {
            let running = h.claim_and_begin_one_task().await.expect("due task");
            let result = TaskHandlerOutcome::ok_json(&serde_json::json!("ok"));
            h.finish_running_attempt(&running, result, None).await;
        }
        loop {
            let pass = run_change_waiter_pass(&h.pool, StatementLog::Off)
                .await
                .expect("change waiter pass");
            if pass.waiters_woken == 0 {
                return;
            }
        }
    }

    async fn run_wait_all_turn(
        h: &GraphTestHarness,
        members: &[WaitMemberRequest],
        seen: &Arc<Mutex<Option<WaitAllAnswer>>>,
    ) -> DurableTurnOutcome {
        let members = members.to_vec();
        let seen = Arc::clone(seen);
        run_waiter_turn(h, move |ctx| {
            Box::pin(async move {
                let answer = ctx.wait_all_at_target(&members, &[], until_hour()).await?;
                *seen.lock().expect("seen") = Some(answer);
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        })
        .await
    }

    async fn assert_inline_targets_never_confirmed(
        h: &GraphTestHarness,
        waiter_run: Uuid,
        locs: [TaskRunLocation; 2],
    ) {
        let deadline = h.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&h.pool, &LOCK_RUN_CHECKOUT, deadline)
            .await
            .expect("checkout");
        let facts = locs.map(|run| WaitedFact {
            watched: WatchedFact::TaskRun {
                run,
                fact: TaskRunFact::End,
            },
            token: SeenToken::NotSeenYet,
        });
        let confirmed = confirm_unchanged_targets_on(
            &mut conn,
            StatementLog::Off,
            waiter_run,
            &facts,
            deadline,
        )
        .await
        .expect("confirm runs");
        assert!(
            confirmed.is_empty(),
            "inline steps must never be confirmed unchanged: {confirmed:?}"
        );
    }

    async fn wait_first_alone_on(h: &GraphTestHarness, loc: TaskRunLocation) -> WaitFirstAnswer {
        let _waiter = h.start_graph(WAITER, 1, b"{}").await;
        let member = WaitMember::Change(ChangeOfMember::Observe {
            watched: WatchedFact::TaskRun {
                run: loc,
                fact: TaskRunFact::End,
            },
            after: SeenToken::NotSeenYet,
        });
        let seen = Arc::new(Mutex::new(None));
        let in_body = Arc::clone(&seen);
        let outcome = run_waiter_turn(h, move |ctx| {
            Box::pin(async move {
                let answer = ctx.wait_first(&[member], until_hour()).await?;
                *in_body.lock().expect("seen") = Some(answer);
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        })
        .await;
        assert!(
            matches!(outcome, DurableTurnOutcome::Completed { .. }),
            "wait_first_alone_on expected Completed, got {outcome:?}"
        );
        let taken = seen.lock().expect("seen").take();
        taken.expect("wait answered")
    }

    /// Proof 1(a) alone: waiting on an inline step task run while it is open
    /// and after it has ended both answer `WaitTargetRunsInsideWakeUp` with
    /// zero waiter rows left behind.
    #[tokio::test]
    async fn change_wait_alone_on_open_and_ended_inline_step_is_refused() {
        let h = waiter_harness().await;
        let (loc, release, owner_handle) = start_open_inline_step(&h).await;

        let open_answer = wait_first_alone_on(&h, loc).await;
        assert!(
            matches!(
                open_answer,
                WaitFirstAnswer::Changed {
                    answer: ChangeAnswer::Refused(ChangeMemberRefusal::WaitTargetRunsInsideWakeUp),
                    ..
                }
            ),
            "open inline step must be refused: {open_answer:?}"
        );
        assert_eq!(
            waiter_rows_for_target(h.db.client(), loc.task_run_id).await,
            0
        );

        release.send(()).expect("release inline step");
        let owner_end = owner_handle.await.expect("owner task joins");
        assert!(matches!(owner_end, DurableTurnOutcome::Completed { .. }));

        let ended_answer = wait_first_alone_on(&h, loc).await;
        assert!(
            matches!(
                ended_answer,
                WaitFirstAnswer::Changed {
                    answer: ChangeAnswer::Refused(ChangeMemberRefusal::WaitTargetRunsInsideWakeUp),
                    ..
                }
            ),
            "ended inline step must be refused: {ended_answer:?}"
        );
        assert_eq!(
            waiter_rows_for_target(h.db.client(), loc.task_run_id).await,
            0
        );
    }

    async fn count_wait_answers(client: &Client, waiter_run: Uuid) -> i64 {
        client
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_wait_answers \
                 WHERE workflow_run_id = $1",
                &[&waiter_run],
            )
            .await
            .expect("count wait answers")
            .get(0)
    }

    async fn count_change_inbox_items(client: &Client, waiter_run: Uuid) -> i64 {
        client
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_inbox \
                 WHERE workflow_run_id = $1 AND kind = 5",
                &[&waiter_run],
            )
            .await
            .expect("count change inbox items")
            .get(0)
    }

    /// Proof 1(a)+(b) wait_all on many runs: a wait on >FRONTIER_TARGETS_MAXIMUM
    /// targets writes temporary waiter rows first, never confirms an inline step
    /// via `confirm_unchanged_targets_on`, records `WaitTargetRunsInsideWakeUp`
    /// for both open and ended inline steps on the immediate follow-up turn
    /// (before the waiter sleeps, so no inline end notice is ever needed), and
    /// deletes both temporary waiter rows when the wait completes.
    #[tokio::test]
    async fn change_wait_all_on_many_runs_refuses_inline_steps_and_deletes_waiter_rows() {
        let h = waiter_harness().await;
        let (ended_loc, release_ended, ended_handle) = start_open_inline_step(&h).await;
        release_ended.send(()).expect("finish first inline step");
        assert!(matches!(
            ended_handle.await.expect("first owner joins"),
            DurableTurnOutcome::Completed { .. }
        ));
        let (open_loc, release_open, open_handle) = start_open_inline_step(&h).await;
        let queued = send_queued_tasks(&h, MANY).await;
        let mut members: Vec<WaitMemberRequest> =
            queued.iter().copied().map(end_member_of).collect();
        members.extend([end_member_of(open_loc), end_member_of(ended_loc)]);
        let (open_index, ended_index) = (members.len() - 2, members.len() - 1);

        let waiter_run = h.start_graph(WAITER, 1, b"{}").await;
        let seen = Arc::new(Mutex::new(None));
        assert!(matches!(
            run_wait_all_turn(&h, &members, &seen).await,
            DurableTurnOutcome::Suspend { .. }
        ));
        assert_eq!(
            waiter_rows_for_target(h.db.client(), open_loc.task_run_id).await,
            1
        );
        assert_eq!(
            waiter_rows_for_target(h.db.client(), ended_loc.task_run_id).await,
            1
        );
        assert_inline_targets_never_confirmed(&h, waiter_run, [open_loc, ended_loc]).await;

        assert!(matches!(
            run_wait_all_turn(&h, &members, &seen).await,
            DurableTurnOutcome::Suspend { .. }
        ));
        assert_eq!(count_change_inbox_items(h.db.client(), waiter_run).await, 0);
        assert_eq!(count_wait_answers(h.db.client(), waiter_run).await, 2);

        release_open.send(()).expect("release open inline step");
        assert!(matches!(
            open_handle.await.expect("open owner joins"),
            DurableTurnOutcome::Completed { .. }
        ));
        complete_queued_tasks_and_deliver(&h, MANY).await;
        while !matches!(
            run_wait_all_turn(&h, &members, &seen).await,
            DurableTurnOutcome::Completed { .. }
        ) {}
        assert_eq!(
            waiter_rows_for_target(h.db.client(), open_loc.task_run_id).await,
            0
        );
        assert_eq!(
            waiter_rows_for_target(h.db.client(), ended_loc.task_run_id).await,
            0
        );
        let WaitAllAnswer::AllEnded { members: answers } = seen
            .lock()
            .expect("seen")
            .take()
            .expect("wait_all answered")
        else {
            panic!("wait_all must complete with AllEnded");
        };
        let refused = WaitAllMemberAnswer::Change(ChangeAnswer::Refused(
            ChangeMemberRefusal::WaitTargetRunsInsideWakeUp,
        ));
        assert_eq!(answers[open_index], refused);
        assert_eq!(answers[ended_index], refused);
    }

    /// Proof 1(b) wait_first on many runs: when an open inline step is among
    /// many targets, `wait_first` refuses with `WaitTargetRunsInsideWakeUp` and
    /// leaves zero waiter rows behind.
    #[tokio::test]
    async fn change_wait_first_on_many_runs_refuses_open_inline_step_and_cleans_waiter_rows() {
        let h = waiter_harness().await;
        let (open_loc, release_open, open_handle) = start_open_inline_step(&h).await;
        let queued = send_queued_tasks(&h, MANY).await;
        let mut members = Vec::with_capacity(MANY + 1);
        members.push(end_member_of(open_loc));
        members.extend(queued.into_iter().map(end_member_of));

        let _waiter_run = h.start_graph(WAITER, 1, b"{}").await;
        let seen = Arc::new(Mutex::new(None));

        let run_once = |members: Vec<WaitMemberRequest>,
                        seen: Arc<Mutex<Option<WaitFirstAnswer>>>| {
            run_waiter_turn(&h, move |ctx| {
                Box::pin(async move {
                    let answer = ctx
                        .wait_first_at_target(&members, until_hour(), OtherMembers::LetRun)
                        .await?;
                    *seen.lock().expect("seen") = Some(answer);
                    Ok(DurableBodyResult::Completed(b"null".to_vec()))
                })
            })
        };
        assert!(matches!(
            run_once(members.clone(), Arc::clone(&seen)).await,
            DurableTurnOutcome::Suspend { .. }
        ));
        assert_eq!(
            waiter_rows_for_target(h.db.client(), open_loc.task_run_id).await,
            1
        );

        assert!(matches!(
            run_once(members, Arc::clone(&seen)).await,
            DurableTurnOutcome::Completed { .. }
        ));
        assert!(matches!(
            seen.lock().expect("seen").take(),
            Some(WaitFirstAnswer::Changed {
                member: 0,
                answer: ChangeAnswer::Refused(ChangeMemberRefusal::WaitTargetRunsInsideWakeUp),
                ..
            })
        ));
        assert_eq!(
            waiter_rows_for_target(h.db.client(), open_loc.task_run_id).await,
            0
        );

        release_open.send(()).expect("release open inline step");
        assert!(matches!(
            open_handle.await.expect("open owner joins"),
            DurableTurnOutcome::Completed { .. }
        ));
    }

    async fn run_one_database_step(h: &GraphTestHarness) -> TaskRunLocation {
        let owner_run = h.start_graph(OWNER, 1, b"{}").await;
        let begun = h.begin_next_wake_up_of(OWNER).await;
        let target = DatabaseStepTarget {
            pool: Arc::clone(&h.pool),
            app_database: AppDatabaseName::parse("main_db").expect("app database name"),
            ids: perennial_core_model::core::fault_seam::IdClock::Wall,
        };
        let options = DurableRunOptions::for_test_url(h.db.url());
        let ended = run_durable_wake_up(
            Arc::clone(&h.pool),
            StatementLog::Off,
            &begun,
            &options,
            move |ctx| {
                Box::pin(async move {
                    let _step = ctx
                        .database_step(
                            &target,
                            "t.db",
                            b"{}".to_vec(),
                            DatabaseStepConfig::default(),
                            &[],
                            |_tx| Box::pin(async { Ok(b"\"done\"".to_vec()) }),
                        )
                        .await?;
                    Ok(DurableBodyResult::Completed(b"null".to_vec()))
                })
            },
        )
        .await
        .expect("database step owner completes")
        .outcome;
        assert!(matches!(ended, DurableTurnOutcome::Completed { .. }));
        let row =
            h.db.client()
                .query_one(
                    "SELECT id, retention_class_id FROM perennial.perennial_task_runs \
                 WHERE workflow_run_id = $1 AND invocation = 3",
                    &[&owner_run],
                )
                .await
                .expect("database step task run row");
        TaskRunLocation {
            task_run_id: row.get(0),
            retention_class_id: row.get(1),
        }
    }

    /// Proof 1(a)+(b) database step (`invocation = 3`): waiting on a database
    /// step task run alone or in wait-on-many is refused with
    /// `WaitTargetRunsInsideWakeUp` and leaves zero waiter rows behind.
    #[tokio::test]
    async fn change_wait_on_database_step_alone_and_in_many_is_refused() {
        let h = waiter_harness().await;
        let db_loc = run_one_database_step(&h).await;

        let alone = wait_first_alone_on(&h, db_loc).await;
        assert!(
            matches!(
                alone,
                WaitFirstAnswer::Changed {
                    answer: ChangeAnswer::Refused(ChangeMemberRefusal::WaitTargetRunsInsideWakeUp),
                    ..
                }
            ),
            "database step alone must be refused: {alone:?}"
        );
        assert_eq!(
            waiter_rows_for_target(h.db.client(), db_loc.task_run_id).await,
            0
        );

        let queued = send_queued_tasks(&h, MANY).await;
        let mut members = Vec::with_capacity(MANY + 1);
        members.push(end_member_of(db_loc));
        members.extend(queued.into_iter().map(end_member_of));
        let _waiter_run = h.start_graph(WAITER, 1, b"{}").await;
        let seen = Arc::new(Mutex::new(None));

        let run_once = |members: Vec<WaitMemberRequest>,
                        seen: Arc<Mutex<Option<WaitFirstAnswer>>>| {
            run_waiter_turn(&h, move |ctx| {
                Box::pin(async move {
                    let answer = ctx
                        .wait_first_at_target(&members, until_hour(), OtherMembers::LetRun)
                        .await?;
                    *seen.lock().expect("seen") = Some(answer);
                    Ok(DurableBodyResult::Completed(b"null".to_vec()))
                })
            })
        };
        assert!(matches!(
            run_once(members.clone(), Arc::clone(&seen)).await,
            DurableTurnOutcome::Suspend { .. }
        ));
        assert_eq!(
            waiter_rows_for_target(h.db.client(), db_loc.task_run_id).await,
            1
        );

        assert!(matches!(
            run_once(members, Arc::clone(&seen)).await,
            DurableTurnOutcome::Completed { .. }
        ));
        assert!(matches!(
            seen.lock().expect("seen").take(),
            Some(WaitFirstAnswer::Changed {
                member: 0,
                answer: ChangeAnswer::Refused(ChangeMemberRefusal::WaitTargetRunsInsideWakeUp),
                ..
            })
        ));
        assert_eq!(
            waiter_rows_for_target(h.db.client(), db_loc.task_run_id).await,
            0
        );
    }
}

// ---------------------------------------------------------------------------
// 3. Proof 2: lock order and snapshot safety of the folded end statement
// ---------------------------------------------------------------------------

mod proof_2_lock_order {
    use super::*;

    const WAIT_BOUND: Duration = Duration::from_secs(10);
    const POLL_EVERY: Duration = Duration::from_millis(10);

    async fn wait_for_advisory_lock_wait(observer: &Client) {
        let started = Instant::now();
        loop {
            let waits: i64 = observer
                .query_one(
                    "SELECT count(*) FROM pg_locks \
                     WHERE locktype = 'advisory' AND NOT granted \
                       AND database = \
                           (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())",
                    &[],
                )
                .await
                .expect("read pg_locks")
                .get(0);
            if waits > 0 {
                return;
            }
            assert!(
                started.elapsed() < WAIT_BOUND,
                "no session waited on the run advisory lock"
            );
            tokio::time::sleep(POLL_EVERY).await;
        }
    }

    async fn wait_for_row_lock_wait_on(observer: &Client, holder_pid: i32) {
        let started = Instant::now();
        loop {
            let waits: i64 = observer
                .query_one(
                    "SELECT count(*) FROM pg_locks w \
                     JOIN pg_locks h \
                       ON h.locktype = 'transactionid' \
                      AND h.transactionid = w.transactionid \
                      AND h.granted \
                      AND h.pid = $1 \
                     WHERE w.locktype = 'transactionid' AND NOT w.granted",
                    &[&holder_pid],
                )
                .await
                .expect("read pg_locks")
                .get(0);
            if waits > 0 {
                return;
            }
            assert!(
                started.elapsed() < WAIT_BOUND,
                "no session waited on the row lock held by backend {holder_pid}"
            );
            tokio::time::sleep(POLL_EVERY).await;
        }
    }

    async fn start_queued_step_and_claim_it(
        fx: &DurableFixture,
        begun: &BegunWakeUp,
    ) -> (Uuid, i64, i16, i16) {
        let outcome = run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            begun,
            &long_wake_up(fx),
            |ctx| {
                Box::pin(async move {
                    let _handle = ctx
                        .start_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                        .await?;
                    Ok(DurableBodyResult::Yield)
                })
            },
        )
        .await
        .expect("start queued step")
        .outcome;
        assert!(matches!(outcome, DurableTurnOutcome::Yield { .. }));

        let claimed = claim_attempts(
            &fx.pool,
            StatementLog::Off,
            &ClaimAttemptsRequest {
                worker_id: fx.ids.worker_id,
                routes: vec![ClaimRouteInput {
                    route_id: fx.task_route_id,
                    queue_id: fx.queue_id,
                    queue_priority: 50,
                    execution_mode: ExecutionMode::Isolated,
                }],
                limit: ClaimLimit::from_constant(1),
                lease: Duration::from_secs(30),
                skipped_task_name_ids: SkippedTaskNameIds::none(),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .expect("claim queued step");
        let item = claimed.claimed.into_iter().next().expect("claimed attempt");
        let _updated = fx
            .db
            .client()
            .execute(
                "UPDATE perennial.perennial_attempt_queue \
                 SET state = 3, begun_at = greatest(perennial.perennial_now(), claimed_at) \
                 WHERE task_run_id = $1",
                &[&item.task_run_id],
            )
            .await
            .expect("begin queued attempt");
        (
            item.task_run_id,
            item.claim_generation,
            item.attempt,
            item.retention_class_id,
        )
    }

    async fn finish_run_in_next_wake_up(fx: &DurableFixture, run: Uuid) {
        let _released = fx
            .db
            .client()
            .execute(
                "UPDATE perennial.perennial_workflow_runs \
                 SET wake_up_state = 1, wake_up_worker_id = NULL, \
                     wake_up_began_at = NULL, wake_up_span_id = NULL \
                 WHERE id = $1",
                &[&run],
            )
            .await
            .expect("reset run wake_up_state");
        let _rearmed = fx
            .db
            .client()
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
                 SET state = 1, worker_id = NULL, claimed_at = NULL, \
                     claim_generation = NULL, queue_stripe = NULL, cluster_stripe = NULL \
                 WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("rearm wake-up");
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let final_turn = run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &begun,
            &long_wake_up(fx),
            |ctx| {
                Box::pin(async move {
                    let h1 = ctx
                        .start_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                        .await?;
                    let _r1 = ctx.await_step(h1)?;
                    let _r2 = ctx
                        .inline_step(
                            "work.inline",
                            b"{}".to_vec(),
                            InlineStepConfig::default(),
                            &[],
                            |_i| async { panic!("step 2 must replay, not rerun") },
                        )
                        .await?;
                    Ok(DurableBodyResult::Completed(b"\"all\"".to_vec()))
                })
            },
        )
        .await
        .expect("wake-up 3 completes")
        .outcome;
        assert!(
            matches!(final_turn, DurableTurnOutcome::Completed { .. }),
            "wake-up 3 expected Completed, got {final_turn:?}"
        );
    }

    async fn assert_final_ranks_and_counters(
        client: &Client,
        run: Uuid,
        expected_ranks: &[(i32, Option<i32>)],
        expected_counters: (i32, i32),
    ) {
        let ranks: Vec<(i32, Option<i32>)> = client
            .query(
                "SELECT step_seq, ended_rank FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 ORDER BY step_seq",
                &[&run],
            )
            .await
            .expect("read step ranks")
            .into_iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        assert_eq!(ranks, expected_ranks);
        let counters_now = counters_now_join("r", "perennial_workflow_run_steps");
        let run_row = client
            .query_one(
                &format!(
                    "SELECT counters_now.open_steps, counters_now.next_ended_rank \
                     FROM perennial.perennial_workflow_runs r {counters_now} WHERE r.id = $1"
                ),
                &[&run],
            )
            .await
            .expect("read run counters");
        assert_eq!(
            (run_row.get::<_, i32>(0), run_row.get::<_, i32>(1)),
            expected_counters
        );
    }

    async fn end_queued_step_holding_shared_lock<'c>(
        tx: &mut perennial_core_db::db::Transaction<'c>,
        worker_id: i32,
        queued: (Uuid, i64, i16, i16),
        deadline: WorkDeadline,
    ) {
        let (tid, generation, attempt, rc) = queued;
        let fence = AttemptFence::new(tid, generation, worker_id, attempt).expect("fence");
        let end_item = EndTaskRunItem::worker_completed(fence, rc, Some(b"\"q\"".to_vec()))
            .with_key(RunKey::NoKey);
        let out = end_task_run_batch_in_tx(
            tx,
            StatementLog::Off,
            Some(&NoValueCodec),
            &[end_item],
            EndBatchOptions::default(),
            deadline,
        )
        .await
        .expect("queued step end runs in tx A");
        assert!(matches!(
            out.results[0].1,
            EndTaskRunItemOutcome::Applied { .. }
        ));
    }

    /// Proof 2(a): a queued step end holds the shared advisory lock S(R) while
    /// the folded inline end waits on X(R) after locking the run row. Both
    /// commit without deadlock; the inline end reads its clock after S(R) is
    /// released; ranks are distinct without gap; `open_steps` is exact.
    #[tokio::test]
    async fn queued_end_holding_shared_lock_and_folded_inline_end_keep_ranks_and_open_steps() {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun_1 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let queued = start_queued_step_and_claim_it(&fx, &begun_1).await;

        let begun_2 = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun_2, 2).await;

        let deadline = fx.pool.worker_parent_work_deadline();
        let mut conn_a = checkout_batch(&fx.pool, &LOCK_RUN_CHECKOUT, deadline)
            .await
            .expect("checkout A");
        let mut tx_a = conn_a
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin A");
        end_queued_step_holding_shared_lock(&mut tx_a, fx.ids.worker_id, queued, deadline).await;

        let (pool_b, leaves_b, call_b) = (Arc::clone(&fx.pool), leaves.clone(), call.clone());
        let waiter_b = tokio::spawn(async move {
            let dl = pool_b.worker_parent_work_deadline();
            run_folded_end_on(&pool_b, &leaves_b, &call_b, dl)
                .await
                .expect("folded end finishes")
        });

        wait_for_advisory_lock_wait(fx.db.client()).await;
        let let_go_after: DateTime<Utc> = fx
            .db
            .client()
            .query_one("SELECT perennial.perennial_clock_timestamp()", &[])
            .await
            .expect("clock")
            .get(0);
        tx_a.commit(deadline).await.expect("commit A");

        let answer = waiter_b.await.expect("join B");
        assert!(answer.read_committed && answer.claim_held);
        assert!(answer.ended_at.expect("applied") >= let_go_after);
        assert_eq!(answer.ended_rank, Some(1));
        assert_eq!(
            read_end_row_counts(fx.db.client(), run, call.task_run_id, 2).await,
            EndRowCounts {
                task_run_ends: 1,
                step_outcomes: 1,
                end_feed_events: 1,
                task_done_outbox: 1,
                step_state: 4,
                ended_rank: Some(1),
                open_steps: 1,
                next_ended_rank: 2,
            }
        );

        finish_run_in_next_wake_up(&fx, run).await;
        assert_final_ranks_and_counters(fx.db.client(), run, &[(1, Some(2)), (2, Some(1))], (0, 3))
            .await;
    }

    async fn hold_run_state_change(holder: &Client, run: Uuid, update_sql: &str) -> (i32, i32) {
        let holder_pid: i32 = holder
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .expect("holder pid")
            .get(0);
        holder.batch_execute("BEGIN").await.expect("begin holder");
        let new_seq: i32 = holder
            .query_one(update_sql, &[&run])
            .await
            .expect("holder updates state")
            .get(0);
        let _x_lock = holder
            .execute(
                "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
                &[&LOCK_NS_WORKFLOW_RUN, &run],
            )
            .await
            .expect("holder takes X(R)");
        (holder_pid, new_seq)
    }

    async fn assert_state_preserved_across_folded_end(
        label: &str,
        next_state: i16,
        update_sql: &str,
    ) {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun, 1).await;

        let holder = fx.db.connect().await;
        let (holder_pid, new_seq) = hold_run_state_change(&holder, run, update_sql).await;

        let (pool_b, leaves_b, call_b) = (Arc::clone(&fx.pool), leaves.clone(), call.clone());
        let waiter = tokio::spawn(async move {
            let dl = pool_b.worker_parent_work_deadline();
            run_folded_end_on(&pool_b, &leaves_b, &call_b, dl)
                .await
                .expect("folded end finishes")
        });

        wait_for_row_lock_wait_on(fx.db.client(), holder_pid).await;
        holder.batch_execute("COMMIT").await.expect("commit holder");

        let answer = waiter.await.expect("join waiter");
        assert!(answer.read_committed && answer.claim_held, "{label}");
        assert_eq!(answer.ended_rank, Some(1), "{label}");
        assert_eq!(
            read_end_row_counts(fx.db.client(), run, call.task_run_id, 1).await,
            EndRowCounts {
                task_run_ends: 1,
                step_outcomes: 1,
                end_feed_events: 1,
                task_done_outbox: 1,
                step_state: 4,
                ended_rank: Some(1),
                open_steps: 0,
                next_ended_rank: 2,
            },
            "{label}"
        );
        let row = fx
            .db
            .client()
            .query_one(
                "SELECT state, state_change_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("read run state");
        assert_eq!(row.get::<_, i16>(0), next_state, "{label} state preserved");
        assert_eq!(row.get::<_, i32>(1), new_seq, "{label} seq preserved");
    }

    /// Proof 2(b): pause and cancel transactions holding the run row lock +
    /// X(R) commit their state updates before the folded inline end runs. The
    /// folded end does not update the run row, so the committed state and
    /// `state_change_seq` stay, and the counters of now are exact.
    #[tokio::test]
    async fn pause_and_cancel_holding_run_lock_are_preserved_by_folded_inline_end() {
        assert_state_preserved_across_folded_end(
            "pause",
            2,
            "UPDATE perennial.perennial_workflow_runs \
             SET state = 2::smallint, pause_reason = 1::smallint, \
                 pause_event_seq = 1::bigint, state_change_seq = state_change_seq + 1 \
             WHERE id = $1 RETURNING state_change_seq",
        )
        .await;
        assert_state_preserved_across_folded_end(
            "cancel_ending",
            4,
            "UPDATE perennial.perennial_workflow_runs \
             SET state = 4::smallint, intended_end = 9::smallint, \
                 ending_started_at = perennial.perennial_now(), ending_cause = 2::smallint, \
                 ending_task_policy = 2::smallint, state_change_seq = state_change_seq + 1 \
             WHERE id = $1 RETURNING state_change_seq",
        )
        .await;
    }

    async fn steal_claim_and_insert_superseded(
        holder: &Client,
        run: Uuid,
        call: &FoldedEndCall,
        _covered: CoveredWorkflowRange,
    ) -> i32 {
        let holder_pid: i32 = holder
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .expect("holder pid")
            .get(0);
        holder.batch_execute("BEGIN").await.expect("begin holder");
        let _stolen = holder
            .execute(
                "UPDATE perennial.perennial_workflow_runs \
                 SET wake_up_generation = wake_up_generation + 1 WHERE id = $1",
                &[&run],
            )
            .await
            .expect("steal claim");
        let _sup = holder
            .execute(
                "INSERT INTO perennial.perennial_task_run_superseded_attempts ( \
                     task_run_id, claimed_at, began_at, ended_at, retry_due_at, \
                     claim_generation, worker_id, error_code_id, attempt, claims, \
                     ended_how, ended_by, retention_class_id \
                 ) SELECT $1, $2, $3::timestamptz, $3::timestamptz, \
                          $3::timestamptz + interval '1 minute', \
                          $4, $5, c.error_code_id, 1::smallint, 1::smallint, \
                          22::smallint, 2::smallint, $6 \
                 FROM perennial.perennial_error_codes c \
                 WHERE c.code = 'INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT'",
                &[
                    &call.task_run_id,
                    &call.claimed_at,
                    &call.began_at,
                    &call.claim_generation,
                    &call.worker_id,
                    &call.retention_class_id,
                ],
            )
            .await
            .expect("record superseded attempt");
        holder_pid
    }

    /// Proof 2(c): a lease expiry / takeover advances `wake_up_generation` (and
    /// records a superseded attempt) while the stale wake-up's folded end waits
    /// on the run row lock; after the commit, EPQ re-checks the claim fence and
    /// writes nothing at all.
    #[tokio::test]
    async fn lease_expiry_and_superseded_attempt_fence_out_folded_inline_end() {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun, 1).await;

        let holder = fx.db.connect().await;
        let holder_pid =
            steal_claim_and_insert_superseded(&holder, run, &call, leaves.covered).await;

        let (pool_b, leaves_b, call_b) = (Arc::clone(&fx.pool), leaves.clone(), call.clone());
        let waiter = tokio::spawn(async move {
            let dl = pool_b.worker_parent_work_deadline();
            run_folded_end_on(&pool_b, &leaves_b, &call_b, dl)
                .await
                .expect("folded end returns")
        });

        wait_for_row_lock_wait_on(fx.db.client(), holder_pid).await;
        holder
            .batch_execute("COMMIT")
            .await
            .expect("commit takeover");

        let answer = waiter.await.expect("join waiter");
        assert!(answer.read_committed);
        assert!(!answer.claim_held, "stolen claim must fail the fence");
        assert_eq!(answer.ended_at, None);
        assert_eq!(
            read_end_row_counts(fx.db.client(), run, call.task_run_id, 1).await,
            EndRowCounts {
                task_run_ends: 0,
                step_outcomes: 0,
                end_feed_events: 0,
                task_done_outbox: 0,
                step_state: 3,
                ended_rank: None,
                open_steps: 1,
                next_ended_rank: 1,
            }
        );
    }

    async fn run_folded_end_in_repeatable_read(
        client: &Client,
        sql: &str,
        call: &FoldedEndCall,
    ) -> FoldedEndAnswer {
        client
            .batch_execute("SET default_transaction_isolation = 'repeatable read'")
            .await
            .expect("set repeatable read");
        let types = FOLDED_END_TYPES.map(ParameterType::postgres_type);
        let stmt = client
            .prepare_typed(sql, &types)
            .await
            .expect("prepare folded end");
        let row = client
            .query_one(
                &stmt,
                &[
                    &call.workflow_run_id,
                    &call.retention_class_id,
                    &call.worker_id,
                    &call.claim_generation,
                    &LOCK_NS_WORKFLOW_RUN,
                    &call.task_run_id,
                    &call.claimed_at,
                    &call.began_at,
                    &call.task_name_id,
                    &call.attempt,
                    &call.step_seq,
                    &call.envelope,
                    &call.next_ended_rank,
                ],
            )
            .await
            .expect("run above read committed");
        FoldedEndAnswer {
            read_committed: row.get("read_committed"),
            claim_held: row.get("claim_held"),
            ended_at: row.get("ended_at"),
            ended_rank: row.get("ended_rank"),
        }
    }

    /// Proof 2(d): above READ COMMITTED (simulating a transaction pooler whose
    /// server default is REPEATABLE READ) the folded statement writes nothing
    /// and reports `read_committed = false`; its generic plan touches only the
    /// exact leaves and performs no whole-leaf scan.
    #[tokio::test]
    async fn folded_end_refuses_repeatable_read_and_keeps_leaf_generic_plan() {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun, 1).await;
        let sql = prototype_folded_end_sql(&leaves);

        let rr_client = fx.db.connect().await;
        let rr_answer = run_folded_end_in_repeatable_read(&rr_client, &sql, &call).await;
        assert!(!rr_answer.read_committed && !rr_answer.claim_held);
        assert_eq!(rr_answer.ended_at, None);
        assert_eq!(
            read_end_row_counts(fx.db.client(), run, call.task_run_id, 1).await,
            EndRowCounts {
                task_run_ends: 0,
                step_outcomes: 0,
                end_feed_events: 0,
                task_done_outbox: 0,
                step_state: 3,
                ended_rank: None,
                open_steps: 1,
                next_ended_rank: 1,
            }
        );

        let plan_client = fx.db.connect().await;
        let plan = plan_in_a_core_session(&plan_client, &sql).await;
        let rels = relations_of(&plan);
        assert!(
            rels.contains(&leaves.ends.as_str()) && !rels.contains(&"perennial_task_run_ends"),
            "folded end must write ends leaf {}: {rels:?}",
            leaves.ends
        );
        assert!(
            rels.contains(&leaves.superseded.as_str())
                && !rels.contains(&"perennial_task_run_superseded_attempts"),
            "folded end must read superseded leaf {}: {rels:?}",
            leaves.superseded
        );
        assert_no_whole_read_of_a_leaf_of_the_run(
            &plan_client,
            run,
            &[(END_SUCCESS_STATEMENT.to_owned(), sql)],
        )
        .await;
    }
}

// ---------------------------------------------------------------------------
// 4. Proof 3: lost answer on the autocommit folded end statement
// ---------------------------------------------------------------------------

mod proof_3_lost_answer {
    use super::*;

    fn direct_end_of(call: &FoldedEndCall) -> DirectStepTaskEnd {
        DirectStepTaskEnd {
            task_run_id: call.task_run_id,
            workflow_run_id: call.workflow_run_id,
            retention_class_id: call.retention_class_id,
            invocation: 2,
            task_name_id: call.task_name_id,
            worker_id: call.worker_id,
            claim_generation: call.claim_generation,
            claimed_at: call.claimed_at,
            began_at: call.began_at,
            attempt: call.attempt,
            ended_by: AttemptEndedBy::Worker,
            outcome: RunEndKind::Completed,
            ended_how: SeatEndCode::BodyEnded,
            exit_facts: None,
            error_code: None,
            error_message: None,
            error_data: None,
            retry: None,
            time: EndBatchTime::ReadByTheEnd,
        }
    }

    /// Runs the resend flow after a cut: first tries the folded autocommit end
    /// statement; if `ON CONFLICT DO NOTHING` returned `ended_at = None`,
    /// classifies through `perennial_end_task_run_batch` + `recorded_rank_in`.
    async fn resend_folded_end_with_fallback(
        pool: &CorePool,
        leaves: &InlineRunLeaves,
        call: &FoldedEndCall,
    ) -> (DateTime<Utc>, i32, bool) {
        let deadline = pool.worker_parent_work_deadline();
        let answer = run_folded_end_on(pool, leaves, call, deadline)
            .await
            .expect("resend succeeds");
        assert!(answer.read_committed && answer.claim_held);
        if let (Some(ended_at), Some(rank)) = (answer.ended_at, answer.ended_rank) {
            return (ended_at, rank, false);
        }
        let mut conn = checkout_batch(pool, &LOCK_RUN_CHECKOUT, deadline)
            .await
            .expect("checkout fallback");
        let mut tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin fallback");
        let end = direct_end_of(call);
        let outcome = end_direct_step_task_in_tx(&mut tx, StatementLog::Off, &end, deadline)
            .await
            .expect("fallback classifies end");
        let EndTaskRunItemOutcome::AlreadyApplied { ended_at, .. } = outcome else {
            let _rb = roll_back(tx, deadline).await;
            panic!("expected AlreadyApplied on resend, got {outcome:?}");
        };
        let rank_sql = format!(
            "SELECT ended_rank FROM perennial.{} \
             WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3",
            leaves.steps
        );
        let rank_rows = query_unnamed_in(
            &mut tx,
            StatementLog::Off,
            "durable_inline_read_recorded_rank",
            &rank_sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int4,
                ParameterType::Int2,
            ],
            &[
                &call.workflow_run_id,
                &call.step_seq,
                &call.retention_class_id,
            ],
            deadline,
        )
        .await
        .expect("read recorded rank");
        let rank: i32 = rank_rows[0].get("ended_rank");
        tx.commit(deadline).await.expect("commit fallback");
        (ended_at, rank, true)
    }

    async fn wait_for_committed_end_row(client: &Client, task_run_id: Uuid) {
        let started = Instant::now();
        loop {
            let exists: bool = client
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM perennial.perennial_task_run_ends \
                     WHERE task_run_id = $1)",
                    &[&task_run_id],
                )
                .await
                .expect("poll end row")
                .get(0);
            if exists {
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "server did not commit end row while relay held reply"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Proof 3(a) with `ReplyRelay`: the relay holds the server's reply after
    /// PostgreSQL commits the folded autocommit end statement; the client sees
    /// `OutcomeUnknown` (never `NotSent`). Resending hits `ON CONFLICT DO
    /// NOTHING`, falls back to `AlreadyApplied`, and every write is recorded
    /// exactly once.
    #[tokio::test]
    async fn lost_reply_after_commit_through_reply_relay_resends_as_already_applied_once() {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun, 1).await;

        let relay = ReplyRelay::start(fx.db.url()).await;
        let relayed_url = relay.url_through(fx.db.url());
        let relayed_pool = Arc::new(transaction_mode_core_pool_for_test_url(&relayed_url, 1));
        let warm_dl = relayed_pool.worker_parent_work_deadline();
        let warm_conn = checkout_batch(&relayed_pool, &LOCK_RUN_CHECKOUT, warm_dl)
            .await
            .expect("warm checkout");
        drop(warm_conn);

        relay.pass(Passing::UpToReadyForQuery(0));
        let short_dl = WorkDeadline::caller_work(Duration::from_millis(300));
        let send_fut = run_folded_end_on(&relayed_pool, &leaves, &call, short_dl);
        tokio::pin!(send_fut);

        tokio::select! {
            biased;
            ended = &mut send_fut => panic!("statement ended before commit was observed: {ended:?}"),
            () = wait_for_committed_end_row(fx.db.client(), call.task_run_id) => {}
        }
        let first_err = send_fut
            .await
            .expect_err("held reply must fail with OutcomeUnknown");
        assert!(
            matches!(first_err, StatementFailure::OutcomeUnknown { .. }),
            "lost reply after send must be OutcomeUnknown, never NotSent: {first_err:?}"
        );

        let (_ended_at, rank, used_fallback) =
            resend_folded_end_with_fallback(&fx.pool, &leaves, &call).await;
        assert!(used_fallback, "resend must classify via AlreadyApplied");
        assert_eq!(rank, 1);
        assert_eq!(
            read_end_row_counts(fx.db.client(), run, call.task_run_id, 1).await,
            EndRowCounts {
                task_run_ends: 1,
                step_outcomes: 1,
                end_feed_events: 1,
                task_done_outbox: 1,
                step_state: 4,
                ended_rank: Some(1),
                open_steps: 0,
                next_ended_rank: 2,
            }
        );
        relayed_pool.close();
        drop(relay);
    }

    async fn assert_proxy_cut_and_resend(label: &str, rule: WireFaultRule, expect_fallback: bool) {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun, 1).await;

        let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
        let proxy_pool = warm_plaintext_proxy_pool(&proxy, fx.db.url()).await;
        proxy.arm(rule);

        let first = run_folded_end_on(
            &proxy_pool,
            &leaves,
            &call,
            proxy_pool.worker_parent_work_deadline(),
        )
        .await
        .expect_err("armed proxy cut must fail the first send");
        let (lost_replies, lost_before, _silenced) = proxy.fired();
        assert_eq!(lost_replies + lost_before, 1, "{label}: cut fires once");
        if expect_fallback {
            assert!(
                matches!(first, StatementFailure::OutcomeUnknown { .. }),
                "{label}: post-commit cut must be OutcomeUnknown, got {first:?}"
            );
        } else {
            assert_eq!(
                read_end_row_counts(fx.db.client(), run, call.task_run_id, 1)
                    .await
                    .task_run_ends,
                0,
                "{label}: pre-arrival cut must leave zero end rows"
            );
        }

        let (_ended_at, rank, used_fallback) =
            resend_folded_end_with_fallback(&proxy_pool, &leaves, &call).await;
        assert_eq!((used_fallback, rank), (expect_fallback, 1), "{label}");
        assert_eq!(
            read_end_row_counts(fx.db.client(), run, call.task_run_id, 1).await,
            EndRowCounts {
                task_run_ends: 1,
                step_outcomes: 1,
                end_feed_events: 1,
                task_done_outbox: 1,
                step_state: 4,
                ended_rank: Some(1),
                open_steps: 0,
                next_ended_rank: 2,
            },
            "{label}"
        );
        proxy_pool.close();
    }

    /// Proof 3(b) with `TaskFaultProxy`: covers both cut after server commit
    /// (`ResetOnNextReplyContaining(b"SELECT 1\0")`) and cut before the
    /// statement arrived (`ResetBeforeNextMessage`). Both cuts fire cleanly,
    /// report `OutcomeUnknown` on the sent run, and after resend leave every
    /// write recorded exactly once.
    #[tokio::test]
    async fn cut_before_arrival_and_after_commit_through_proxy_record_every_write_once() {
        assert_proxy_cut_and_resend(
            "cut_before_arrival",
            WireFaultRule::ResetBeforeNextMessage,
            false,
        )
        .await;
        assert_proxy_cut_and_resend(
            "cut_after_commit",
            WireFaultRule::ResetOnNextReplyContaining(b"SELECT 1\0"),
            true,
        )
        .await;
    }
}

/// Commit-bell and autocommit-gating proofs:
/// - The autocommit inline end rings `commit_bell` on `Ok` and on
///   `OutcomeUnknown`, and never on `NotSent`.
/// - When a `FeedTap` is attached to the pool, the inline end keeps its
///   transaction and the tap receives both begin and end feed groups.
mod commit_bell_and_gating_tests {
    use super::*;
    use crate::broker::error::BrokerError;
    use crate::durable::frontier::StepAtCall;
    use crate::durable::inline_step::{
        end_inline_success_autocommit, AutocommitSuccessEnd, BegunInlineAttempt, InlineResult,
        InlineStepRequest,
    };
    use crate::durable::step_definitions::ListedTask;
    use crate::durable::DurableBodyError;
    use crate::workflow_engine::hooks::model::DeclaredEndHooks;
    use perennial_core_db::db::{FeedTap, TapFeedOutcome};
    use perennial_core_model::core::task::AttemptOrigin;

    fn begun_request_for(fx: &DurableFixture, call: &FoldedEndCall) -> InlineStepRequest {
        InlineStepRequest {
            workflow_run_id: call.workflow_run_id,
            root_workflow_run_id: call.workflow_run_id,
            retention_class_id: fx.wf_rc_id,
            worker_id: call.worker_id,
            claim_generation: call.claim_generation,
            wake_up_claimed_at: call.claimed_at,
            segment: 1,
            step_seq: call.step_seq,
            next_ended_rank: call.next_ended_rank,
            task_name: "work.inline".to_owned(),
            task: ListedTask {
                task_name_id: call.task_name_id,
                options_id: 1,
                stored_options: b"{}".to_vec(),
            },
            plain_input: b"{}".to_vec(),
            encoded_input: b"{}".to_vec(),
            input_digest: Uuid::nil(),
            config: InlineStepConfig::default(),
            stored_value_limit: 1024 * 1024,
            trace_id: None,
            trace_carrier: None,
            root_origin: AttemptOrigin::SentByCaller,
            end_hooks: DeclaredEndHooks::NoHooks,
        }
    }

    fn attempt_of<'a>(
        req: &'a InlineStepRequest,
        leaves: &'a InlineRunLeaves,
        call: &FoldedEndCall,
    ) -> BegunInlineAttempt<'a> {
        BegunInlineAttempt {
            req,
            step: StepAtCall::New,
            run_leaf: &leaves.run,
            steps_leaf: &leaves.steps,
            outcomes_leaf: &leaves.outcomes,
            ends_leaf: &leaves.ends,
            sup_leaf: &leaves.superseded,
            task_run_id: call.task_run_id,
            task_name_id: call.task_name_id,
            attempt: call.attempt,
            began_at: call.began_at,
        }
    }

    async fn wait_for_bell(bell: &tokio::sync::Notify, timeout: Duration) -> bool {
        tokio::time::timeout(timeout, bell.notified()).await.is_ok()
    }

    /// On `Ok` of the autocommit inline end, `commit_bell` rings.
    #[tokio::test]
    async fn autocommit_inline_end_rings_commit_bell_on_ok() {
        let fx = DurableFixture::new().await;
        let _run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun, 1).await;
        let pool = Arc::new(session_core_pool_for_test_url(fx.db.url(), 1));
        let bell = Arc::new(tokio::sync::Notify::new());
        assert!(pool.ring_at_commits(Arc::clone(&bell)).is_ok());

        let req = begun_request_for(&fx, &call);
        let attempt = attempt_of(&req, &leaves, &call);
        let result = InlineResult {
            plain: b"\"ok\"".to_vec(),
            stored: call.envelope.clone(),
        };
        let outcome = end_inline_success_autocommit(
            &pool,
            StatementLog::Off,
            &attempt,
            &result,
            pool.worker_parent_work_deadline(),
        )
        .await
        .expect("autocommit end succeeds");
        assert!(matches!(outcome, AutocommitSuccessEnd::Applied { .. }));
        assert!(
            wait_for_bell(&bell, Duration::from_secs(1)).await,
            "commit_bell must ring on Ok of autocommit inline end"
        );
        pool.close();
    }

    /// On `OutcomeUnknown` of the autocommit inline end (TCP cut after server
    /// commit, with no retry committing after it), `commit_bell` still rings.
    #[tokio::test]
    async fn autocommit_inline_end_rings_commit_bell_on_outcome_unknown() {
        let fx = DurableFixture::new().await;
        let _run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (leaves, call) = begin_one_inline_step_in_db(&fx, &begun, 1).await;
        let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
        let proxy_pool = warm_plaintext_proxy_pool(&proxy, fx.db.url()).await;
        let bell = Arc::new(tokio::sync::Notify::new());
        assert!(proxy_pool.ring_at_commits(Arc::clone(&bell)).is_ok());
        proxy.arm(WireFaultRule::ResetOnNextReplyContaining(b"SELECT 1\0"));

        let req = begun_request_for(&fx, &call);
        let attempt = attempt_of(&req, &leaves, &call);
        let result = InlineResult {
            plain: b"\"ok\"".to_vec(),
            stored: call.envelope.clone(),
        };
        let err = end_inline_success_autocommit(
            &proxy_pool,
            StatementLog::Off,
            &attempt,
            &result,
            proxy_pool.worker_parent_work_deadline(),
        )
        .await
        .expect_err("post-commit TCP cut must fail with OutcomeUnknown");
        assert!(
            matches!(
                err,
                DurableBodyError::Broker(BrokerError::Statement(
                    StatementFailure::OutcomeUnknown { .. }
                ))
            ),
            "expected OutcomeUnknown, got {err:?}"
        );
        assert!(
            wait_for_bell(&bell, Duration::from_secs(1)).await,
            "commit_bell must ring on OutcomeUnknown of autocommit inline end"
        );
        proxy_pool.close();
    }

    /// When a `FeedTap` is attached to the pool, the inline end keeps its
    /// transaction and the tap captures both the begin feed group (kind 1) and
    /// the end feed group (kind 2).
    #[tokio::test]
    async fn feed_tap_keeps_end_transaction_and_captures_begin_and_end_groups() {
        let fx = DurableFixture::new().await;
        let _run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let pool = Arc::new(session_core_pool_for_test_url(fx.db.url(), 1));
        let tap = Arc::new(FeedTap::new());
        assert_eq!(pool.tap_feed(Arc::clone(&tap)), TapFeedOutcome::Tapped);

        let outcome = run_durable_wake_up(
            Arc::clone(&pool),
            StatementLog::Off,
            &begun,
            &long_wake_up(&fx),
            |ctx| {
                Box::pin(async move {
                    let step = ctx
                        .inline_step(
                            "work.inline",
                            b"{}".to_vec(),
                            InlineStepConfig::default(),
                            &[],
                            |_input| async move { Ok(b"\"done\"".to_vec()) },
                        )
                        .await?;
                    assert!(matches!(step, DurableStepOutcome::Succeeded(_)));
                    Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
                })
            },
        )
        .await
        .expect("wake-up completes")
        .outcome;
        assert!(
            matches!(outcome, DurableTurnOutcome::Completed { .. }),
            "feed_tap wake-up expected Completed, got {outcome:?}"
        );

        let groups = tap.take();
        let kinds: Vec<i16> = groups
            .iter()
            .filter_map(|group| {
                let bytes: [u8; 2] = group.packed.get(0..2)?.try_into().ok()?;
                Some(i16::from_be_bytes(bytes))
            })
            .collect();
        assert!(
            kinds.contains(&1) && kinds.contains(&2),
            "feed tap must capture both begin (kind 1) and end (kind 2) feed events: {kinds:?}"
        );
        pool.close();
    }
}
