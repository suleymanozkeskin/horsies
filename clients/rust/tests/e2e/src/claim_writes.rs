//! The writes that a worker makes under a claim, made by a scenario with claim facts that it read before.
//!
//! A worker that lost its claim (it froze and another worker replaced it) can still send such a write. When it runs
//! again its own liveness ends it within about 100 ms, so a scenario cannot rely on a late write of the worker itself.
//! Each function here calls the SQL function that the worker calls for the same write, with every value that the worker
//! sends:
//!
//! - [`end_attempt`]: the end of a queued attempt (`core/store/src/broker/terminalization.rs`). Its claim fence is in the
//!   function.
//! - [`release_attempt`]: the release of a claim that reached no child process (`core/store/src/broker/claims.rs`). Its claim
//!   fence is in the function. A worker sends it for each claim that it holds at its stop, and for a claim that it held
//!   for more than 180 s (`MAX_CLAIM_RENEW_AGE_MICROS` of `core/model/src/core/defaults.rs`).
//! - [`end_wake_up`]: the end of a wake-up (`core/durable/src/durable/wake_up.rs`). Its claim fence is in the function.
//! - [`end_inline_attempt`]: the end of an inline step attempt. The worker checks the claim of its wake-up first, in the
//!   same transaction (`core/durable/src/durable/inline_step.rs`; `claim_fence_tests.rs` beside it observes that
//!   check). Here the second guard answers: recovery recorded an end of this attempt already.
//!
//! The begin of an attempt is not here: it is a statement of the core, not an SQL function, so only a worker can send it.

use chrono::{DateTime, Utc};
use perennial::{TaskRunId, WorkflowRunId};
use perennial_core::text_forms::{TaskRunIdText, WorkflowRunIdText};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Row, Transaction};
use uuid::Uuid;

use crate::ledger;

/// `SeatEndCode::BodyEnded`: the body of the attempt returned.
const BODY_ENDED: i16 = 19;
/// `SeatEndCode::Suspended`: the wake-up ended because the run waits.
const SUSPENDED: i16 = 1;

/// The state of a queue row that a worker holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimState {
    /// Claimed, not begun.
    Claimed,
    Begun,
}

/// The answer of Perennial to a write under a claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteAnswer {
    Applied,
    AlreadyApplied,
    Released,
    StopRequested,
    Suspended,
    /// The row is held by another claim: the write changed nothing.
    LostClaim,
    SourceStateConflict,
    TaskAbsent,
    WakeUpAbsent,
    RunAbsent,
    AlreadyEnded,
    Quarantined,
    Defect,
}

impl WriteAnswer {
    fn of(text: &str) -> WriteAnswer {
        match text {
            "APPLIED" => WriteAnswer::Applied,
            "ALREADY_APPLIED" => WriteAnswer::AlreadyApplied,
            "RELEASED" => WriteAnswer::Released,
            "STOP_REQUESTED" => WriteAnswer::StopRequested,
            "SUSPENDED" => WriteAnswer::Suspended,
            "LOST_CLAIM" => WriteAnswer::LostClaim,
            "SOURCE_STATE_CONFLICT" => WriteAnswer::SourceStateConflict,
            "TASK_ABSENT" => WriteAnswer::TaskAbsent,
            "WAKE_UP_ABSENT" => WriteAnswer::WakeUpAbsent,
            "RUN_ABSENT" => WriteAnswer::RunAbsent,
            "ALREADY_ENDED" => WriteAnswer::AlreadyEnded,
            "QUARANTINED" => WriteAnswer::Quarantined,
            "DEFECT" => WriteAnswer::Defect,
            other => panic!("the write answered {other:?}, which this scenario does not know"),
        }
    }
}

/// The claim of a queued attempt: the facts that its worker sends with each write of the attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptClaim {
    task_run_id: Uuid,
    retention_class_id: i16,
    pub state: ClaimState,
    pub worker_id: i32,
    pub claim_generation: i64,
    attempt: i16,
}

/// An inline step attempt that runs now: the facts that its worker sends with the end of the attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineAttempt {
    wake_up: WakeUpClaim,
    task_run_id: Uuid,
    task_name_id: i32,
    attempt: i16,
    claimed_at: DateTime<Utc>,
    began_at: DateTime<Utc>,
}

/// The claim of a begun wake-up: the facts that its worker sends with the end of the wake-up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpClaim {
    workflow_run_id: Uuid,
    retention_class_id: i16,
    worker_id: i32,
    claim_generation: i64,
}

/// The claim that holds the attempt of `run` now; a run whose attempt no worker holds fails.
pub async fn attempt_claim(url: &str, run: &TaskRunId) -> AttemptClaim {
    match find_attempt_claim(url, run).await {
        Some(claim) => claim,
        None => panic!("no worker holds the attempt of {run}"),
    }
}

/// The claim that holds the attempt of `run` now, or `None` while no worker holds it.
pub async fn find_attempt_claim(url: &str, run: &TaskRunId) -> Option<AttemptClaim> {
    let task_run_id = task_uuid(run);
    let rows = rows_of(
        url,
        "SELECT retention_class_id, state, worker_id, claim_generation, attempt \
         FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 AND state IN (2, 3)",
        &[&task_run_id],
    )
    .await;
    rows.first().map(|row| AttemptClaim {
        task_run_id,
        retention_class_id: row.get(0),
        state: match row.get::<_, i16>(1) {
            2 => ClaimState::Claimed,
            3 => ClaimState::Begun,
            other => panic!("the queue row of {run} has state {other}"),
        },
        worker_id: row.get(2),
        claim_generation: row.get(3),
        attempt: row.get(4),
    })
}

/// The claim that holds the begun wake-up of `run` now.
pub async fn wake_up_claim(url: &str, run: &WorkflowRunId) -> WakeUpClaim {
    let workflow_run_id = workflow_uuid(run);
    let row = one_row(
        url,
        "SELECT r.retention_class_id, q.worker_id, q.claim_generation \
         FROM perennial.perennial_wake_up_queue q \
         JOIN perennial.perennial_workflow_runs r ON r.id = q.workflow_run_id \
         WHERE q.workflow_run_id = $1 AND q.state = 2 AND r.wake_up_state = 2",
        &[&workflow_run_id],
        "the claim of the wake-up",
    )
    .await;
    WakeUpClaim {
        workflow_run_id,
        retention_class_id: row.get(0),
        worker_id: row.get(1),
        claim_generation: row.get(2),
    }
}

/// Attempt `number` of the inline step that the wake-up of `wake_up` runs now.
pub async fn inline_attempt(url: &str, wake_up: &WakeUpClaim, number: u32) -> InlineAttempt {
    let row = one_row(
        url,
        "SELECT s.task_run_id, t.task_name_id, s.inline_attempt_claimed_at, s.inline_attempt_began_at \
         FROM perennial.perennial_workflow_run_steps s \
         JOIN perennial.perennial_task_runs t ON t.id = s.task_run_id \
         WHERE s.workflow_run_id = $1 AND s.inline_attempt_claim_generation = $2",
        &[&wake_up.workflow_run_id, &wake_up.claim_generation],
        "the inline step that the wake-up runs",
    )
    .await;
    InlineAttempt {
        wake_up: wake_up.clone(),
        task_run_id: row.get(0),
        task_name_id: row.get(1),
        attempt: i16::try_from(number).expect("an attempt number"),
        claimed_at: row.get(2),
        began_at: row.get(3),
    }
}

/// The end of a queued attempt whose body returned with success, sent under `claim`.
pub async fn end_attempt(url: &str, claim: &AttemptClaim) -> WriteAnswer {
    answer_of(
        url,
        "SELECT write_status FROM perennial.perennial_end_task_run_batch(\
         p_task_run_ids => ARRAY[$1::uuid], p_retention_class_ids => ARRAY[$2::smallint], \
         p_ended_bys => ARRAY[1::smallint], p_outcomes => ARRAY[1::smallint], \
         p_worker_ids => ARRAY[$3::integer], p_claim_generations => ARRAY[$4::bigint], \
         p_attempts => ARRAY[$5::smallint], p_ended_hows => ARRAY[$6::smallint])",
        &[
            &claim.task_run_id,
            &claim.retention_class_id,
            &claim.worker_id,
            &claim.claim_generation,
            &claim.attempt,
            &BODY_ENDED,
        ],
    )
    .await
}

/// The queue row of a task run, waiting or held. The claim lease is left out, because the worker renews it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueRow {
    state: i16,
    worker_id: Option<i32>,
    claim_generation: Option<i64>,
    claimed_at: Option<DateTime<Utc>>,
    begun_at: Option<DateTime<Utc>>,
    due_at: DateTime<Utc>,
    attempt: i16,
    claims: i16,
}

/// The answer to a release, and the queue row just before and just after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeenRelease {
    pub answer: WriteAnswer,
    pub before: QueueRow,
    pub after: QueueRow,
}

/// The SQL function with which a worker gives back a claim that reached no child process. A core that has no
/// `perennial_release_unreached_attempt` uses `perennial_release_attempt`.
pub async fn release_function(url: &str) -> &'static str {
    let row = one_row(
        url,
        "SELECT to_regproc('perennial.perennial_release_unreached_attempt') IS NOT NULL",
        &[],
        "the release function",
    )
    .await;
    if row.get::<_, bool>(0) {
        "perennial_release_unreached_attempt"
    } else {
        "perennial_release_attempt"
    }
}

/// The release of a claim that reached no child process, with no delay, sent under `claim`. One transaction holds the
/// queue row from the first read to the second one, so no other write comes between them.
pub async fn release_attempt(url: &str, claim: &AttemptClaim) -> SeenRelease {
    let release = format!(
        "SELECT perennial.{}($1::uuid, $2::integer, $3::bigint, NULL)",
        release_function(url).await
    );
    let mut client = ledger::connect(url)
        .await
        .expect("connect to the scenario database");
    let transaction = client
        .transaction()
        .await
        .expect("begin the release transaction");
    let before = held_queue_row(&transaction, &claim.task_run_id).await;
    let answer = match transaction
        .query_one(
            release.as_str(),
            &[
                &claim.task_run_id,
                &claim.worker_id,
                &claim.claim_generation,
            ],
        )
        .await
    {
        Ok(row) => WriteAnswer::of(row.get(0)),
        Err(error) => panic!("{release}: {error}"),
    };
    let after = held_queue_row(&transaction, &claim.task_run_id).await;
    transaction.commit().await.expect("commit the release");
    SeenRelease {
        answer,
        before,
        after,
    }
}

/// The queue row of `task_run_id`, locked until `transaction` ends.
async fn held_queue_row(transaction: &Transaction<'_>, task_run_id: &Uuid) -> QueueRow {
    let row = match transaction
        .query_one(
            "SELECT state, worker_id, claim_generation, claimed_at, begun_at, due_at, attempt, claims \
             FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
            &[task_run_id],
        )
        .await
    {
        Ok(row) => row,
        Err(error) => panic!("the queue row of {task_run_id}: {error}"),
    };
    QueueRow {
        state: row.get(0),
        worker_id: row.get(1),
        claim_generation: row.get(2),
        claimed_at: row.get(3),
        begun_at: row.get(4),
        due_at: row.get(5),
        attempt: row.get(6),
        claims: row.get(7),
    }
}

/// The end of an inline step attempt whose body returned with success, sent with the facts of `attempt`.
pub async fn end_inline_attempt(url: &str, attempt: &InlineAttempt) -> WriteAnswer {
    let wake_up = &attempt.wake_up;
    answer_of(
        url,
        "SELECT write_status FROM perennial.perennial_end_task_run_batch(\
         p_task_run_ids => ARRAY[$1::uuid], p_retention_class_ids => ARRAY[$2::smallint], \
         p_ended_bys => ARRAY[1::smallint], p_outcomes => ARRAY[1::smallint], \
         p_worker_ids => ARRAY[$3::integer], p_claim_generations => ARRAY[$4::bigint], \
         p_attempts => ARRAY[$5::smallint], p_ended_hows => ARRAY[$6::smallint], \
         p_lookup_key_digests => ARRAY[false], p_direct_invocations => ARRAY[2::smallint], \
         p_direct_claimed_ats => ARRAY[$7::timestamptz], p_direct_began_ats => ARRAY[$8::timestamptz], \
         p_direct_task_name_ids => ARRAY[$9::integer], p_direct_workflow_run_ids => ARRAY[$10::uuid])",
        &[
            &attempt.task_run_id,
            &wake_up.retention_class_id,
            &wake_up.worker_id,
            &wake_up.claim_generation,
            &attempt.attempt,
            &BODY_ENDED,
            &attempt.claimed_at,
            &attempt.began_at,
            &attempt.task_name_id,
            &wake_up.workflow_run_id,
        ],
    )
    .await
}

/// The end of a wake-up whose run waits, sent under `claim`.
pub async fn end_wake_up(url: &str, claim: &WakeUpClaim) -> WriteAnswer {
    answer_of(
        url,
        "SELECT perennial.perennial_release_wake_up($1, $2, $3, $4, $5)",
        &[
            &claim.workflow_run_id,
            &claim.retention_class_id,
            &claim.worker_id,
            &claim.claim_generation,
            &SUSPENDED,
        ],
    )
    .await
}

fn task_uuid(run: &TaskRunId) -> Uuid {
    let text = run.to_string();
    match TaskRunIdText::parse(&text) {
        Ok(id) => id.0,
        Err(error) => panic!("task run id {text}: {error}"),
    }
}

fn workflow_uuid(run: &WorkflowRunId) -> Uuid {
    let text = run.to_string();
    match WorkflowRunIdText::parse(&text) {
        Ok(id) => id.0,
        Err(error) => panic!("workflow run id {text}: {error}"),
    }
}

async fn answer_of(url: &str, statement: &str, values: &[&(dyn ToSql + Sync)]) -> WriteAnswer {
    let row = one_row(url, statement, values, "the answer of the write").await;
    WriteAnswer::of(row.get(0))
}

async fn one_row(url: &str, statement: &str, values: &[&(dyn ToSql + Sync)], what: &str) -> Row {
    let mut rows = rows_of(url, statement, values).await;
    assert_eq!(rows.len(), 1, "{what}: {} rows, expected 1", rows.len());
    rows.remove(0)
}

async fn rows_of(url: &str, statement: &str, values: &[&(dyn ToSql + Sync)]) -> Vec<Row> {
    let client = ledger::connect(url)
        .await
        .expect("connect to the scenario database");
    match client.query(statement, values).await {
        Ok(rows) => rows,
        Err(error) => panic!("{statement}: {error}"),
    }
}
