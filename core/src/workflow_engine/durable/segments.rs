//! Durable function segment boundaries (`new_segment`) and segment capacity
//! enforcement (`SEGMENT_FULL`).
//!
//! Segment invariants:
//! - `new_segment(carry_bytes, target_version)` refuses with
//!   [`NewSegmentError::NewSegmentWithOpenSteps`] if ANY step, child, or open
//!   wait in the current segment is still open (`open_steps > 0` or any row in
//!   `horsies_workflow_run_open_waits`).
//! - Carried state is validated against `stored_value_limit` and framed through
//!   [`ValueCodec`] (`CodecRole::Input`) before updating `horsies_workflow_runs.input`.
//! - Atomically increments `segment = segment + 1`, sets
//!   `segment_first_seq = last_step_seq`, updates `input` (and
//!   `workflow_version_id` when a version move was requested or pending), and
//!   closes the wake-up via `horsies_release_wake_up(..., ended_how = 6)` so
//!   the next wake-up loads ONLY steps `step_seq > segment_first_seq`.
//! - If an explicit `target_version` is not registered for the workflow, the
//!   run is quarantined with [`QuarantineReason::NewSegmentVersionNotRegistered`] (`10`).

use std::sync::Arc;

use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_batch, column, execute_unnamed_in, query_in, query_unnamed_in, roll_back,
    RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::catalog::{QuarantineReason, SeatEndCode, WorkflowEventKind};
use crate::core::defaults::{
    DEFAULT_MAX_STEPS_PER_SEGMENT, LOCK_NS_WORKFLOW_RUN, MAX_STEPS_PER_SEGMENT_MAXIMUM,
};
use crate::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, ValueCodec, ValueCodecError,
};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, StatementFailure, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::durable::insert_durable_workflow_event_in;
use crate::workflow_engine::durable::replay::ReplayMismatch;
use crate::workflow_engine::graph_runtime::encode_quarantine_detail;

static LOCK_WORKFLOW_RUN_EXCL: TypedStatement = TypedStatement::new(
    "durable_segments_lock_workflow_run_excl",
    "SELECT pg_advisory_xact_lock($1, horsies_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static COUNT_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "durable_segments_count_open_waits",
    "SELECT count(*)::integer AS cnt \
     FROM horsies_workflow_run_open_waits \
     WHERE workflow_run_id = $1",
    &[ParameterType::Uuid],
);

static RESOLVE_WORKFLOW_VERSION: TypedStatement = TypedStatement::new(
    "durable_segments_resolve_workflow_version",
    "SELECT workflow_version_id \
     FROM horsies_workflow_versions \
     WHERE workflow_id = $1 AND version = $2",
    &[ParameterType::Int4, ParameterType::Int2],
);

static CALL_RELEASE_WAKE_UP_NEW_SEGMENT: TypedStatement = TypedStatement::new(
    "durable_segments_release_wake_up_new_segment",
    "SELECT horsies_release_wake_up( \
         $1, $2, $3, $4, $5, NULL, NULL, $6, NULL, NULL, NULL, NULL \
     ) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int2,
        ParameterType::Int4,
    ],
);

static CALL_QUARANTINE_RUN: TypedStatement = TypedStatement::new(
    "durable_segments_quarantine_run",
    "SELECT write_status, quarantine_event_seq, quarantine_xact_id \
     FROM horsies_quarantine_workflow_run($1, $2, $3, $4, $5, $6, $7, $8)",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int4,
        ParameterType::Bytea,
    ],
);

static READ_DB_NOW: TypedStatement = TypedStatement::new(
    "durable_segments_read_db_now",
    "SELECT horsies_now() AS db_now",
    &[],
);

// ---------------------------------------------------------------------------
// Public error, request, and outcome types
// ---------------------------------------------------------------------------

/// Refusal returned to durable function code when `new_segment` cannot proceed.
#[derive(Debug, thiserror::Error)]
pub enum NewSegmentError {
    /// Refused because one or more steps, child runs, or open waits are still
    /// open in the current segment.
    #[error("cannot start a new segment while {open_steps} step(s) or wait(s) remain open")]
    NewSegmentWithOpenSteps { open_steps: i32 },
    /// Carried value exceeded the cluster `stored_value_limit`.
    #[error("new_segment carried value size {stored_bytes} exceeds limit {limit_bytes}")]
    CarryValueTooLarge {
        stored_bytes: usize,
        limit_bytes: usize,
    },
    /// Value codec failed to frame carried state.
    #[error("new_segment carry value codec error: {0}")]
    Codec(#[from] ValueCodecError),
    /// Database or broker failure.
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<StatementFailure> for NewSegmentError {
    fn from(err: StatementFailure) -> Self {
        Self::Broker(BrokerError::from(err))
    }
}

impl From<RowDecodeError> for NewSegmentError {
    fn from(err: RowDecodeError) -> Self {
        Self::Broker(BrokerError::from(err))
    }
}

/// Parameters for committing a durable segment transition.
#[derive(Debug, Clone)]
pub struct NewSegmentRequest {
    pub workflow_run_id: Uuid,
    pub root_workflow_run_id: Uuid,
    pub workflow_id: i32,
    pub current_workflow_version_id: i32,
    pub retention_class_id: i16,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub current_segment: i32,
    pub last_step_seq: i32,
    pub steps_recorded: i32,
    pub carry_bytes: Vec<u8>,
    pub target_version: Option<i16>,
    pub stored_value_limit: usize,
}

/// Outcome of [`commit_new_segment`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegmentTransitionOutcome {
    /// Segment incremented, `segment_first_seq` advanced, carried input saved,
    /// and wake-up released with `ended_how = 6` (`NewSegment`).
    Advanced {
        new_segment: i32,
        new_segment_first_seq: i32,
        target_version_id: i32,
    },
    /// Explicit `target_version` is not registered for this workflow; the run
    /// was quarantined with `NewSegmentVersionNotRegistered` (`10`).
    QuarantinedVersionNotRegistered { requested_version: i16 },
    /// Wake-up claim generation fence was lost before committing.
    LostClaim,
    /// Workflow run row or partition leaf is absent.
    RunAbsent,
}

/// Checks whether persisting a step at `next_seq` would breach the active
/// segment's step limit, returning [`QuarantineReason::SegmentFull`] (`6`).
pub fn check_segment_capacity(
    segment: i32,
    segment_first_seq: i32,
    next_seq: i32,
    max_steps_per_segment: Option<i32>,
) -> Result<(), ReplayMismatch> {
    let cap = max_steps_per_segment
        .unwrap_or(DEFAULT_MAX_STEPS_PER_SEGMENT as i32)
        .clamp(1, MAX_STEPS_PER_SEGMENT_MAXIMUM as i32);
    let used = next_seq.saturating_sub(segment_first_seq);
    if used > cap {
        return Err(ReplayMismatch {
            reason: QuarantineReason::SegmentFull,
            step_seq: next_seq,
            detail: format!(
                "segment {segment} exceeded maximum {cap} steps without calling new_segment"
            ),
        });
    }
    Ok(())
}

/// Atomically advances a durable workflow run to its next segment (`segment + 1`),
/// advancing `segment_first_seq` to `last_step_seq`, storing the codec-framed
/// carried state in `input`, and releasing the wake-up with `ended_how = 6`
/// (`SeatEndCode::NewSegment`).
pub(crate) async fn commit_new_segment(
    pool: &CorePool,
    log: StatementLog,
    codec: &dyn ValueCodec,
    req: &NewSegmentRequest,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<SegmentTransitionOutcome, NewSegmentError> {
    let encoded_carry = match encode_stored_bytes(
        Some(codec),
        &req.carry_bytes,
        &CodecContext {
            root: req.root_workflow_run_id,
            role: CodecRole::Input,
        },
        Some(req.stored_value_limit),
    ) {
        Ok(bytes) => bytes,
        Err(ValueCodecError::StoredSizeExceeded {
            actual: stored_bytes,
            limit: limit_bytes,
            ..
        }) => {
            return Err(NewSegmentError::CarryValueTooLarge {
                stored_bytes,
                limit_bytes,
            });
        }
        Err(err) => return Err(NewSegmentError::Codec(err)),
    };

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[req.retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&req.retention_class_id) else {
        return Ok(SegmentTransitionOutcome::RunAbsent);
    };
    let run_leaf = retention_leaf_name(
        "horsies_workflow_runs",
        req.workflow_run_id,
        req.retention_class_id,
        meta,
    )?;
    let events_leaf = retention_leaf_name(
        "horsies_workflow_run_events",
        req.workflow_run_id,
        req.retention_class_id,
        meta,
    )?;

    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let outcome = commit_new_segment_in_tx(
        &mut tx,
        log,
        &run_leaf,
        &events_leaf,
        req,
        &encoded_carry,
        deadline,
    )
    .await;

    match outcome {
        Ok(res) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            if matches!(res, SegmentTransitionOutcome::Advanced { .. }) {
                if let Some(open_pools) = notice_pump {
                    NoticePump::poke(open_pools);
                }
            }
            Ok(res)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

async fn commit_new_segment_in_tx(
    tx: &mut crate::db::Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    events_leaf: &str,
    req: &NewSegmentRequest,
    encoded_carry: &[u8],
    deadline: WorkDeadline,
) -> Result<SegmentTransitionOutcome, NewSegmentError> {
    // 1. Lock the workflow run leaf row FOR UPDATE (naming both PK columns)
    //    before acquiring X(R).
    let lock_sql = format!(
        "SELECT \
             state, open_steps, segment, segment_first_seq, \
             workflow_version_id, pending_version_id, \
             wake_up_state, wake_up_worker_id, wake_up_generation \
         FROM {run_leaf} \
         WHERE id = $1 AND retention_class_id = $2 \
         FOR UPDATE"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        "durable_segments_lock_run_row",
        &lock_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&req.workflow_run_id, &req.retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) if is_undefined_table(&err) => return Ok(SegmentTransitionOutcome::RunAbsent),
        Err(err) => return Err(NewSegmentError::Broker(BrokerError::from(err))),
    };

    let Some(row) = rows.first() else {
        return Ok(SegmentTransitionOutcome::RunAbsent);
    };

    let _ = query_in(
        tx,
        log,
        &LOCK_WORKFLOW_RUN_EXCL
            .bind()
            .value(&LOCK_NS_WORKFLOW_RUN)
            .value(&req.workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;

    let state: i16 = get_col(row, "durable_segments_lock_run_row", "state")?;
    let open_steps: i32 = get_col(row, "durable_segments_lock_run_row", "open_steps")?;
    let stored_segment: Option<i32> = get_col(row, "durable_segments_lock_run_row", "segment")?;
    let stored_ver_id: i32 = get_col(row, "durable_segments_lock_run_row", "workflow_version_id")?;
    let pending_ver_id: Option<i32> =
        get_col(row, "durable_segments_lock_run_row", "pending_version_id")?;
    let wake_up_state: i16 = get_col(row, "durable_segments_lock_run_row", "wake_up_state")?;
    let wake_up_worker: Option<i32> =
        get_col(row, "durable_segments_lock_run_row", "wake_up_worker_id")?;
    let wake_up_gen: Option<i64> =
        get_col(row, "durable_segments_lock_run_row", "wake_up_generation")?;

    if wake_up_state != 2
        || wake_up_worker != Some(req.worker_id)
        || wake_up_gen != Some(req.claim_generation)
    {
        return Ok(SegmentTransitionOutcome::LostClaim);
    }
    if state != 1 {
        return Ok(SegmentTransitionOutcome::LostClaim);
    }

    // 2. Refuse if ANY step, child, or open wait remains open in this segment.
    let open_wait_rows = query_in(
        tx,
        log,
        &COUNT_OPEN_WAITS.bind().value(&req.workflow_run_id).finish(),
        deadline,
    )
    .await?;
    let open_waits: i32 = open_wait_rows
        .first()
        .map(|r| column(r, &COUNT_OPEN_WAITS, "cnt"))
        .transpose()?
        .unwrap_or(0);

    let total_open = open_steps.max(open_waits);
    if total_open > 0 {
        return Err(NewSegmentError::NewSegmentWithOpenSteps {
            open_steps: total_open,
        });
    }

    // 3. Resolve target version (explicit `target_version`, or pending version move,
    //    or stay on current version).
    let (target_version_id, moved_version) = match req.target_version {
        Some(ver_num) => {
            let ver_rows = query_in(
                tx,
                log,
                &RESOLVE_WORKFLOW_VERSION
                    .bind()
                    .value(&req.workflow_id)
                    .value(&ver_num)
                    .finish(),
                deadline,
            )
            .await?;
            if let Some(vrow) = ver_rows.first() {
                let vid: i32 = column(vrow, &RESOLVE_WORKFLOW_VERSION, "workflow_version_id")?;
                (vid, vid != stored_ver_id)
            } else {
                let reason = QuarantineReason::NewSegmentVersionNotRegistered;
                let detail = encode_quarantine_detail(
                    reason,
                    &format!(
                        "new_segment requested unregistered version {ver_num} for workflow_id {}",
                        req.workflow_id
                    ),
                    &[],
                );
                let _ = query_in(
                    tx,
                    log,
                    &CALL_QUARANTINE_RUN
                        .bind()
                        .value(&req.workflow_run_id)
                        .value(&req.retention_class_id)
                        .value(&reason.to_db_code())
                        .value(&detail)
                        .value(&Some(req.worker_id))
                        .value(&Some(req.claim_generation))
                        .value(&req.steps_recorded)
                        .value(&None::<Vec<u8>>)
                        .finish(),
                    deadline,
                )
                .await?;
                return Ok(SegmentTransitionOutcome::QuarantinedVersionNotRegistered {
                    requested_version: ver_num,
                });
            }
        }
        None => {
            if let Some(pvid) = pending_ver_id {
                (pvid, pvid != stored_ver_id)
            } else {
                (stored_ver_id, false)
            }
        }
    };

    let current_seg = stored_segment.unwrap_or(req.current_segment).max(1);
    let new_segment = current_seg.saturating_add(1);
    let new_segment_first_seq = req.last_step_seq.max(0);

    // 4. Advance segment, segment_first_seq, carry input, and optional version atomically.
    let update_sql = format!(
        "UPDATE {run_leaf} \
         SET segment = $3, \
             segment_first_seq = $4, \
             input = $5, \
             workflow_version_id = $6, \
             pending_version_id = NULL \
         WHERE id = $1 AND retention_class_id = $2"
    );
    execute_unnamed_in(
        tx,
        log,
        "durable_segments_advance_run",
        &update_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Bytea,
            ParameterType::Int4,
        ],
        &[
            &req.workflow_run_id,
            &req.retention_class_id,
            &new_segment,
            &new_segment_first_seq,
            &encoded_carry,
            &target_version_id,
        ],
        deadline,
    )
    .await?;

    if moved_version {
        let now_rows = query_in(tx, log, &READ_DB_NOW.bind().finish(), deadline).await?;
        if let Some(nrow) = now_rows.first() {
            let db_now: chrono::DateTime<chrono::Utc> = column(nrow, &READ_DB_NOW, "db_now")?;
            let _ = insert_durable_workflow_event_in(
                tx,
                log,
                events_leaf,
                req.workflow_run_id,
                req.retention_class_id,
                db_now,
                WorkflowEventKind::VersionMoved.to_db_code(),
                None,
                None,
                None,
                deadline,
            )
            .await?;
        }
    }

    // 5. Release the wake-up with `ended_how = 6` (NewSegment), recording the
    //    wake-up fact + feed kind 7 and re-arming the run on the target route.
    let release_rows = query_in(
        tx,
        log,
        &CALL_RELEASE_WAKE_UP_NEW_SEGMENT
            .bind()
            .value(&req.workflow_run_id)
            .value(&req.retention_class_id)
            .value(&req.worker_id)
            .value(&req.claim_generation)
            .value(&SeatEndCode::NewSegment.to_db_code())
            .value(&req.steps_recorded)
            .finish(),
        deadline,
    )
    .await?;
    let status: String = release_rows
        .first()
        .map(|r| column(r, &CALL_RELEASE_WAKE_UP_NEW_SEGMENT, "status"))
        .transpose()?
        .unwrap_or_else(|| "LOST_CLAIM".to_owned());

    match status.as_str() {
        "RELEASED" | "SUSPENDED" | "ALREADY_RELEASED" => Ok(SegmentTransitionOutcome::Advanced {
            new_segment,
            new_segment_first_seq,
            target_version_id,
        }),
        "RUN_ABSENT" => Ok(SegmentTransitionOutcome::RunAbsent),
        _ => Ok(SegmentTransitionOutcome::LostClaim),
    }
}

fn get_col<T>(
    row: &tokio_postgres::Row,
    statement: &'static str,
    col: &'static str,
) -> Result<T, BrokerError>
where
    T: for<'a> tokio_postgres::types::FromSql<'a>,
{
    row.try_get(col).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column: col,
            cause,
        })
    })
}
