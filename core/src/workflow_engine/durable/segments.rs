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
//!   `workflow_version_id` when the call names another version), and closes
//!   the wake-up via `horsies_release_wake_up(..., ended_how = 6)` so the next
//!   wake-up loads ONLY steps `step_seq > segment_first_seq`.
//! - The step limit of a segment is the one that the code declared when its body
//!   ran first (`segment_step_limit`), or the declared one of now when that is
//!   larger. So a deploy with a lower limit stops no longer segment, and a deploy
//!   with a higher one repairs a run that `SEGMENT_FULL` stopped.
//! - A version move that a command recorded while the body ran is not a part
//!   of the new segment: it stays pending. The release gives the entry the
//!   route of the pending version, and the next wake-up replays the empty
//!   segment with that version's code and settles the move with its event.
//!   Only a call that names the pending version itself clears it: the run is
//!   then on that version, and the event of the segment names it.
//! - An explicit `target_version` obeys the rules of a move command
//!   ([`version_of_new_segment_in`]): it is registered for the workflow, it has
//!   the run limit of the run's version, and it accepts each signal that the run
//!   buffers. Else the run is quarantined, with a reason for each rule.

use std::sync::Arc;

use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_batch, column, execute_unnamed_in, one_row, query_in, query_unnamed_in, roll_back,
    RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{QuarantineReason, SeatEndCode, WorkflowEventKind};
use crate::core::defaults::{
    DEFAULT_MAX_STEPS_PER_SEGMENT, LOCK_NS_WORKFLOW_RUN, MAX_STEPS_PER_SEGMENT_MAXIMUM,
};
use crate::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, StatementFailure, TypedStatement, WorkDeadline,
};
use crate::test_runtime::{crash_site, CrashPoint};
use crate::workflow_engine::durable::frontier::{held_run_state, HeldRunState};
use crate::workflow_engine::durable::replay::ReplayMismatch;
use crate::workflow_engine::durable::version_move::{
    version_of_new_segment_in, RunAtNewSegment, VersionOfNewSegment,
};
use crate::workflow_engine::durable::{insert_durable_workflow_event_in, DurableWorkflowEvent};
use crate::workflow_engine::engine_clock::read_run_locked_clock_in;
use crate::workflow_engine::quarantine::{
    quarantine_run_in, QuarantineDetail, QuarantineRequest, QuarantineWrite, WakeUpFence,
};
use crate::workflow_engine::wake_up::{decode_release_outcome, CleanReleaseOutcome, StepsRecorded};

static LOCK_WORKFLOW_RUN_EXCL: TypedStatement = TypedStatement::new(
    "durable_segments_lock_workflow_run_excl",
    "SELECT pg_advisory_xact_lock($1, horsies.horsies_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static COUNT_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "durable_segments_count_open_waits",
    "SELECT count(*)::integer AS cnt \
     FROM horsies.horsies_workflow_run_open_waits \
     WHERE workflow_run_id = $1",
    &[ParameterType::Uuid],
);

static CALL_RELEASE_WAKE_UP_NEW_SEGMENT: TypedStatement = TypedStatement::new(
    "durable_segments_release_wake_up_new_segment",
    "SELECT horsies.horsies_release_wake_up( \
         $1, $2, $3, $4, $5, NULL, NULL, $6, NULL, NULL, NULL \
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
    /// The segment cannot run on the explicit `target_version`; the run was
    /// quarantined with this reason.
    Quarantined { reason: QuarantineReason },
    /// Wake-up claim generation fence was lost before committing.
    LostClaim,
    /// The wake-up holds its claim, and a pause command moved the run to
    /// paused while its body ran: nothing of the segment is written.
    RunPaused,
    /// The wake-up holds its claim, and a command (an operator's cancel or
    /// fail) moved the run into its ending while its body ran: nothing of the
    /// segment is written; the ending keeps its first end.
    RunInItsEnding,
    /// The release of the wake-up found its entry gone.
    WakeUpAbsent,
    /// The release of the wake-up found the run ended.
    RunEndedAtRelease,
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
        return Err(ReplayMismatch::of(
            next_seq,
            QuarantineDetail::SegmentFull {
                step_seq: next_seq,
                segment,
                step_limit: cap,
            },
        ));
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
            root: CodecRoot::workflow_run(req.root_workflow_run_id),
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

    let signals_leaf = retention_leaf_name(
        "horsies_workflow_run_signals",
        req.workflow_run_id,
        req.retention_class_id,
        meta,
    )?;

    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let outcome = commit_new_segment_in_tx(
        &mut tx,
        log,
        &SegmentLeaves {
            run: &run_leaf,
            events: &events_leaf,
            signals: &signals_leaf,
        },
        req,
        &encoded_carry,
        deadline,
    )
    .await;

    match outcome {
        Ok(res @ SegmentTransitionOutcome::Advanced { .. }) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            crash_site(CrashPoint::AfterSegmentCommit);
            if let Some(open_pools) = notice_pump {
                NoticePump::poke(open_pools);
            }
            Ok(res)
        }
        Ok(res @ SegmentTransitionOutcome::Quarantined { .. }) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(res)
        }
        // The wake-up did not hold its claim at its release (or found the
        // run or its entry gone): nothing of the segment is kept.
        Ok(
            res @ (SegmentTransitionOutcome::LostClaim
            | SegmentTransitionOutcome::RunPaused
            | SegmentTransitionOutcome::RunInItsEnding
            | SegmentTransitionOutcome::WakeUpAbsent
            | SegmentTransitionOutcome::RunEndedAtRelease
            | SegmentTransitionOutcome::RunAbsent),
        ) => {
            roll_back(tx, deadline).await?;
            Ok(res)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

/// The leaves of a run that its new segment reads and writes.
struct SegmentLeaves<'a> {
    run: &'a str,
    events: &'a str,
    signals: &'a str,
}

/// Quarantines the run of `req`, whose new segment names a version that it
/// cannot run on, with `detail`. Writes in `tx`; it does not commit.
///
/// Panics (a defect): the run is not active any more under the lock that the
/// caller holds.
async fn stop_refused_segment_in(
    tx: &mut crate::db::Transaction<'_>,
    log: StatementLog,
    req: &NewSegmentRequest,
    detail: &QuarantineDetail,
    deadline: WorkDeadline,
) -> Result<SegmentTransitionOutcome, NewSegmentError> {
    let request = QuarantineRequest {
        run: WorkflowRunLocation {
            workflow_run_id: req.workflow_run_id,
            retention_class_id: req.retention_class_id,
        },
        detail,
        fence: WakeUpFence {
            worker_id: req.worker_id,
            claim_generation: req.claim_generation,
        },
        steps_recorded: StepsRecorded::Known(req.steps_recorded),
    };
    let reason = detail.reason();
    let written = quarantine_run_in(tx, log, &request, deadline).await?;
    if let QuarantineWrite::StateKept(state) = written {
        panic!("the refused new segment ({reason:?}): the active run kept state {state:?}");
    }
    Ok(SegmentTransitionOutcome::Quarantined { reason })
}

async fn commit_new_segment_in_tx(
    tx: &mut crate::db::Transaction<'_>,
    log: StatementLog,
    leaves: &SegmentLeaves<'_>,
    req: &NewSegmentRequest,
    encoded_carry: &[u8],
    deadline: WorkDeadline,
) -> Result<SegmentTransitionOutcome, NewSegmentError> {
    let run_leaf = leaves.run;
    tx.watch_spans(req.workflow_run_id, req.retention_class_id);
    // 1. Lock the workflow run leaf row FOR UPDATE (naming both PK columns)
    //    before acquiring X(R).
    let lock_sql = format!(
        "SELECT \
             state, open_steps, segment, segment_first_seq, \
             workflow_version_id, \
             wake_up_state, wake_up_worker_id, wake_up_generation \
         FROM horsies.{run_leaf} \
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
    match held_run_state(req.workflow_run_id, req.claim_generation, state)? {
        HeldRunState::Active => {}
        HeldRunState::Paused => return Ok(SegmentTransitionOutcome::RunPaused),
        HeldRunState::Ending => return Ok(SegmentTransitionOutcome::RunInItsEnding),
    }

    // 2. Refuse if ANY step, child, or open wait remains open in this segment.
    let open_wait_rows = query_in(
        tx,
        log,
        &COUNT_OPEN_WAITS.bind().value(&req.workflow_run_id).finish(),
        deadline,
    )
    .await?;
    // A count: one row always.
    let open_waits: i32 = column(
        &one_row(open_wait_rows, &COUNT_OPEN_WAITS)?,
        &COUNT_OPEN_WAITS,
        "cnt",
    )?;

    let total_open = open_steps.max(open_waits);
    if total_open > 0 {
        return Err(NewSegmentError::NewSegmentWithOpenSteps {
            open_steps: total_open,
        });
    }

    // 3. Resolve the version of the new segment: the named one, or the run's
    //    own. A pending version move is no source of it (step 4 keeps it).
    let target_version_id = match req.target_version {
        None => stored_ver_id,
        Some(version) => {
            let at = RunAtNewSegment {
                run: WorkflowRunLocation {
                    workflow_run_id: req.workflow_run_id,
                    retention_class_id: req.retention_class_id,
                },
                workflow_id: req.workflow_id,
                current_version_id: stored_ver_id,
                signals_leaf: leaves.signals,
            };
            match version_of_new_segment_in(tx, log, at, version, deadline).await? {
                VersionOfNewSegment::RunsOn {
                    workflow_version_id,
                } => workflow_version_id,
                VersionOfNewSegment::Refused(detail) => {
                    return stop_refused_segment_in(tx, log, req, &detail, deadline).await;
                }
            }
        }
    };
    let moved_version = target_version_id != stored_ver_id;

    // A durable run (form 2) holds its segment (CHECK on `horsies_workflow_runs`).
    let Some(current_seg) = stored_segment else {
        return Err(RowDecodeError::Shape {
            statement: "durable_segments_lock_run_row",
            reason: format!(
                "durable workflow run {} has no segment",
                req.workflow_run_id
            ),
        }
        .into());
    };
    let new_segment = current_seg.saturating_add(1);
    let new_segment_first_seq = req.last_step_seq.max(0);

    // 4. Advance segment, segment_first_seq, carry input, and optional version
    //    atomically. A pending move to another version than the segment's stays.
    let update_sql = format!(
        "UPDATE horsies.{run_leaf} \
         SET segment = $3, \
             segment_first_seq = $4, \
             segment_step_limit = NULL, \
             input = $5, \
             workflow_version_id = $6, \
             pending_version_id = NULLIF(pending_version_id, $6) \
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
        let db_now = read_run_locked_clock_in(tx, log, deadline).await?;
        let mut moved_data = Vec::with_capacity(8);
        moved_data.extend_from_slice(&stored_ver_id.to_be_bytes());
        moved_data.extend_from_slice(&target_version_id.to_be_bytes());
        let _ = insert_durable_workflow_event_in(
            tx,
            log,
            leaves.events,
            (req.workflow_run_id, req.retention_class_id),
            &DurableWorkflowEvent {
                at: db_now,
                kind: WorkflowEventKind::VersionMoved,
                code: None,
                step_seq: None,
                data: Some(&moved_data),
                state_after: None,
            },
            deadline,
        )
        .await?;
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
    // A select of one function call: one row always.
    let status: String = column(
        &one_row(release_rows, &CALL_RELEASE_WAKE_UP_NEW_SEGMENT)?,
        &CALL_RELEASE_WAKE_UP_NEW_SEGMENT,
        "status",
    )?;
    let released = decode_release_outcome(CALL_RELEASE_WAKE_UP_NEW_SEGMENT.name(), &status)?;
    Ok(
        match CleanReleaseOutcome::of_release(req.workflow_run_id, req.claim_generation, released)?
        {
            CleanReleaseOutcome::Applied => SegmentTransitionOutcome::Advanced {
                new_segment,
                new_segment_first_seq,
                target_version_id,
            },
            CleanReleaseOutcome::LostClaim => SegmentTransitionOutcome::LostClaim,
            CleanReleaseOutcome::WakeUpAbsent => SegmentTransitionOutcome::WakeUpAbsent,
            CleanReleaseOutcome::RunAbsent => SegmentTransitionOutcome::RunAbsent,
            CleanReleaseOutcome::RunEnded => SegmentTransitionOutcome::RunEndedAtRelease,
        },
    )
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

#[cfg(test)]
mod move_tests;
#[cfg(test)]
mod step_limit_tests;
#[cfg(test)]
mod version_rule_tests;
