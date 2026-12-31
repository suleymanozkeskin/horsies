//! The hand-off from an [`AttemptEnd`] to the unified 64-item
//! [`FinalizeBatcher`] (`perennial_end_task_run`) and to the releases of
//! attempts.
//!
//! Each end produced by an isolated or shared slot maps to either:
//! - `perennial_release_unreached_attempt` for [`AttemptEnd::NotDispatched`]: no
//!   child took the attempt, so it waits again as if it never began. The
//!   worker releases by the same path each claim that it does not begin
//!   ([`OutcomeWriter::release_unreached`]);
//! - `perennial_release_begun_attempt` for [`AttemptEnd::ReleasedAtDrain`]: the
//!   body returned at a worker drain, and its begun attempt goes back to the
//!   queue with no retry used; the release records that the attempt began
//!   and which worker released it;
//! - unified 64-item [`FinalizeBatcher`] -> `perennial_end_task_run` for
//!   [`AttemptEnd::Result`] and [`AttemptEnd::TimedOut`];
//! - unified 64-item [`FinalizeBatcher`] -> `perennial_end_task_run` with the
//!   seat end `StoppedAtStopRequest` for [`AttemptEnd::Cancelled`]: the body
//!   stopped at a stop request (a cancel, an ending, stop steps), and the end
//!   statement ends the run cancelled with the stopper's cause;
//! - no database write for [`AttemptEnd::EndUnknown`] and
//!   [`AttemptEnd::ClaimLost`].
//!
//! Every end write and every release is held in the worker's held end store
//! and sent by the one resend rule of the end path ([`write_held_end`],
//! [`write_held_statement`]): sent again while it fails in a way that may
//! clear, until it was held for the worker's self-stop bound `T_self`, which
//! stops the worker by the liveness rule. No actor but the worker releases a
//! begun attempt while the worker lives, so a release is given up no earlier
//! than an end.
//!
//! All terminal and retry writes go exclusively through
//! [`perennial_core_store::broker::terminalization::end_task_run_batch`] (`perennial_end_task_run`);
//! this module never executes direct SQL against `perennial_task_run_ends` or
//! `perennial_task_run_superseded_attempts`.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::dispatch::{
    AttemptEnd, AttemptLog, ClaimedTask, NotRunCause, RetryPlacement, Settlement, TerminalState,
    WrittenEnd,
};
use crate::worker::claim_release::{
    log_claim_release, ClaimRelease, EndOfSends, ReleaseNotWritten,
};
use crate::worker::end_write_span::{
    write_held_end, write_held_end_with, write_held_statement, HeldEndWrite, HeldStatementWrite,
    RetryOfReplacedEnd,
};
use crate::worker::executor::protocol::{ReportedResult, ReportedValue};
use crate::worker::finalize_batch::{CoreEndBatchWriter, FinalizeBatcher};
use crate::worker::held_ends::{EndSubject, HeldEnds};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::codec::JsonText;
use perennial_core_model::core::config::payload::{
    enforce_payload_policy, PayloadKind, PayloadPolicy,
};
use perennial_core_model::core::lifecycle::{decide_solo_probation, AttemptFence, ExitFacts};
use perennial_core_model::core::task::error::TaskError;
use perennial_core_model::core::task::retry::{admit_retry, RetryAdmission};
use perennial_core_model::core::value_codec::{PlainStoredValue, ValueCodec};
use perennial_core_store::broker::claims::{
    release_begun_attempt, release_unreached_attempt, ClaimedAttempt, ReleaseBegunAttemptOutcome,
    ReleaseDue, ReleaseUnreachedAttemptOutcome,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::broker::terminalization::{
    EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
};
use perennial_core_telemetry::telemetry::labels::ClaimReleaseReason;

/// Default flusher concurrency for an `OutcomeWriter`-owned batcher.
const DEFAULT_OUTCOME_FLUSHERS: usize = 4;

/// Default queue capacity for an `OutcomeWriter`-owned batcher.
const DEFAULT_OUTCOME_QUEUE_CAP: usize = 1_024;

/// The error code of the end of an attempt that stopped at a stop request.
/// The end statement of a stop-requested row writes the code of its stopper
/// in its place (`CANCELLED_BY_RUN` for a cancel by a run), so the code the
/// worker sends is never stored for another stopper.
pub const STOPPED_AT_STOP_REQUEST_CODE: &str = perennial_core_model::catalog::TASK_CANCELLED_CODE;

/// The claim of one attempt: what a write of the writer fences with, and
/// what its log lines name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AttemptClaim {
    task_run_id: Uuid,
    claim_generation: i64,
    log: AttemptLog,
    retention_class_id: i16,
}

impl AttemptClaim {
    /// The claim of a begun attempt that the pools took. Pure.
    fn of_task(task: &ClaimedTask) -> Self {
        Self {
            task_run_id: task.task_id,
            claim_generation: task.claim_generation,
            log: task.log(),
            retention_class_id: task.retention_class_id,
        }
    }

    /// The claim `claimed`. Pure.
    fn of_claimed(claimed: &ClaimedAttempt) -> Self {
        Self {
            task_run_id: claimed.task_run_id,
            claim_generation: claimed.claim_generation,
            log: AttemptLog::of_claim(claimed),
            retention_class_id: claimed.retention_class_id,
        }
    }
}

/// Decoded classification of an [`AttemptEnd`] prior to database settlement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadEnd {
    /// The attempt never reached a child and should be released back to the queue.
    NotDispatched(NotRunCause),
    /// The task returned a value whose text is strict JSON.
    Completed { value: PlainStoredValue },
    /// The attempt failed with a structured code, message, and optional retry admission.
    Failed {
        seat_end: SeatEndCode,
        exit_facts: Option<ExitFacts>,
        error_code: String,
        /// `None`: the error of the body holds no message.
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
        retry_delay: Option<Duration>,
        retry_placement: RetryPlacement,
    },
    /// The body returned at a worker drain: its begun attempt is released to
    /// the queue with no retry used.
    ReleasedAtDrain,
    /// The worker stopped before the child exit was seen; leave the row for
    /// the reaper.
    EndUnknown,
    /// The body stopped at a stop request (its row is stop requested): the
    /// worker writes the end with the seat end `StoppedAtStopRequest`, and
    /// the end statement ends the run cancelled with the stopper's cause.
    Cancelled,
    /// The claim was lost while running; no worker write is owed.
    ClaimLost,
}

/// Read an [`AttemptEnd`] once into a [`ReadEnd`] ready for 0.9.0 settlement,
/// enforcing [`PayloadPolicy`] and evaluating retry admission from `task.options`.
///
/// # Panics
///
/// At [`AttemptEnd::LostWithChild`]: the end of an occupant of an exited
/// child is settled once for the whole exit (the worker coordinator's
/// `settle_child_exit`), never by the outcome writer of one attempt. At
/// [`AttemptEnd::NotBegun`]: only a fresh-process confirmation ends so, and
/// its begin wrote what it owes.
pub fn read_attempt_end(task: &ClaimedTask, end: AttemptEnd, policy: &PayloadPolicy) -> ReadEnd {
    match end {
        AttemptEnd::LostWithChild(share) => panic!(
            "the end of task run {} is the exit of its child, which is settled once for every \
             occupant of the child, not by the outcome writer",
            share.task_run_id()
        ),
        AttemptEnd::NotBegun => panic!(
            "the begun attempt of task run {} ended not begun, which only a fresh-process \
             confirmation that its begin did not begin ends",
            task.task_id
        ),
        AttemptEnd::NotDispatched(cause) => ReadEnd::NotDispatched(cause),
        AttemptEnd::EndUnknown { .. } => ReadEnd::EndUnknown,
        AttemptEnd::ReleasedAtDrain { .. } => ReadEnd::ReleasedAtDrain,
        AttemptEnd::Cancelled(_) => ReadEnd::Cancelled,
        AttemptEnd::ClaimLost(_) => ReadEnd::ClaimLost,
        AttemptEnd::Result { result, .. } => match result {
            ReportedResult::Value(value) => read_value(task, value, policy),
            ReportedResult::Error(error) => read_error(task, error.into_error()),
        },
        AttemptEnd::TimedOut {
            timeout,
            retry,
            seen,
            ..
        } => {
            let code = BuiltInCode::TaskTimeout.as_str().to_owned();
            let retry_delay = compute_retry_delay(task, Some(&code));
            ReadEnd::Failed {
                seat_end: SeatEndCode::TimeLimitAloneInOwnCode,
                exit_facts: seen.stored_exit(),
                error_code: code,
                error_message: Some(format!(
                    "Task timed out after {} microseconds",
                    timeout.get()
                )),
                error_data: None,
                retry_delay,
                retry_placement: retry,
            }
        }
    }
}

/// The read of the value `value` that a child reported. The read of its frame
/// checked the text, so nothing reads it again. Copies no byte of it.
fn read_value(task: &ClaimedTask, value: ReportedValue, policy: &PayloadPolicy) -> ReadEnd {
    let value = value.into_stored();
    match enforce_payload_policy(
        policy,
        &task.task_name,
        PayloadKind::Result,
        value.plain().len(),
    ) {
        Some(exceeded) => ReadEnd::Failed {
            seat_end: SeatEndCode::BodyEnded,
            exit_facts: None,
            error_code: BuiltInCode::ResultTooLarge.as_str().to_owned(),
            error_message: Some(format!(
                "Task result payload ({exceeded} bytes) exceeds reject limit"
            )),
            error_data: None,
            retry_delay: None,
            retry_placement: RetryPlacement::SameClass,
        },
        None => ReadEnd::Completed { value },
    }
}

/// The read of the error `error` that a child reported.
fn read_error(task: &ClaimedTask, error: TaskError) -> ReadEnd {
    let error_code = error.error_code.to_string();
    let retry_delay = compute_retry_delay(task, Some(&error_code));
    let error_data = error.data.map(JsonText::into_bytes);
    ReadEnd::Failed {
        seat_end: SeatEndCode::BodyEnded,
        exit_facts: None,
        error_code,
        error_message: error.message,
        error_data,
        retry_delay,
        retry_placement: RetryPlacement::SameClass,
    }
}

/// The delay of the retry that the stored retry policy of `task` admits
/// after an end with `error_code`; none when the policy admits no retry.
/// Pure but for the jitter of the policy.
pub(crate) fn compute_retry_delay(
    task: &ClaimedTask,
    error_code: Option<&str>,
) -> Option<Duration> {
    let admission = admit_retry(
        task.retry.retry_count,
        task.retry.max_retries,
        task.options.retry(),
        error_code,
    );
    match admission {
        RetryAdmission::Admitted(rule) => {
            let next_attempt = u32::try_from(task.retry.retry_count)
                .unwrap_or(0)
                .saturating_add(1);
            Some(rule.retry_delay(next_attempt))
        }
        RetryAdmission::RetriesSpent | RetryAdmission::NoPolicy | RetryAdmission::CodeNotListed => {
            None
        }
    }
}

/// The retry that the policy of `task` admits after its body ended and the value
/// codec or the database refused what the body returned (`code` is
/// `RESULT_REFUSED_BY_VALUE_CODEC` or `RESULT_REFUSED_BY_DATABASE`). The attempt
/// has no suspect facts, so the next one keeps its declared route. Pure but for
/// the jitter of the policy.
pub(crate) fn retry_after_refused_result(
    task: &ClaimedTask,
    code: BuiltInCode,
) -> Option<EndTaskRunRetry> {
    let probation = decide_solo_probation(0, SeatEndCode::BodyEnded);
    compute_retry_delay(task, Some(code.as_str())).map(|delay| EndTaskRunRetry {
        delay,
        retry_route_id: None,
        next_suspect_count: Some(i16::from(probation.next_suspect_count())),
    })
}

/// Settles attempt ends through the unified 64-item [`FinalizeBatcher`]
/// (`perennial_end_task_run`) and the two releases
/// ([`release_unreached_attempt`], [`release_begun_attempt`]). Every write is
/// held in `held_ends` while it is sent.
#[derive(Clone)]
pub struct OutcomeWriter {
    pool: Arc<CorePool>,
    log: StatementLog,
    worker_id: i32,
    payload: PayloadPolicy,
    notice_pump: Arc<OpenPools>,
    batcher: FinalizeBatcher<CoreEndBatchWriter>,
    isolated_routes: Arc<HashMap<String, i32>>,
    held_ends: HeldEnds,
}

impl OutcomeWriter {
    /// Creates an outcome writer backed by a unified 64-item
    /// [`FinalizeBatcher`] of its own, which shares the confirmations of
    /// liveness after a loss of `held_ends`.
    pub fn new(
        pool: Arc<CorePool>,
        log: StatementLog,
        worker_id: i32,
        payload: PayloadPolicy,
        notice_pump: Arc<OpenPools>,
        held_ends: HeldEnds,
    ) -> Self {
        let writer = CoreEndBatchWriter::new(
            Arc::clone(&pool),
            log,
            None,
            EndBatchOptions::default(),
            Arc::clone(&notice_pump),
        );
        let flushers = NonZeroUsize::new(DEFAULT_OUTCOME_FLUSHERS).unwrap_or(NonZeroUsize::MIN);
        let batcher = FinalizeBatcher::new(
            writer,
            flushers,
            DEFAULT_OUTCOME_QUEUE_CAP,
            held_ends.regains().clone(),
        );
        Self {
            pool,
            log,
            worker_id,
            payload,
            notice_pump,
            batcher,
            isolated_routes: Arc::new(HashMap::new()),
            held_ends,
        }
    }

    /// This writer, sending through `batcher` (the worker coordinator's, so
    /// all slots share one 64-item group-commit batcher, `ValueCodec`, and
    /// reconnect ramp) with the `ISOLATED` route of each queue in
    /// `isolated_routes`. `batcher` must share the confirmations of liveness
    /// after a loss of this writer's held ends.
    pub fn with_batcher(
        mut self,
        batcher: FinalizeBatcher<CoreEndBatchWriter>,
        isolated_routes: HashMap<String, i32>,
    ) -> Self {
        self.batcher = batcher;
        self.isolated_routes = Arc::new(isolated_routes);
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    /// Rebuilds the writer's batcher with a custom [`ValueCodec`] and optional
    /// per-queue `ISOLATED` route table for solo-probation / culprit rerouting.
    pub fn with_codec_and_routes(
        mut self,
        codec: Option<Arc<dyn ValueCodec>>,
        isolated_routes: HashMap<String, i32>,
    ) -> Self {
        let writer = CoreEndBatchWriter::new(
            Arc::clone(&self.pool),
            self.log,
            codec,
            EndBatchOptions::default(),
            Arc::clone(&self.notice_pump),
        );
        let flushers = NonZeroUsize::new(DEFAULT_OUTCOME_FLUSHERS).unwrap_or(NonZeroUsize::MIN);
        self.batcher = FinalizeBatcher::new(
            writer,
            flushers,
            DEFAULT_OUTCOME_QUEUE_CAP,
            self.batcher.regains().clone(),
        );
        self.isolated_routes = Arc::new(isolated_routes);
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    /// Returns a reference to the underlying unified [`FinalizeBatcher`].
    pub fn batcher(&self) -> &FinalizeBatcher<CoreEndBatchWriter> {
        &self.batcher
    }

    #[cfg(any(test, feature = "test-support"))]
    /// The held end store of this writer.
    pub fn held_ends(&self) -> &HeldEnds {
        &self.held_ends
    }

    /// Reads `end` once into a [`ReadEnd`] under this writer's payload policy.
    pub fn read_end(&self, task: &ClaimedTask, end: AttemptEnd) -> ReadEnd {
        read_attempt_end(task, end, &self.payload)
    }

    /// Reads and settles one attempt end via a release or the unified
    /// 64-item [`FinalizeBatcher`] (`perennial_end_task_run`).
    pub async fn settle(&self, task: &ClaimedTask, end: AttemptEnd) -> Settlement {
        let read = self.read_end(task, end);
        self.write_end(task, read).await
    }

    /// Writes a pre-read attempt end through the unified batcher or claim releaser.
    pub async fn write_end(&self, task: &ClaimedTask, read: ReadEnd) -> Settlement {
        match read {
            ReadEnd::EndUnknown => Settlement::LeftToRecovery,
            ReadEnd::Cancelled => {
                self.write_stopped_at_stop_request(&AttemptClaim::of_task(task))
                    .await
            }
            ReadEnd::ClaimLost => Settlement::NotHeld,
            ReadEnd::NotDispatched(_) => {
                self.release_unreached_claim(&AttemptClaim::of_task(task), ReleaseDue::AtOnce)
                    .await
            }
            ReadEnd::ReleasedAtDrain => {
                self.release_begun_at_drain(&AttemptClaim::of_task(task))
                    .await
            }
            ReadEnd::Completed { value } => {
                let fence = self.attempt_fence(task);
                let item = EndTaskRunItem::worker_completed_with_value(
                    fence,
                    task.retention_class_id,
                    Some(value),
                )
                .with_codec_root(Some(task.tree_root))
                .with_key(task.key);
                self.submit_item(task, item, true).await
            }
            ReadEnd::Failed {
                seat_end,
                exit_facts,
                error_code,
                error_message,
                error_data,
                retry_delay,
                retry_placement,
            } => {
                let fence = self.attempt_fence(task);
                let retry = retry_delay.map(|delay| {
                    let probation = decide_solo_probation(0, seat_end);
                    let wants_isolated = retry_placement == RetryPlacement::Isolated
                        || probation.uses_isolated_route();
                    let retry_route_id = if wants_isolated {
                        self.isolated_routes.get(&task.queue_name).copied()
                    } else {
                        None
                    };
                    let next_suspect_count = Some(i16::from(probation.next_suspect_count()));
                    EndTaskRunRetry {
                        delay,
                        retry_route_id,
                        next_suspect_count,
                    }
                });
                let item = EndTaskRunItem::worker_failed(
                    fence,
                    task.retention_class_id,
                    seat_end,
                    exit_facts,
                    error_code,
                    error_message,
                    error_data,
                    retry,
                )
                .with_codec_root(Some(task.tree_root))
                .with_key(task.key);
                self.submit_item(task, item, false).await
            }
        }
    }

    /// Writes the end of the attempt of `claim`, which a stop request reached
    /// and whose body stopped at it or never started: seat end
    /// `StoppedAtStopRequest`, no retry. A written end settles as
    /// [`Settlement::RecordedByCancel`]; every other settlement is the
    /// write's own.
    async fn write_stopped_at_stop_request(&self, claim: &AttemptClaim) -> Settlement {
        let item = EndTaskRunItem::worker_failed(
            self.fence_of(claim),
            claim.retention_class_id,
            SeatEndCode::StoppedAtStopRequest,
            None,
            STOPPED_AT_STOP_REQUEST_CODE,
            None,
            None,
            None,
        );
        let written = write_held_end(&self.batcher, &self.held_ends, item).await;
        match settlement_of_claim(claim, written, false) {
            Settlement::Written(_) => Settlement::RecordedByCancel,
            other @ (Settlement::NotHeld
            | Settlement::LeftToRecovery
            | Settlement::RecordedByCancel
            | Settlement::EndWriteSpanEnded(_)
            | Settlement::EndBatcherClosed(_)
            | Settlement::HeldEndsAtBound
            | Settlement::WriteFailed) => other,
        }
    }

    /// The fence of the attempt of `task` by this writer's worker.
    ///
    /// Panics as [`Self::fence_of`].
    fn attempt_fence(&self, task: &ClaimedTask) -> AttemptFence {
        self.fence_of(&AttemptClaim::of_task(task))
    }

    /// The fence of the attempt of `claim` by this writer's worker.
    ///
    /// Panics when no fence can be built: a claimed attempt has a positive
    /// claim generation and an attempt number in its bound, and the writer
    /// has a positive worker id, so a refusal is a defect of the caller.
    fn fence_of(&self, claim: &AttemptClaim) -> AttemptFence {
        let attempt = claim.log.attempt.get();
        let fence = i16::try_from(attempt)
            .map_err(|_| format!("attempt {attempt} is above the smallint bound"))
            .and_then(|attempt| {
                AttemptFence::new(
                    claim.task_run_id,
                    claim.claim_generation,
                    self.worker_id,
                    attempt,
                )
                .map_err(|refused| refused.to_string())
            });
        match fence {
            Ok(fence) => fence,
            Err(cause) => panic!(
                "the end of task run {} has no attempt fence (claim generation {}, worker {}): \
                 {cause}",
                claim.task_run_id, claim.claim_generation, self.worker_id,
            ),
        }
    }

    /// Releases the attempt `claimed` of this writer's worker, which no child
    /// took: claimed, or begun by the worker before it looked for a child
    /// (the worker does not know which after a begin whose reply was lost).
    /// The attempt waits again, due as `due` says, and no read shows that it
    /// began.
    ///
    /// Settlements: `Written(ClaimReleased)`; `RecordedByCancel` when a stop
    /// request had reached the attempt (its end is written with the
    /// stopper's cause); `NotHeld` when the claim is lost or the task run
    /// ended; `LeftToRecovery` when no send gave an answer for `T_self` and
    /// `HeldEndsAtBound` when the held end store could not keep the release for
    /// a resend (the worker stops by the liveness rule, and the reaper decides
    /// the row);
    /// `WriteFailed` at a failure that no send can clear. What the release came
    /// to is logged once ([`log_claim_release`]). A release that the database
    /// confirmed counts under `reason` in the claims-released metric.
    pub async fn release_unreached(
        &self,
        claimed: &ClaimedAttempt,
        due: ReleaseDue,
        reason: ClaimReleaseReason,
    ) -> Settlement {
        let settlement = self
            .release_unreached_claim(&AttemptClaim::of_claimed(claimed), due)
            .await;
        if settlement == Settlement::Written(WrittenEnd::ClaimReleased) {
            self.held_ends.telemetry().released(reason);
        }
        settlement
    }

    /// [`Self::release_unreached`] of the attempt of `claim`.
    #[compiled_once]
    async fn release_unreached_claim(&self, claim: &AttemptClaim, due: ReleaseDue) -> Settlement {
        let step = self
            .send_release(claim, move || async move {
                let released = release_unreached_attempt(
                    &self.pool,
                    self.log,
                    claim.task_run_id,
                    self.worker_id,
                    claim.claim_generation,
                    due,
                    NoticeDrain::Pump(&self.notice_pump),
                )
                .await?;
                Ok(match released {
                    ReleaseUnreachedAttemptOutcome::Released => ReleaseStep::Released,
                    ReleaseUnreachedAttemptOutcome::StopRequested => ReleaseStep::StopOwed,
                    ReleaseUnreachedAttemptOutcome::LostClaim => ReleaseStep::ClaimLost,
                    ReleaseUnreachedAttemptOutcome::TaskAbsent => ReleaseStep::TaskRunGone,
                })
            })
            .await;
        self.settle_release(claim, step).await
    }

    /// Releases the begun attempt of `claim`, whose body returned at a worker
    /// drain: the release records that the attempt began and that this worker
    /// released it.
    ///
    /// Settlements: as [`Self::release_unreached`], and `LeftToRecovery` when
    /// the row holds the claim and is not begun. No retry is used.
    async fn release_begun_at_drain(&self, claim: &AttemptClaim) -> Settlement {
        let step = self
            .send_release(claim, move || async move {
                let released = release_begun_attempt(
                    &self.pool,
                    self.log,
                    claim.task_run_id,
                    self.worker_id,
                    claim.claim_generation,
                    NoticeDrain::Pump(&self.notice_pump),
                )
                .await?;
                Ok(match released {
                    ReleaseBegunAttemptOutcome::Released => ReleaseStep::Released,
                    ReleaseBegunAttemptOutcome::StopRequested => ReleaseStep::StopOwed,
                    ReleaseBegunAttemptOutcome::LostClaim => ReleaseStep::ClaimLost,
                    ReleaseBegunAttemptOutcome::TaskAbsent => ReleaseStep::TaskRunGone,
                    ReleaseBegunAttemptOutcome::SourceStateConflict => ReleaseStep::OtherState,
                })
            })
            .await;
        self.settle_release(claim, step).await
    }

    /// The settlement of the release of `claim` that the sends gave as
    /// `step`; writes the end that a stop request owes, and logs what the
    /// release came to.
    async fn settle_release(
        &self,
        claim: &AttemptClaim,
        step: Result<ReleaseStep, ReleaseNotWritten>,
    ) -> Settlement {
        let release = match step {
            Ok(ReleaseStep::Released) => ClaimRelease::Released,
            Ok(ReleaseStep::ClaimLost) => ClaimRelease::ClaimLost,
            Ok(ReleaseStep::TaskRunGone) => ClaimRelease::TaskRunGone,
            Ok(ReleaseStep::OtherState) => ClaimRelease::OtherState,
            Ok(ReleaseStep::StopOwed) => ClaimRelease::StopRequested {
                end: self.write_stopped_at_stop_request(claim).await,
            },
            Err(not_written) => ClaimRelease::NotWritten(not_written),
        };
        log_claim_release(claim.task_run_id, claim.log, &release);
        release.settlement()
    }

    /// Sends the release of `claim` with `send` (one call of its statement)
    /// by the resend rule of the end path.
    async fn send_release<F, Fut>(
        &self,
        claim: &AttemptClaim,
        send: F,
    ) -> Result<ReleaseStep, ReleaseNotWritten>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<ReleaseStep, BrokerError>>,
    {
        let subject = EndSubject::TaskRun(claim.task_run_id);
        match write_held_statement(&self.held_ends, subject, send).await {
            HeldStatementWrite::Written(step) => Ok(step),
            HeldStatementWrite::Refused { error, sends } => Err(ReleaseNotWritten {
                end_of_sends: EndOfSends::RefusedForGood,
                cause: error.to_string(),
                sends,
            }),
            HeldStatementWrite::ReachedSelfStop { stop, sends } => Err(ReleaseNotWritten {
                end_of_sends: EndOfSends::HeldForSelfStop,
                cause: stop.to_string(),
                sends,
            }),
            HeldStatementWrite::StoreAtBound { stop, sends } => Err(ReleaseNotWritten {
                end_of_sends: EndOfSends::StoreAtBound,
                cause: stop.to_string(),
                sends,
            }),
        }
    }

    /// Hold `item` and send it by the resend rule of the end path, then map
    /// what the sends came to. A send that applied is read as
    /// `completed_requested` asks.
    async fn submit_item(
        &self,
        task: &ClaimedTask,
        item: EndTaskRunItem,
        completed_requested: bool,
    ) -> Settlement {
        let retry = RetryOfReplacedEnd::ByPolicyOf(task);
        let written = write_held_end_with(&self.batcher, &self.held_ends, item, retry).await;
        settlement_of(task, written, completed_requested)
    }
}

/// What one send of a release found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReleaseStep {
    /// The attempt went back to waiting.
    Released,
    /// A stop request holds the row: the end of the stop is owed.
    StopOwed,
    /// Another claim holds the row, or none.
    ClaimLost,
    /// The task run has no row.
    TaskRunGone,
    /// The claim holds the row in a state that the release does not take.
    OtherState,
}

/// The settlement of what the sends of a held end of the attempt of `task`
/// came to; every outcome but a written one is logged with the task and its
/// cause.
pub(crate) fn settlement_of(
    task: &ClaimedTask,
    written: HeldEndWrite,
    completed_requested: bool,
) -> Settlement {
    settlement_of_claim(&AttemptClaim::of_task(task), written, completed_requested)
}

/// [`settlement_of`] for the attempt of `claim`.
fn settlement_of_claim(
    claim: &AttemptClaim,
    written: HeldEndWrite,
    completed_requested: bool,
) -> Settlement {
    let task_id = claim.task_run_id;
    let log = claim.log;
    match written {
        HeldEndWrite::Written(outcome) => map_item_outcome(&outcome, completed_requested),
        // The end that took the place of the reported one is a failure.
        HeldEndWrite::ReplacementWritten(outcome) => map_item_outcome(&outcome, false),
        HeldEndWrite::Refused { error, sends, left } => {
            tracing::error!(
                task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                sends, ?left, error = %error,
                "the end write of task run {task_id} was refused ({error}); the row waits for recovery",
            );
            Settlement::WriteFailed
        }
        HeldEndWrite::ReachedSelfStop { stop, sends, left } => {
            tracing::error!(
                task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                sends, ?left, cause = %stop,
                "the end of task run {task_id} was not written within self_stop_after; the worker stops ({stop})",
            );
            Settlement::EndWriteSpanEnded(left)
        }
        HeldEndWrite::BatcherClosed { sends, left } => {
            tracing::warn!(
                task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                sends, ?left,
                "the end batcher closed before the end of task run {task_id} was written; the row waits for recovery",
            );
            Settlement::EndBatcherClosed(left)
        }
        HeldEndWrite::StoreAtBound { stop, sends, left } => {
            tracing::error!(
                task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                sends, ?left, cause = %stop,
                "the end of task run {task_id} was not held; the worker stops ({stop})",
            );
            Settlement::HeldEndsAtBound
        }
    }
}

fn map_item_outcome(outcome: &EndTaskRunItemOutcome, completed_requested: bool) -> Settlement {
    match outcome {
        EndTaskRunItemOutcome::Applied {
            next_attempt: Some(next),
            retry_due_at: Some(due),
            ..
        }
        | EndTaskRunItemOutcome::AlreadyApplied {
            next_attempt: Some(next),
            retry_due_at: Some(due),
            ..
        } => Settlement::Written(WrittenEnd::RetryScheduled {
            retry_count: i32::from(*next).saturating_sub(1),
            next_retry_at: *due,
        }),
        EndTaskRunItemOutcome::Applied {
            converted_to_result_too_large: true,
            ..
        } => Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed)),
        EndTaskRunItemOutcome::Applied { .. } | EndTaskRunItemOutcome::AlreadyApplied { .. } => {
            if completed_requested {
                Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
            } else {
                Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed))
            }
        }
        EndTaskRunItemOutcome::LostClaim { .. }
        | EndTaskRunItemOutcome::SourceStateConflict { .. }
        | EndTaskRunItemOutcome::TaskAbsent => Settlement::NotHeld,
        EndTaskRunItemOutcome::LeafNotMade { .. } | EndTaskRunItemOutcome::LeafGone { .. } => {
            Settlement::WriteFailed
        }
    }
}

#[cfg(test)]
mod unit_tests {
    use chrono::Utc;
    use uuid::Uuid;

    use super::*;
    use crate::worker::executor::protocol::{
        FailureDetail, ReportedResult, RunEnd, RunWorkflow, TaskTimeoutMicros,
    };
    use crate::worker::executor::slots::dispatch::{
        ReportedEnd, RetryFacts, TimeoutCancel, TimeoutSeen,
    };
    use perennial_core_model::core::task::execution::ExecutionMode;
    use perennial_core_model::core::trace_carrier::StoredTraceId;
    use perennial_core_model::events::{AttemptStart, RunTrace};

    fn sample_task() -> ClaimedTask {
        ClaimedTask {
            task_id: Uuid::new_v4(),
            tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(Uuid::new_v4()),
            key: perennial_core_store::broker::terminalization::RunKey::NotRead,
            operation_chain_root: Uuid::new_v4(),
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            task_name: "demo.task".to_owned(),
            queue_name: "default".to_owned(),
            claimed_at: Utc::now(),
            claim_generation: 1,
            begun_at: Utc::now(),
            retention_class_id: 1,
            origin: 1,
            execution: ExecutionMode::Isolated,
            workflow: RunWorkflow::NotInWorkflow,
            retry: RetryFacts {
                retry_count: 0,
                max_retries: 0,
            },
            options: perennial_core_model::core::task::retry::read_stored_options(None),
            trace: RunTrace::NoCarrier,
            trace_id: StoredTraceId::NoTraceId,
        }
    }

    #[test]
    fn reads_ok_result_envelope_into_completed_bytes() {
        let task = sample_task();
        let envelope =
            ReportedResult::of_envelope_text(r#"{"__h_task_result__":true,"ok":42,"err":null}"#);
        let read = read_attempt_end(
            &task,
            AttemptEnd::Result {
                result: envelope,
                start: AttemptStart::Reported {
                    started_at: task.begun_at,
                },
            },
            &PayloadPolicy::default(),
        );
        assert_eq!(
            read,
            ReadEnd::Completed {
                value: perennial_core_model::core::value_codec::PlainStoredValue::of_plain(b"42"),
            }
        );
    }

    /// The end that a child reports for a body that returned at a worker
    /// drain is the release of the begun attempt: no completion, no failure,
    /// and no retry decision.
    #[test]
    fn reads_the_end_of_a_body_that_returned_at_a_drain_as_a_release() {
        let task = sample_task();
        let start = AttemptStart::Reported {
            started_at: task.begun_at,
        };
        let reported = AttemptEnd::reported(RunEnd::StoppedAtDrain, start);
        let ReportedEnd::Attempt(end) = reported else {
            panic!("a drain stop is the end of an attempt, not a seat defect");
        };
        assert_eq!(end, AttemptEnd::ReleasedAtDrain { start });
        assert_eq!(
            read_attempt_end(&task, end, &PayloadPolicy::default()),
            ReadEnd::ReleasedAtDrain
        );
    }

    #[test]
    fn reads_a_timeout_end_into_a_failed_record() {
        let task = sample_task();
        let timeout_read = read_attempt_end(
            &task,
            AttemptEnd::TimedOut {
                timeout: TaskTimeoutMicros::new(1_500_000).unwrap(),
                retry: RetryPlacement::Isolated,
                cancel: TimeoutCancel::NoSignal,
                seen: TimeoutSeen::AtKill,
            },
            &PayloadPolicy::default(),
        );
        match timeout_read {
            ReadEnd::Failed {
                seat_end,
                error_code,
                retry_placement,
                ..
            } => {
                assert_eq!(seat_end, SeatEndCode::TimeLimitAloneInOwnCode);
                assert_eq!(error_code, "TASK_TIMEOUT");
                assert_eq!(retry_placement, RetryPlacement::Isolated);
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[test]
    fn maps_leaf_not_made_and_leaf_gone_to_write_failed() {
        assert_eq!(
            map_item_outcome(
                &EndTaskRunItemOutcome::LeafNotMade {
                    leaf_name: "perennial_task_run_ends_c1_20260101".to_owned(),
                },
                true,
            ),
            Settlement::WriteFailed
        );
        assert_eq!(
            map_item_outcome(
                &EndTaskRunItemOutcome::LeafGone {
                    leaf_name: "perennial_task_run_ends_c1_20200101".to_owned(),
                },
                false,
            ),
            Settlement::WriteFailed
        );
    }
}
