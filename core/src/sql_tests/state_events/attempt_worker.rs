//! A worker of a walk: the production calls that it makes for the attempt of a
//! task run, what they answer, and what the worker knows of its claims.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::task_table::{EndOfBody, Release, Stop, TaskAnswer};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode, TASK_CANCELLED_CODE};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::lifecycle::attempt::AttemptFence;
use perennial_core_store::broker::claims::{
    begin_attempt_batch, claim_attempts, read_task_run_inputs, release_attempt,
    release_attempt_to_isolated_route, release_begun_attempt, release_unreached_attempt,
    renew_attempt_leases, BeginAttemptItem, BeginAttemptOutcome, ClaimAttemptsRequest,
    ClaimRouteInput, ReleaseAttemptOutcome, ReleaseBegunAttemptOutcome, ReleaseDue,
    ReleaseUnreachedAttemptOutcome, SkippedTaskNameIds, TaskRunInputKey,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::terminalization::{
    end_task_run, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_worker::worker::recovery::{
    reap_unreaped_workers, ReapWorkersOptions, TaskEndDeadWorkerReleaser,
};

/// A declared error that the retry policy of a task of a walk names.
pub(super) const RETRIED_CODE: &str = "WALK_FAILED_FOR_NOW";
/// A declared error that no retry policy names.
pub(super) const FINAL_CODE: &str = "WALK_FAILED";
/// The delay of a retry, and of a claim that goes back for later: longer than
/// two minutes and shorter than twenty, which the clock of a walk moves.
pub(super) const A_DELAY: Duration = Duration::from_secs(A_DELAY_SECONDS);
const A_DELAY_SECONDS: u64 = 10 * 60;

/// The claim generations come from a sequence that starts at 1, so no claim has
/// this one.
const GENERATION_OF_NO_CLAIM: i64 = 0;
/// `perennial_task_runs.origin` of a plain send and of a step.
const ORIGIN_SEND: i16 = 1;
const ORIGIN_STEP: i16 = 4;

/// What a worker knows of its claims of one run.
#[derive(Debug, Clone)]
pub(super) struct ClaimsOfTheWorker {
    /// The claim that it holds.
    held: Option<BeginAttemptItem>,
    /// The claim whose end it wrote last.
    ended: Option<BeginAttemptItem>,
    /// The claim that it lost last. Before the first one: a claim that nobody
    /// ever had.
    lost: BeginAttemptItem,
}

impl ClaimsOfTheWorker {
    /// A worker that never had a claim of `run`: a step of the workflow run
    /// `owner`, or a send, which has no owner.
    pub(super) fn none_of(run: Uuid, owner: Option<Uuid>, retention_class_id: i16) -> Self {
        let origin = match owner {
            Some(_) => ORIGIN_STEP,
            None => ORIGIN_SEND,
        };
        Self {
            held: None,
            ended: None,
            lost: BeginAttemptItem {
                task_run_id: run,
                claim_generation: GENERATION_OF_NO_CLAIM,
                retention_class_id,
                origin,
                attempt: 1,
                deadline: None,
                deadline_scope: None,
                workflow_run_id: owner,
                run_limit_id: None,
                limit_key_digest: None,
            },
        }
    }

    pub(super) fn takes(&mut self, claim: BeginAttemptItem) {
        self.held = Some(claim);
    }

    /// The claim that the worker holds is gone.
    pub(super) fn loses(&mut self) {
        if let Some(claim) = self.held.take() {
            self.lost = claim;
        }
    }

    /// The worker wrote the end of the claim that it holds.
    pub(super) fn ends(&mut self) {
        if let Some(claim) = self.held.take() {
            self.ended = Some(claim);
        }
    }

    pub(super) fn held_or_lost(&self) -> &BeginAttemptItem {
        self.held.as_ref().unwrap_or(&self.lost)
    }

    pub(super) fn held_or_ended(&self) -> &BeginAttemptItem {
        self.held
            .as_ref()
            .or(self.ended.as_ref())
            .unwrap_or(&self.lost)
    }

    pub(super) const fn lost(&self) -> &BeginAttemptItem {
        &self.lost
    }
}

/// A registered worker that claims from `routes`.
pub(super) struct AttemptWorker {
    pub(super) pool: Arc<CorePool>,
    pub(super) id: i32,
    pub(super) routes: Vec<ClaimRouteInput>,
    pub(super) lease: Duration,
    /// The tasks whose runs it leaves to other workers.
    pub(super) skipped_tasks: SkippedTaskNameIds,
}

impl AttemptWorker {
    /// Claims the next due run, and reads what a worker reads before its begin.
    /// `None`: no run is due.
    pub(super) async fn claim_next(&self) -> Option<BeginAttemptItem> {
        let request = ClaimAttemptsRequest {
            registration: registration_of(&self.pool, self.id).await,
            routes: self.routes.clone(),
            limit: ClaimLimit::from_constant(1),
            lease: self.lease,
            skipped_task_name_ids: self.skipped_tasks.clone(),
            runs_held_by_worker: Vec::new(),
        };
        let taken = Box::pin(claim_attempts(&self.pool, StatementLog::Off, &request))
            .await
            .expect("the claim")
            .claimed;
        let claimed = taken.into_iter().next()?;
        let key = TaskRunInputKey::of_claimed(&claimed);
        let inputs = Box::pin(read_task_run_inputs(&self.pool, StatementLog::Off, &[key]))
            .await
            .expect("the input of the run");
        let input = &inputs.found[&claimed.task_run_id];
        Some(BeginAttemptItem::from_claimed(
            &claimed,
            input.deadline_scope,
        ))
    }

    pub(super) async fn begins(&self, claim: &BeginAttemptItem) -> TaskAnswer {
        let begun = Box::pin(begin_attempt_batch(
            &self.pool,
            StatementLog::Off,
            self.id,
            std::slice::from_ref(claim),
            NoticeDrain::LeaveInOutbox,
        ))
        .await
        .expect("the begin");
        match begun.outcomes.get(&claim.task_run_id) {
            Some(outcome) => answer_of_begin(outcome),
            None => panic!("the begin has no outcome: {:?}", begun.unbegun),
        }
    }

    /// Writes the end of the attempt of `claim`, whose body gives `body`.
    pub(super) async fn ends(
        &self,
        claim: &BeginAttemptItem,
        body: EndOfBody,
        told_to_stop: Stop,
    ) -> TaskAnswer {
        let item = end_item(self.id, claim, body, told_to_stop);
        let outcome = Box::pin(end_task_run(
            &self.pool,
            StatementLog::Off,
            None,
            &item,
            EndBatchOptions::default(),
            None,
        ))
        .await
        .expect("the end");
        match outcome {
            EndTaskRunItemOutcome::Applied {
                next_attempt: None, ..
            } => TaskAnswer::Applied,
            EndTaskRunItemOutcome::Applied {
                next_attempt: Some(_),
                ..
            } => TaskAnswer::AppliedWithRetry,
            EndTaskRunItemOutcome::AlreadyApplied {
                next_attempt: None, ..
            } => TaskAnswer::AlreadyApplied,
            EndTaskRunItemOutcome::AlreadyApplied {
                next_attempt: Some(_),
                ..
            } => TaskAnswer::AlreadyAppliedWithRetry,
            EndTaskRunItemOutcome::LostClaim { .. } => TaskAnswer::LostClaim,
            EndTaskRunItemOutcome::SourceStateConflict { .. } => TaskAnswer::StateConflict,
            other @ (EndTaskRunItemOutcome::TaskAbsent
            | EndTaskRunItemOutcome::LeafNotMade { .. }
            | EndTaskRunItemOutcome::LeafGone { .. }) => panic!("the end gives {other:?}"),
        }
    }

    pub(super) async fn releases(&self, claim: &BeginAttemptItem, release: Release) -> TaskAnswer {
        match release {
            Release::NoBody => self.releases_for_later(claim).await,
            Release::ToIsolatedRoute => self.releases_to_isolated_route(claim).await,
            Release::Unreached => self.releases_unreached(claim, ReleaseDue::AtOnce).await,
            Release::UnreachedDueLater => {
                self.releases_unreached(claim, ReleaseDue::After(A_DELAY))
                    .await
            }
            Release::AtDrain => self.releases_at_drain(claim).await,
        }
    }

    async fn releases_for_later(&self, claim: &BeginAttemptItem) -> TaskAnswer {
        let outcome = Box::pin(release_attempt(
            &self.pool,
            StatementLog::Off,
            claim.task_run_id,
            self.id,
            claim.claim_generation,
            Some(A_DELAY),
            NoticeDrain::LeaveInOutbox,
        ))
        .await
        .expect("the release with a delay");
        answer_of_release(outcome)
    }

    async fn releases_to_isolated_route(&self, claim: &BeginAttemptItem) -> TaskAnswer {
        let outcome = Box::pin(release_attempt_to_isolated_route(
            &self.pool,
            StatementLog::Off,
            claim.task_run_id,
            self.id,
            claim.claim_generation,
            NoticeDrain::LeaveInOutbox,
        ))
        .await
        .expect("the release to the isolated route");
        answer_of_release(outcome)
    }

    async fn releases_unreached(&self, claim: &BeginAttemptItem, due: ReleaseDue) -> TaskAnswer {
        let outcome = Box::pin(release_unreached_attempt(
            &self.pool,
            StatementLog::Off,
            claim.task_run_id,
            self.id,
            claim.claim_generation,
            due,
            NoticeDrain::LeaveInOutbox,
        ))
        .await
        .expect("the release of an attempt that no child took");
        match outcome {
            ReleaseUnreachedAttemptOutcome::Released => TaskAnswer::Released,
            ReleaseUnreachedAttemptOutcome::StopRequested => TaskAnswer::StopIsRequested,
            ReleaseUnreachedAttemptOutcome::LostClaim => TaskAnswer::LostClaim,
            ReleaseUnreachedAttemptOutcome::TaskAbsent => TaskAnswer::TaskAbsent,
        }
    }

    async fn releases_at_drain(&self, claim: &BeginAttemptItem) -> TaskAnswer {
        let outcome = Box::pin(release_begun_attempt(
            &self.pool,
            StatementLog::Off,
            claim.task_run_id,
            self.id,
            claim.claim_generation,
            NoticeDrain::LeaveInOutbox,
        ))
        .await
        .expect("the release at a drain");
        match outcome {
            ReleaseBegunAttemptOutcome::Released => TaskAnswer::Released,
            ReleaseBegunAttemptOutcome::StopRequested => TaskAnswer::StopIsRequested,
            ReleaseBegunAttemptOutcome::SourceStateConflict => TaskAnswer::StateConflict,
            ReleaseBegunAttemptOutcome::LostClaim => TaskAnswer::LostClaim,
            ReleaseBegunAttemptOutcome::TaskAbsent => TaskAnswer::TaskAbsent,
        }
    }

    pub(super) async fn renews(&self, claim: &BeginAttemptItem) -> TaskAnswer {
        let renewed = Box::pin(renew_attempt_leases(
            &self.pool,
            StatementLog::Off,
            self.id,
            &[(claim.task_run_id, claim.claim_generation)],
            self.lease,
        ))
        .await
        .expect("the renewal");
        match renewed {
            0 => TaskAnswer::NotRenewed,
            1 => TaskAnswer::Renewed,
            more => panic!("the renewal of one lease renews {more}"),
        }
    }

    /// The worker is declared dead, and the recovery takes its work back. Then
    /// it runs again under its id: the walk has one worker for its runs.
    pub(super) async fn dies(
        &self,
        client: &Client,
        releaser: &TaskEndDeadWorkerReleaser,
    ) -> TaskAnswer {
        let _one_row = client
            .execute(
                "UPDATE perennial.perennial_workers \
                 SET dead_at = greatest(perennial.perennial_now(), alive_at) WHERE worker_id = $1",
                &[&self.id],
            )
            .await
            .expect("declare the worker dead");
        let report = Box::pin(reap_unreaped_workers(
            &self.pool,
            StatementLog::Off,
            ReapWorkersOptions::default(),
            Some(releaser),
        ))
        .await
        .expect("the reap of the worker");
        assert_eq!(report.total_reaped_workers(), 1, "{report:?}");
        revive_the_workers(client).await;
        let took = (
            report.total_claimed_attempts_released(),
            report.total_begun_attempts_handled(),
        );
        match took {
            (0, 0) => TaskAnswer::ReapedNothing,
            (1, 0) => TaskAnswer::ReapedAClaim,
            (0, 1) => TaskAnswer::ReapedAnAttempt,
            (claims, attempts) => panic!("the reap takes {claims} claims, {attempts} attempts"),
        }
    }
}

/// Each worker that was declared dead runs again under its id.
pub(super) async fn revive_the_workers(client: &Client) {
    client
        .batch_execute("UPDATE perennial.perennial_workers SET dead_at = NULL, reaped_at = NULL")
        .await
        .expect("revive the workers");
}

/// The end that `worker` writes for the attempt of `claim`, whose body gives
/// `body`. The worker asks for a retry of each failure that the policy names;
/// the end refuses it when no attempt is left.
fn end_item(
    worker: i32,
    claim: &BeginAttemptItem,
    body: EndOfBody,
    told_to_stop: Stop,
) -> EndTaskRunItem {
    let class = claim.retention_class_id;
    let fence = AttemptFence {
        task_run_id: claim.task_run_id,
        claim_generation: claim.claim_generation,
        worker_id: worker,
        attempt: claim.attempt,
    };
    let failed = |seat_end, code: &str, retry| {
        EndTaskRunItem::worker_failed(fence, class, seat_end, None, code, None, None, retry)
    };
    match (body, told_to_stop) {
        (EndOfBody::Completes, _) => {
            EndTaskRunItem::worker_completed(fence, class, Some(b"1".to_vec()))
        }
        (EndOfBody::Fails, Stop::NotRequested) => failed(SeatEndCode::BodyEnded, FINAL_CODE, None),
        (EndOfBody::Fails, Stop::Requested) => {
            failed(SeatEndCode::StoppedAtStopRequest, TASK_CANCELLED_CODE, None)
        }
        (EndOfBody::FailsForNow, _) => {
            let retry = EndTaskRunRetry {
                delay: A_DELAY,
                retry_route_id: None,
                next_suspect_count: None,
            };
            failed(SeatEndCode::BodyEnded, RETRIED_CODE, Some(retry))
        }
    }
}

fn answer_of_begin(outcome: &BeginAttemptOutcome) -> TaskAnswer {
    match outcome {
        BeginAttemptOutcome::Begun { .. } => TaskAnswer::Begun,
        BeginAttemptOutcome::AlreadyBegun {
            stop_requested: None,
            ..
        } => TaskAnswer::AlreadyBegun,
        BeginAttemptOutcome::AlreadyBegun {
            stop_requested: Some(_),
            ..
        } => TaskAnswer::AlreadyBegunAndStopping,
        BeginAttemptOutcome::LostClaim => TaskAnswer::LostClaim,
        BeginAttemptOutcome::AlreadyEnded { .. } => TaskAnswer::AlreadyEnded,
        BeginAttemptOutcome::LeaseExpired => TaskAnswer::LeaseExpired,
        BeginAttemptOutcome::DeadlinePassed { .. } => TaskAnswer::DeadlinePassed,
        BeginAttemptOutcome::RunPaused => TaskAnswer::OwnerIsPaused,
        BeginAttemptOutcome::RunQuarantined => TaskAnswer::OwnerIsQuarantined,
        BeginAttemptOutcome::RunEnding { .. } => TaskAnswer::OwnerIsEnding,
        other @ (BeginAttemptOutcome::SourceStateConflict
        | BeginAttemptOutcome::TaskAbsent
        | BeginAttemptOutcome::MissingLeaf { .. }
        | BeginAttemptOutcome::NotDue { .. }) => panic!("the begin gives {other:?}"),
    }
}

const fn answer_of_release(outcome: ReleaseAttemptOutcome) -> TaskAnswer {
    match outcome {
        ReleaseAttemptOutcome::Released => TaskAnswer::Released,
        ReleaseAttemptOutcome::SourceStateConflict => TaskAnswer::StateConflict,
        ReleaseAttemptOutcome::LostClaim => TaskAnswer::LostClaim,
        ReleaseAttemptOutcome::TaskAbsent => TaskAnswer::TaskAbsent,
    }
}

/// The stored options of a task whose policy retries [`RETRIED_CODE`] and the
/// loss of the worker once, after [`A_DELAY`].
pub(super) fn options_with_one_retry() -> Vec<u8> {
    let lost_code = BuiltInCode::AttemptLostWithWorker.as_str();
    serde_json::json!({
        "retry_policy": {
            "max_retries": 1,
            "intervals_micros": [A_DELAY_SECONDS * 1_000_000],
            "backoff_strategy": "fixed",
            "jitter_percent": 0,
            "max_delay_micros": null,
            "retry_for": [RETRIED_CODE, lost_code],
        },
        "good_until": null,
        "timeout_micros": null,
        "execution": "SHARED_ASYNC",
        "cancel_grace_micros": 1_000_000,
    })
    .to_string()
    .into_bytes()
}
