//! 0.9.0 worker coordinator wiring claim -> parent batch begin -> child
//! probation & draining FSM -> live output / published values -> unified
//! 64-item end batch -> dead-worker recovery & task maintenance passes.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant as StdInstant};

use chrono::Utc;
use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::claims::{ClaimAttemptsRequest, ClaimRouteInput};
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::pools::OpenPools;
use crate::broker::registries::ExecutionMode;
use crate::broker::terminalization::{
    EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome, EndTaskRunRetry,
};
use crate::catalog::{BuiltInCode, SeatEndCode};
use crate::core::lifecycle::{decide_solo_probation, AttemptFence, ExitFacts};
use crate::core::task::options::RetryConfig;
use crate::core::value_codec::ValueCodec;
use crate::db::CorePool;
use crate::worker::claim_pass::{
    run_claim_and_begin_pass, PreparedBegunAttempt, RegisteredTaskBodies,
};
use crate::worker::claim_skips::LearnedSkips;
use crate::worker::draining_child::{
    DrainingAction, DrainingChildConfig, DrainingChildFsm, OccupantNotFound,
};
use crate::worker::finalize_batch::{
    CloseReport, CoreEndBatchWriter, EndBatchWriteError, FinalizeBatcher, RowBatching,
    RowNotWritten, SubmitOutcome, FINALIZE_BATCH_CLOSE_TIMEOUT,
};
use crate::worker::probation::{
    classify_child_exit, record_child_process_incident, ChildExitTrigger, ChildOccupantFacts,
    ProbationError, ProbationTracker, RecordedIncident,
};
use crate::worker::reconnect_flush::LockRegains;
use crate::worker::recovery::{
    run_reaper_pass, OwnerDeathTracker, ReaperPassError, ReaperPassOptions, ReaperPassReport,
    TaskEndDeadWorkerReleaser,
};
use crate::worker::retry::{evaluate_retry_config, RetryConfigDecision};

/// Configuration for constructing a [`WorkerCoordinator`].
#[derive(Debug, Clone)]
pub struct WorkerCoordinatorConfig {
    pub worker_id: i32,
    pub routes: Vec<ClaimRouteInput>,
    /// Mapping from `queue_id` to its `ISOLATED` claim `route_id` for solo-at-once probation.
    pub isolated_routes: HashMap<i16, i32>,
    pub registered_bodies: RegisteredTaskBodies,
    pub claim_limit: usize,
    pub claim_lease: Duration,
    pub end_batch_flushers: NonZeroUsize,
    pub end_batch_queue_capacity: usize,
    pub end_batch_options: EndBatchOptions,
    pub end_write_span: Duration,
    pub owner_death_span: Duration,
    pub reaper_options: ReaperPassOptions,
}

/// Dispatchable attempt returned by [`WorkerCoordinator::run_claim_turn`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchableAttempt {
    pub attempt: PreparedBegunAttempt,
    /// True when the attempt must run alone in a fresh isolated child
    /// (`occupants_done == 0`), e.g. code-16 fresh confirmation or final try.
    pub requires_fresh_isolated_process: bool,
}

/// Outcome of one [`WorkerCoordinator::run_claim_turn`] execution.
#[derive(Debug, Clone, Default)]
pub struct WorkerClaimTurn {
    pub ready_to_dispatch: Vec<DispatchableAttempt>,
    pub erased_input_settled: Vec<(Uuid, SubmitOutcome)>,
    pub stopped_before_launch_settled: Vec<(Uuid, SubmitOutcome)>,
    pub missing_body_task_name_ids: Vec<i32>,
    pub codec_refused_task_run_ids: Vec<Uuid>,
    pub missing_leaf_task_run_ids: Vec<(Uuid, String)>,
    pub worker_live: bool,
    pub cut_at_stop: bool,
}

/// Outcome of settling a dead or killed child process via
/// [`WorkerCoordinator::settle_child_exit`].
#[derive(Debug, Clone)]
pub struct ChildExitSettlement {
    pub outcomes: Vec<(Uuid, SubmitOutcome)>,
    pub incident: Option<RecordedIncident>,
}

/// Errors returned by [`WorkerCoordinator`] operations.
#[derive(Debug, thiserror::Error)]
pub enum WorkerCoordinatorError {
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Probation(#[from] ProbationError),
    #[error(transparent)]
    Reaper(#[from] ReaperPassError),
    #[error("invalid attempt fence for task_run_id {task_run_id}: {detail}")]
    InvalidFence { task_run_id: Uuid, detail: String },
    #[error("end write failed for task_run_id {task_run_id}: {error}")]
    EndWriteFailed {
        task_run_id: Uuid,
        error: EndBatchWriteError,
    },
    #[error("end write not sent for task_run_id {task_run_id}: {reason:?}")]
    EndNotWritten {
        task_run_id: Uuid,
        reason: RowNotWritten,
    },
}

/// Cohesive 0.9.0 worker parent coordinator wiring claim -> parent batch begin
/// -> probation & draining child FSM -> unified 64-item end batch -> recovery.
pub struct WorkerCoordinator {
    worker_id: i32,
    main_pool: Arc<CorePool>,
    session_pool: Arc<CorePool>,
    log: StatementLog,
    codec: Option<Arc<dyn ValueCodec>>,
    notice_pump: Option<Arc<OpenPools>>,
    routes: Vec<ClaimRouteInput>,
    isolated_routes: HashMap<i16, i32>,
    registered_bodies: RegisteredTaskBodies,
    claim_limit: usize,
    claim_lease: Duration,
    end_write_span: Duration,
    batcher: FinalizeBatcher<CoreEndBatchWriter>,
    releaser: TaskEndDeadWorkerReleaser,
    learned_skips: Mutex<LearnedSkips>,
    probation: Mutex<ProbationTracker>,
    draining_children: Mutex<HashMap<i32, DrainingChildFsm>>,
    death_tracker: Mutex<OwnerDeathTracker>,
    reaper_options: ReaperPassOptions,
}

impl WorkerCoordinator {
    /// Creates a new [`WorkerCoordinator`] backed by a unified 64-item
    /// [`FinalizeBatcher`] and [`TaskEndDeadWorkerReleaser`].
    pub fn new(
        main_pool: Arc<CorePool>,
        session_pool: Arc<CorePool>,
        log: StatementLog,
        codec: Option<Arc<dyn ValueCodec>>,
        notice_pump: Option<Arc<OpenPools>>,
        config: WorkerCoordinatorConfig,
    ) -> Self {
        let regains = LockRegains::new();
        let writer = CoreEndBatchWriter::new(
            Arc::clone(&main_pool),
            log,
            codec.clone(),
            config.end_batch_options,
            notice_pump.clone(),
        );
        let batcher = FinalizeBatcher::new(
            writer,
            config.end_batch_flushers,
            config.end_batch_queue_capacity,
            regains,
        );
        let releaser = TaskEndDeadWorkerReleaser::new(notice_pump.clone());

        Self {
            worker_id: config.worker_id,
            main_pool,
            session_pool,
            log,
            codec,
            notice_pump,
            routes: config.routes,
            isolated_routes: config.isolated_routes,
            registered_bodies: config.registered_bodies,
            claim_limit: config.claim_limit.max(1),
            claim_lease: config.claim_lease,
            end_write_span: config.end_write_span,
            batcher,
            releaser,
            learned_skips: Mutex::new(LearnedSkips::new()),
            probation: Mutex::new(ProbationTracker::new()),
            draining_children: Mutex::new(HashMap::new()),
            death_tracker: Mutex::new(OwnerDeathTracker::new(config.owner_death_span)),
            reaper_options: config.reaper_options,
        }
    }

    pub const fn worker_id(&self) -> i32 {
        self.worker_id
    }

    pub fn batcher(&self) -> &FinalizeBatcher<CoreEndBatchWriter> {
        &self.batcher
    }

    /// Notes that beat liveness recovered after a transient outage, activating
    /// the [`crate::worker::reconnect_flush::RECONNECT_RAMP`] on the end batcher.
    pub fn note_liveness_regained(&self) {
        self.batcher.regains().note();
    }

    /// Registers a child process FSM keyed by OS `pid`.
    pub fn register_child(&self, pid: i32, config: DrainingChildConfig, booted_at: StdInstant) {
        let mut children = self
            .draining_children
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        children.insert(pid, DrainingChildFsm::new(config, booted_at));
    }

    /// Places an active occupant onto a tracked child process FSM.
    pub fn place_child_occupant(
        &self,
        pid: i32,
        occupant: ChildOccupantFacts,
    ) -> Result<(), crate::worker::draining_child::DispatchRefused> {
        let mut children = self
            .draining_children
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(fsm) = children.get_mut(&pid) else {
            return Err(crate::worker::draining_child::DispatchRefused::NoFreeSeats);
        };
        fsm.place_occupant(occupant)
    }

    /// Marks an occupant on child `pid` as stuck, driving `Serving -> Draining`
    /// and returning any immediate [`DrainingAction`]s (replacement spawn / kill).
    pub fn mark_child_occupant_stuck(
        &self,
        pid: i32,
        task_run_id: Uuid,
        now: StdInstant,
    ) -> Result<Vec<DrainingAction>, OccupantNotFound> {
        let mut children = self
            .draining_children
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(fsm) = children.get_mut(&pid) else {
            return Err(OccupantNotFound { task_run_id });
        };
        fsm.mark_occupant_stuck(task_run_id, now)
    }

    /// Advances all tracked draining child FSMs at `now`, returning `(pid, actions)`
    /// for every child that emitted timer-driven actions (`max_drain_time` kill,
    /// `KilledExitNotSeen` transition, or lease-bound release).
    pub fn tick_draining_children(&self, now: StdInstant) -> Vec<(i32, Vec<DrainingAction>)> {
        let mut children = self
            .draining_children
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut out = Vec::new();
        for (&pid, fsm) in children.iter_mut() {
            let actions = fsm.tick(now);
            if !actions.is_empty() {
                out.push((pid, actions));
            }
        }
        out
    }

    /// Executes one claim -> missing-body check -> pre-begin input decode ->
    /// parent batch begin pass, immediately finalizing erased-input and
    /// stopped-before-launch attempts through the unified 64-item end batcher.
    pub async fn run_claim_turn(
        &self,
        stop: &CancellationToken,
    ) -> Result<WorkerClaimTurn, WorkerCoordinatorError> {
        let now_tokio = TokioInstant::now();
        let skipped = {
            let mut skips = self
                .learned_skips
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            skips.current(now_tokio)
        };

        let request = ClaimAttemptsRequest {
            worker_id: self.worker_id,
            routes: self.routes.clone(),
            limit: self.claim_limit,
            lease: self.claim_lease,
            skipped_task_name_ids: skipped,
        };

        let pass = run_claim_and_begin_pass(
            &self.main_pool,
            self.log,
            &request,
            &self.registered_bodies,
            self.codec.as_deref(),
            self.notice_pump.as_ref(),
            stop,
        )
        .await?;

        if !pass.missing_body_task_name_ids.is_empty() {
            let mut skips = self
                .learned_skips
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let _ =
                skips.learn_missing_bodies(&pass.missing_body_task_name_ids, TokioInstant::now());
        }

        // Immediately finalize erased-input attempts (ended_how = 23, non-retryable).
        let mut erased_input_settled = Vec::with_capacity(pass.erased_input_begun.len());
        for attempt in pass.erased_input_begun {
            let fence = attempt_fence_of(&attempt)?;
            let item = EndTaskRunItem::worker_failed(
                fence,
                attempt.retention_class_id,
                SeatEndCode::StoredInputUnreadable,
                None,
                BuiltInCode::StoredInputUnreadable.as_str(),
                Some("stored task input was erased before execution".to_owned()),
                None,
                None,
            );
            let out = self
                .batcher
                .submit(
                    item,
                    TokioInstant::now() + self.end_write_span,
                    RowBatching::Batchable,
                )
                .await;
            erased_input_settled.push((attempt.task_run_id, out));
        }

        // Immediately finalize attempts already in state = 5 before child launch.
        let mut stopped_before_launch_settled =
            Vec::with_capacity(pass.stopped_before_launch.len());
        for attempt in pass.stopped_before_launch {
            let fence = attempt_fence_of(&attempt)?;
            let item = EndTaskRunItem::worker_failed(
                fence,
                attempt.retention_class_id,
                SeatEndCode::StoppedAtStopRequest,
                None,
                "TASK_CANCELLED",
                None,
                None,
                None,
            );
            let out = self
                .batcher
                .submit(
                    item,
                    TokioInstant::now() + self.end_write_span,
                    RowBatching::Batchable,
                )
                .await;
            stopped_before_launch_settled.push((attempt.task_run_id, out));
        }

        // Tag each dispatchable attempt with whether probation requires a fresh isolated child.
        let ready_to_dispatch = {
            let probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            pass.ready_to_dispatch
                .into_iter()
                .map(|attempt| {
                    let requires_fresh = probation.requires_fresh_process(
                        attempt.task_run_id,
                        attempt.attempt,
                        attempt.max_attempts,
                    );
                    DispatchableAttempt {
                        attempt,
                        requires_fresh_isolated_process: requires_fresh,
                    }
                })
                .collect()
        };

        Ok(WorkerClaimTurn {
            ready_to_dispatch,
            erased_input_settled,
            stopped_before_launch_settled,
            missing_body_task_name_ids: pass.missing_body_task_name_ids,
            codec_refused_task_run_ids: pass.codec_refused_task_run_ids,
            missing_leaf_task_run_ids: pass.missing_leaf_task_run_ids,
            worker_live: pass.worker_live,
            cut_at_stop: pass.cut_at_stop,
        })
    }

    /// Settles a completed attempt through the unified 64-item end batcher and
    /// clears any probation entry for the task run.
    pub async fn settle_completed(
        &self,
        attempt: &PreparedBegunAttempt,
        plain_result: Option<Vec<u8>>,
    ) -> Result<EndTaskRunItemOutcome, WorkerCoordinatorError> {
        let fence = attempt_fence_of(attempt)?;
        let item =
            EndTaskRunItem::worker_completed(fence, attempt.retention_class_id, plain_result)
                .with_codec_root(attempt.rerun_root_task_run_id);

        let outcome = self.submit_checked(attempt.task_run_id, item).await?;
        if outcome.is_applied_or_already() {
            let mut probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            probation.clear_terminal(attempt.task_run_id);
        }
        Ok(outcome)
    }

    /// Evaluates retry admission (`RetryConfig`) and solo-at-once probation, then
    /// settles a failed attempt through the unified 64-item end batcher.
    #[allow(clippy::too_many_arguments)]
    pub async fn settle_failed(
        &self,
        attempt: &PreparedBegunAttempt,
        seat_end: SeatEndCode,
        exit_facts: Option<ExitFacts>,
        error_code: impl Into<String>,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
        retry_config: &RetryConfig,
        retry_after: Option<Duration>,
    ) -> Result<EndTaskRunItemOutcome, WorkerCoordinatorError> {
        let fence = attempt_fence_of(attempt)?;
        let error_code = error_code.into();
        let current_suspect = u8::try_from(attempt.suspect_count.max(0)).unwrap_or(0);
        let probation_decision = decide_solo_probation(current_suspect, seat_end);

        let retry = match evaluate_retry_config(
            retry_config,
            attempt.attempt,
            attempt.max_attempts,
            seat_end,
            &error_code,
            retry_after,
            Utc::now(),
            attempt.deadline,
        ) {
            RetryConfigDecision::Retry { delay, .. } => {
                let retry_route_id = if probation_decision.uses_isolated_route() {
                    self.isolated_routes.get(&attempt.queue_id).copied()
                } else {
                    None
                };
                Some(EndTaskRunRetry {
                    delay,
                    retry_route_id,
                    next_suspect_count: Some(i16::from(probation_decision.next_suspect_count())),
                })
            }
            RetryConfigDecision::Terminal(_) => None,
        };

        let item = EndTaskRunItem::worker_failed(
            fence,
            attempt.retention_class_id,
            seat_end,
            exit_facts,
            error_code,
            error_message,
            error_data,
            retry,
        )
        .with_codec_root(attempt.rerun_root_task_run_id);

        let outcome = self.submit_checked(attempt.task_run_id, item).await?;
        if !outcome.is_retry() && outcome.is_applied_or_already() {
            let mut probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            probation.clear_terminal(attempt.task_run_id);
        } else if seat_end == SeatEndCode::BodyEnded {
            let mut probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let _ = probation.record_clean_solo_outcome(attempt.task_run_id);
        }
        Ok(outcome)
    }

    /// Classifies a dead/killed child process under solo-at-once probation,
    /// persists `horsies_child_process_incidents` when `>= 2` shared suspects
    /// died unexpectedly, updates [`ProbationTracker`], and submits every
    /// occupant's end/retry concurrently into the unified 64-item end batcher.
    pub async fn settle_child_exit(
        &self,
        execution_mode: ExecutionMode,
        occupants_done: u64,
        trigger: ChildExitTrigger,
        occupants: &[ChildOccupantFacts],
        attempts_by_id: &HashMap<Uuid, PreparedBegunAttempt>,
        retry_configs: &HashMap<Uuid, RetryConfig>,
    ) -> Result<ChildExitSettlement, WorkerCoordinatorError> {
        let classification =
            classify_child_exit(execution_mode, occupants_done, trigger, occupants);

        let incident = match &classification.incident {
            Some(draft) => Some(
                record_child_process_incident(&self.main_pool, self.log, self.worker_id, draft)
                    .await?,
            ),
            None => None,
        };

        {
            let mut probation = self
                .probation
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for verdict in &classification.verdicts {
                probation.record_verdict(verdict);
            }
        }

        let span_end = TokioInstant::now() + self.end_write_span;
        let mut handles = Vec::with_capacity(classification.verdicts.len());
        for verdict in classification.verdicts {
            let Some(attempt) = attempts_by_id.get(&verdict.task_run_id) else {
                continue;
            };
            let fence = attempt_fence_of(attempt)?;
            let retry_cfg = retry_configs
                .get(&verdict.task_run_id)
                .cloned()
                .unwrap_or(RetryConfig::None);
            let retry = if verdict.retry_eligible_by_state {
                match evaluate_retry_config(
                    &retry_cfg,
                    attempt.attempt,
                    attempt.max_attempts,
                    verdict.seat_end,
                    verdict.built_in_code.as_str(),
                    None,
                    Utc::now(),
                    attempt.deadline,
                ) {
                    RetryConfigDecision::Retry { delay, .. } => {
                        let retry_route_id = if verdict.routing.uses_isolated_route() {
                            self.isolated_routes.get(&attempt.queue_id).copied()
                        } else {
                            None
                        };
                        Some(EndTaskRunRetry {
                            delay,
                            retry_route_id,
                            next_suspect_count: Some(i16::from(
                                verdict.routing.next_suspect_count(),
                            )),
                        })
                    }
                    RetryConfigDecision::Terminal(_) => None,
                }
            } else {
                None
            };

            let item = EndTaskRunItem::worker_failed(
                fence,
                attempt.retention_class_id,
                verdict.seat_end,
                Some(verdict.exit_facts),
                verdict.built_in_code.as_str(),
                Some(format!("child process exited ({})", verdict.seat_end)),
                None,
                retry,
            )
            .with_codec_root(attempt.rerun_root_task_run_id);

            let batcher = self.batcher.clone();
            let id = verdict.task_run_id;
            handles.push(tokio::spawn(async move {
                let out = batcher.submit(item, span_end, RowBatching::Batchable).await;
                (id, out)
            }));
        }

        let mut outcomes = Vec::with_capacity(handles.len());
        for h in handles {
            if let Ok(pair) = h.await {
                outcomes.push(pair);
            }
        }

        Ok(ChildExitSettlement { outcomes, incident })
    }

    /// Executes one full recovery & maintenance turn using this worker's
    /// [`OwnerDeathTracker`] and [`TaskEndDeadWorkerReleaser`].
    pub async fn run_recovery_turn(
        &self,
        now: StdInstant,
    ) -> Result<ReaperPassReport, WorkerCoordinatorError> {
        let mut tracker_snapshot = {
            let guard = self
                .death_tracker
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.clone()
        };

        let report = run_reaper_pass(
            &self.main_pool,
            &self.session_pool,
            self.log,
            &mut tracker_snapshot,
            now,
            Some(self.worker_id),
            &self.reaper_options,
            Some(&self.releaser),
        )
        .await?;

        {
            let mut guard = self
                .death_tracker
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *guard = tracker_snapshot;
        }

        Ok(report)
    }

    /// Gracefully drains and closes the unified end batcher.
    pub async fn shutdown(&self) -> CloseReport {
        self.batcher.close(FINALIZE_BATCH_CLOSE_TIMEOUT).await
    }

    async fn submit_checked(
        &self,
        task_run_id: Uuid,
        item: EndTaskRunItem,
    ) -> Result<EndTaskRunItemOutcome, WorkerCoordinatorError> {
        let span_end = TokioInstant::now() + self.end_write_span;
        match self
            .batcher
            .submit(item, span_end, RowBatching::Batchable)
            .await
        {
            SubmitOutcome::Written(outcome) => Ok(outcome),
            SubmitOutcome::Failed { error, .. } => {
                Err(WorkerCoordinatorError::EndWriteFailed { task_run_id, error })
            }
            SubmitOutcome::NotWritten(reason) => Err(WorkerCoordinatorError::EndNotWritten {
                task_run_id,
                reason,
            }),
        }
    }
}

fn attempt_fence_of(
    attempt: &PreparedBegunAttempt,
) -> Result<AttemptFence, WorkerCoordinatorError> {
    AttemptFence::new(
        attempt.task_run_id,
        attempt.claim_generation,
        attempt.worker_id,
        attempt.attempt,
    )
    .map_err(|err| WorkerCoordinatorError::InvalidFence {
        task_run_id: attempt.task_run_id,
        detail: err.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::enqueue_task::{send_task, SendItemOutcome, SendMode};
    use crate::broker::output_chunks::{
        append_output_chunk, read_output_chunks, AppendOutputChunkRequest, OutputChunkData,
        ReadOutputChunksRequest, ReadOutputOutcome,
    };
    use crate::broker::pools::session_core_pool_for_test_url;
    use crate::broker::published_values::{
        publish_task_value, read_published_value, PublishTaskValueRequest, PublishedValueData,
        ReadPublishedValueOutcome,
    };
    use crate::catalog::{ChildProcessExitKind, RunEndKind};
    use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

    #[tokio::test]
    async fn worker_coordinator_end_to_end_claim_output_publish_probation_and_settle() {
        let fx = TaskSendFixture::new().await;
        for (i, code) in BuiltInCode::ALL.iter().enumerate() {
            sql::query(
                "INSERT INTO horsies_error_codes (error_code_id, code) \
                 VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
            )
            .bind(7000 + i as i32)
            .bind(code.as_str())
            .execute(&fx.pool)
            .await
            .unwrap();
        }
        sql::query(
            "INSERT INTO horsies_error_codes (error_code_id, code) \
             VALUES (7999, 'TASK_CANCELLED') ON CONFLICT (code) DO NOTHING",
        )
        .execute(&fx.pool)
        .await
        .unwrap();

        let queue_id = fx.ids.queues["default"];
        let plain_task_id = fx.ids.task_names["plain_task"];
        let isolated_route_id = fx.ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)];
        let shared_route_id = fx.ids.attempt_routes[&(queue_id, ExecutionMode::SharedAsync)];

        // Register a published value name for plain_task.
        let value_name_id: i32 = sql::query_scalar(
            "INSERT INTO horsies_value_names (value_name_id, owner_kind, task_name_id, name) \
             VALUES (7701, 1, $1, 'status') RETURNING value_name_id",
        )
        .bind(plain_task_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        let main_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 6));
        let session_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2));

        let mut isolated_routes = HashMap::new();
        isolated_routes.insert(queue_id, isolated_route_id);

        let coord = WorkerCoordinator::new(
            Arc::clone(&main_pool),
            session_pool,
            StatementLog::Off,
            None,
            None,
            WorkerCoordinatorConfig {
                worker_id: fx.ids.worker_id,
                routes: vec![
                    ClaimRouteInput {
                        route_id: isolated_route_id,
                        queue_id,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::Isolated,
                    },
                    ClaimRouteInput {
                        route_id: shared_route_id,
                        queue_id,
                        queue_priority: 50,
                        execution_mode: ExecutionMode::SharedAsync,
                    },
                ],
                isolated_routes,
                registered_bodies: RegisteredTaskBodies::from_ids([(
                    plain_task_id,
                    ExecutionMode::Isolated,
                )]),
                claim_limit: 16,
                claim_lease: Duration::from_secs(60),
                end_batch_flushers: NonZeroUsize::new(2).unwrap(),
                end_batch_queue_capacity: 128,
                end_batch_options: EndBatchOptions::default(),
                end_write_span: Duration::from_secs(30),
                owner_death_span: Duration::from_secs(30),
                reaper_options: ReaperPassOptions::default(),
            },
        );

        // Send 3 tasks: task 0 completes after output chunk + publish; tasks 1 & 2 hit shared child death.
        let cfg = PrepareSendConfig::default();
        let mut ids = Vec::new();
        for i in 0..3 {
            let mut item = TaskSendItem::new(
                "plain_task",
                fx.period_14d_class,
                format!("{{\"i\":{i}}}").into_bytes(),
            );
            item.max_attempts = 3;
            let prepared = prepare_task_send(&item, &cfg).unwrap();
            let id = match send_task(
                &fx.core,
                StatementLog::Off,
                None,
                &prepared,
                SendMode::Fresh,
            )
            .await
            .unwrap()
            .item
            {
                SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
                other => panic!("expected Sent, got {other:?}"),
            };
            ids.push(id);
        }

        let stop = CancellationToken::new();
        let turn = coord.run_claim_turn(&stop).await.unwrap();
        assert!(turn.worker_live);
        assert_eq!(turn.ready_to_dispatch.len(), 3);

        let by_id: HashMap<Uuid, PreparedBegunAttempt> = turn
            .ready_to_dispatch
            .iter()
            .map(|d| (d.attempt.task_run_id, d.attempt.clone()))
            .collect();

        // Task 0: append live output chunk, publish value, then complete via unified batcher!
        let a0 = &by_id[&ids[0]];
        let fence0 = attempt_fence_of(a0).unwrap();
        let _ = append_output_chunk(
            &fx.core,
            StatementLog::Off,
            &AppendOutputChunkRequest {
                fence: fence0,
                retention_class_id: fx.period_14d_class,
                seq: 1,
                data: b"step-1-log".to_vec(),
                codec_root: None,
            },
            None,
        )
        .await
        .unwrap();
        let _ = publish_task_value(
            &fx.core,
            StatementLog::Off,
            &PublishTaskValueRequest {
                fence: fence0,
                retention_class_id: fx.period_14d_class,
                value_name_id,
                value: b"\"halfway\"".to_vec(),
                codec_root: None,
                stored_value_limit: None,
            },
            None,
        )
        .await
        .unwrap();

        let ok0 = coord
            .settle_completed(a0, Some(b"\"final\"".to_vec()))
            .await
            .unwrap();
        assert!(matches!(
            ok0,
            EndTaskRunItemOutcome::Applied {
                next_attempt: None,
                ..
            }
        ));

        // Verify live output chunk and published value remain readable after end.
        let out_read = read_output_chunks(
            &fx.core,
            StatementLog::Off,
            &ReadOutputChunksRequest {
                task_run_id: ids[0],
                retention_class_id: fx.period_14d_class,
                attempt: 1,
                after_seq: 0,
                max_chunks: 10,
                max_bytes: 1024,
                codec_root: None,
            },
            None,
        )
        .await
        .unwrap();
        match out_read {
            ReadOutputOutcome::Chunks {
                chunks,
                attempt_ended,
                ..
            } => {
                assert!(attempt_ended);
                assert_eq!(chunks.len(), 1);
                assert_eq!(
                    chunks[0].data,
                    OutputChunkData::Decoded(b"step-1-log".to_vec())
                );
            }
            other => panic!("unexpected {other:?}"),
        }

        let pub_read = read_published_value(
            &fx.core,
            StatementLog::Off,
            ids[0],
            fx.period_14d_class,
            value_name_id,
            None,
            None,
        )
        .await
        .unwrap();
        match pub_read {
            ReadPublishedValueOutcome::Found(row) => {
                assert_eq!(row.publish_count, 1);
                assert_eq!(
                    row.value,
                    PublishedValueData::Decoded(b"\"halfway\"".to_vec())
                );
            }
            other => panic!("unexpected {other:?}"),
        }

        // Tasks 1 & 2: unexplained shared child process SIGSEGV -> incident row + both retry solo on ISOLATED!
        let sigsegv = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).unwrap();
        let occs = vec![
            ChildOccupantFacts {
                task_run_id: ids[1],
                task_name_id: plain_task_id,
                task_name: "plain_task".to_owned(),
                attempt: 1,
                max_attempts: 3,
                current_suspect_count: 0,
                is_stuck: false,
                is_stop_requested: false,
                own_timeout_passed: false,
            },
            ChildOccupantFacts {
                task_run_id: ids[2],
                task_name_id: plain_task_id,
                task_name: "plain_task".to_owned(),
                attempt: 1,
                max_attempts: 3,
                current_suspect_count: 0,
                is_stuck: false,
                is_stop_requested: false,
                own_timeout_passed: false,
            },
        ];
        let retry_cfg = RetryConfig::fixed(
            vec![1, 2],
            vec![BuiltInCode::AttemptLostWithSharedChildProcess
                .as_str()
                .to_owned()],
        )
        .unwrap();
        let mut retry_map = HashMap::new();
        retry_map.insert(ids[1], retry_cfg.clone());
        retry_map.insert(ids[2], retry_cfg);

        let exit_settle = coord
            .settle_child_exit(
                ExecutionMode::SharedAsync,
                5,
                ChildExitTrigger::UnexpectedDeath {
                    exit_facts: sigsegv,
                },
                &occs,
                &by_id,
                &retry_map,
            )
            .await
            .unwrap();
        assert!(exit_settle.incident.is_some());
        assert_eq!(exit_settle.outcomes.len(), 2);
        for (_, out) in &exit_settle.outcomes {
            assert!(matches!(
                out,
                SubmitOutcome::Written(EndTaskRunItemOutcome::Applied {
                    next_attempt: Some(2),
                    ..
                })
            ));
        }

        // Verify both suspects moved onto ISOLATED route with suspect_count = 1!
        for id in [ids[1], ids[2]] {
            let (route_id, suspect_count, attempt): (i32, i16, i16) = sql::query_as(
                "SELECT route_id, suspect_count, attempt \
                 FROM horsies_attempt_queue WHERE task_run_id = $1",
            )
            .bind(id)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
            assert_eq!(
                (route_id, suspect_count, attempt),
                (isolated_route_id, 1, 2)
            );
        }

        let end0_outcome: i16 = sql::query_scalar(
            "SELECT outcome FROM horsies_task_run_ends \
             WHERE task_run_id = $1 AND retention_class_id = $2",
        )
        .bind(ids[0])
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(end0_outcome, RunEndKind::Completed.to_db_code());

        assert_eq!(coord.shutdown().await, CloseReport::FlushersDrained);
    }
}
