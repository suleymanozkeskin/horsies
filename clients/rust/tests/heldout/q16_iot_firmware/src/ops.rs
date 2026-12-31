use perennial::{
    AttemptEnd, AttemptEndCode, AttemptEnded, AttemptFacts, BuiltInCode, CheckProblemCode, Client,
    CommandApplied, CommandOutcome, EndedBy, HealthCheckName, HealthCheckStatus, LiveCheckAnswer,
    Reason, TaskRunId, TaskRunRef, WorkerEntry, WorkerId, WorkerStateCode,
};

use super::domain::{
    AttemptCrashEntry, CrashCauseCategory, FleetHealthSnapshot, FleetOpsError, HealthCheckSummary,
    WorkerDrainStatus,
};

fn to_ops_error(reason: &impl Reason) -> FleetOpsError {
    FleetOpsError {
        code: reason.code().text().to_string(),
        retry_guidance: reason.retry().text().to_string(),
        detail: reason.detail().map(str::to_owned),
    }
}

fn classify_builtin_code(code: BuiltInCode) -> (CrashCauseCategory, &'static str) {
    match code {
        BuiltInCode::AttemptCrashedItsChildProcess => (
            CrashCauseCategory::NativeTaskCrashedOwnProcess,
            "attempt crashed its own child process",
        ),
        BuiltInCode::AttemptPassedChildMemoryLimit => (
            CrashCauseCategory::NativeTaskCrashedOwnProcess,
            "attempt passed the memory limit of its own child process",
        ),
        BuiltInCode::AttemptLostWithSharedChildProcess => (
            CrashCauseCategory::CollateralSharedProcessLoss,
            "lost when shared child process died",
        ),
        BuiltInCode::AttemptLostWhenReusedChildProcessDied => (
            CrashCauseCategory::CollateralSharedProcessLoss,
            "lost when reused child process died",
        ),
        BuiltInCode::NeighbourBlockedLoop => (
            CrashCauseCategory::CollateralSharedProcessLoss,
            "neighbour blocked shared event loop",
        ),
        BuiltInCode::NeighbourStuck => (
            CrashCauseCategory::CollateralSharedProcessLoss,
            "neighbour stuck in shared process",
        ),
        BuiltInCode::AttemptLostWithWorker => (
            CrashCauseCategory::WorkerOrHostLost,
            "attempt lost with worker host",
        ),
        BuiltInCode::AttemptLostNotHeldByWorker => (
            CrashCauseCategory::WorkerOrHostLost,
            "record of the attempt end lost",
        ),
        BuiltInCode::AttemptLostAtWorkerShutdown => (
            CrashCauseCategory::WorkerOrHostLost,
            "attempt lost at worker shutdown",
        ),
        BuiltInCode::AttemptLostSeatLeaseExpired => (
            CrashCauseCategory::WorkerOrHostLost,
            "attempt lost when seat lease expired",
        ),
        BuiltInCode::AttemptLostSeatDefect => (
            CrashCauseCategory::WorkerOrHostLost,
            "attempt lost to seat defect",
        ),
        BuiltInCode::AttemptLostSeatStartTimedOut | BuiltInCode::AttemptLostSeatStartFailed => (
            CrashCauseCategory::WorkerOrHostLost,
            "attempt lost because its seat did not start",
        ),
        BuiltInCode::AttemptLostBeforeBodyStart => (
            CrashCauseCategory::WorkerOrHostLost,
            "attempt lost before its body began",
        ),
        BuiltInCode::AttemptLostAsChildProcessEnded | BuiltInCode::AttemptLostAfterBodyReturned => {
            (
                CrashCauseCategory::WorkerOrHostLost,
                "attempt lost as its child process ended",
            )
        }
        BuiltInCode::TaskCancelled => (CrashCauseCategory::Cancelled, "task cancelled"),
        BuiltInCode::TaskTimeout
        | BuiltInCode::TaskStuck
        | BuiltInCode::TaskStuckAfterReturn
        | BuiltInCode::TaskBlockedEventLoop
        | BuiltInCode::InlineStepStoppedByWakeUpTimeLimit => (
            CrashCauseCategory::TimeoutOrBlockedLoop,
            "attempt timed out or blocked its runtime",
        ),
        BuiltInCode::UnhandledException
        | BuiltInCode::AttemptLostClientDefect
        | BuiltInCode::ResultEncodeRaised
        | BuiltInCode::ReturnTypeMismatch
        | BuiltInCode::ReturnNotATaskResult
        | BuiltInCode::ResultDoesNotReadBack
        | BuiltInCode::ReturnValueNotStorable
        | BuiltInCode::ReturnTextNotJson
        | BuiltInCode::StoredInputUnreadable
        | BuiltInCode::TaskRunRecordUnreadable
        | BuiltInCode::TaskRunBeginRefused
        | BuiltInCode::ResultTooLarge
        | BuiltInCode::StepInputRefused
        | BuiltInCode::RunLimitFull
        | BuiltInCode::ChildDepthLimitReached
        | BuiltInCode::SignalWaitTimedOut
        | BuiltInCode::UnhandledFailedOutcome
        | BuiltInCode::FailedOutcomeReturned
        | BuiltInCode::UnhandledMaybeOutcome
        | BuiltInCode::InlineStepStoppedByDatabaseFailure
        | BuiltInCode::StepTransactionAborted
        | BuiltInCode::WorkerResolutionError
        | BuiltInCode::ResultRefusedByValueCodec
        | BuiltInCode::ResultRefusedByDatabase
        | BuiltInCode::ValueTooLargeToRecord
        | BuiltInCode::ValueTooLargeToPublish => (
            CrashCauseCategory::OtherBuiltInFailure,
            "other built-in task failure",
        ),
    }
}

fn health_check_name(name: HealthCheckName) -> &'static str {
    match name {
        HealthCheckName::Schema => "schema",
        HealthCheckName::FutureIdRanges => "future_id_ranges",
        HealthCheckName::FeedReaderLag => "feed_reader_lag",
        HealthCheckName::TaskBodyMissing => "task_body_missing",
        HealthCheckName::FeedSequencerLag => "feed_sequencer_lag",
        HealthCheckName::PinnedRanges => "pinned_ranges",
        HealthCheckName::EndingRuns => "ending_runs",
        HealthCheckName::UnservedRoutes => "unserved_routes",
        HealthCheckName::AppDatabaseRelays => "app_database_relays",
    }
}

fn worker_state_label(state: WorkerStateCode) -> &'static str {
    match state {
        WorkerStateCode::Live => "live",
        WorkerStateCode::DrainRequested => "drain_requested",
        WorkerStateCode::Stopped => "stopped",
        WorkerStateCode::DeclaredDead => "declared_dead",
    }
}

/// The category, detail and recovery flag of one attempt end. `None`: the attempt still runs. The exit facts of the
/// end (`ended_how`) are read from the ended attempt, once, for every kind of end.
fn classify_attempt_end(ended: Option<AttemptEnded>) -> (CrashCauseCategory, String, bool) {
    let Some(ended) = ended else {
        return (
            CrashCauseCategory::StillRunning,
            "attempt still running".to_string(),
            false,
        );
    };
    match ended.end {
        AttemptEnd::Completed { .. } => (
            CrashCauseCategory::Completed,
            "completed".to_string(),
            false,
        ),
        AttemptEnd::Failed { error, .. } => (
            CrashCauseCategory::DeclaredTaskError,
            format!("declared error: {}", error.code),
            false,
        ),
        AttemptEnd::EndedByEngine { code, ended_by, .. } => {
            let (category, label) = match code {
                AttemptEndCode::BuiltIn(code) => classify_builtin_code(code),
                AttemptEndCode::DeadlinePassed(_) => (
                    CrashCauseCategory::TimeoutOrBlockedLoop,
                    "attempt deadline passed",
                ),
            };
            let by_recovery = match ended_by {
                EndedBy::Worker => false,
                EndedBy::Recovery => true,
            };
            (category, label.to_string(), by_recovery)
        }
        AttemptEnd::Cancelled { cause, .. } => {
            let detail = match ended.ended_how {
                Some(code) => format!("cancelled ({cause:?}); the attempt ended as {code:?}"),
                None => format!("cancelled ({cause:?})"),
            };
            (CrashCauseCategory::Cancelled, detail, false)
        }
    }
}

/// Inspects every attempt of a task run and distinguishes native child-process crashes from
/// collateral shared-process deaths and worker host losses.
pub async fn inspect_task_crash_attempts(
    app: &Client,
    run_id_text: &str,
) -> Result<Vec<AttemptCrashEntry>, FleetOpsError> {
    let run_id: TaskRunId = run_id_text.parse().map_err(|err| to_ops_error(&err))?;
    let run_ref = TaskRunRef::of_id(run_id);
    let attempts = app
        .attempts(&run_ref)
        .await
        .map_err(|err| to_ops_error(&err))?;

    let mut entries = Vec::with_capacity(attempts.len());
    for attempt in attempts {
        let (number, worker) = (attempt.number(), attempt.worker().clone());
        let (category, detail, ended_by_recovery) = match attempt {
            AttemptFacts::Open(_) => classify_attempt_end(None),
            AttemptFacts::ReleasedAtDrain(released) => (
                CrashCauseCategory::ReleasedAtDrain,
                format!(
                    "released at a drain at {:?}; a worker claims attempt {number} again",
                    released.released_at
                ),
                false,
            ),
            AttemptFacts::Ended(ended) => classify_attempt_end(Some(ended)),
        };
        entries.push(AttemptCrashEntry {
            attempt_number: number,
            worker_id: worker.to_string(),
            category,
            detail,
            ended_by_recovery,
        });
    }

    Ok(entries)
}

/// Requests a drain of a worker from any host and checks `ops().health()` to confirm the drain. A drain is a
/// command: a drain that may have happened is repaired by the same call again.
pub async fn drain_remote_worker(
    app: &Client,
    worker_id_text: &str,
    reason: &str,
) -> Result<WorkerDrainStatus, FleetOpsError> {
    let worker_id: WorkerId = worker_id_text.parse().map_err(|err| to_ops_error(&err))?;

    let drained = match app.ops().drain_worker(&worker_id, reason).await {
        CommandOutcome::MaybeApplied(_) => app.ops().drain_worker(&worker_id, reason).await,
        other => other,
    };
    let applied = match drained {
        CommandOutcome::Applied { applied_at } => CommandApplied::Applied { applied_at },
        CommandOutcome::AlreadyInTargetState => CommandApplied::AlreadyInTargetState,
        CommandOutcome::NotApplied(refused) => return Err(to_ops_error(&refused)),
        CommandOutcome::MaybeApplied(maybe) => return Err(to_ops_error(&maybe.reason)),
    };

    let report = app.ops().health().await.map_err(|err| to_ops_error(&err))?;
    let found = report
        .workers
        .into_iter()
        .find(|w| worker_entry_id(w) == &worker_id);

    let (observed_state, seats_busy, seats_total) = match found {
        Some(WorkerEntry::Reported(facts)) => (
            worker_state_label(facts.state).to_string(),
            facts.seats_busy,
            facts.seats_total,
        ),
        Some(WorkerEntry::WithoutSnapshot { state, .. }) => {
            (worker_state_label(state).to_string(), 0, 0)
        }
        None => ("stopped_and_exited".to_string(), 0, 0),
    };

    Ok(WorkerDrainStatus {
        worker_id: worker_id_text.to_string(),
        drain_applied: applied,
        observed_state,
        seats_busy,
        seats_total,
    })
}

fn worker_entry_id(entry: &WorkerEntry) -> &WorkerId {
    match entry {
        WorkerEntry::Reported(facts) => &facts.id,
        WorkerEntry::WithoutSnapshot { id, .. } => id,
    }
}

fn worker_entry_state(entry: &WorkerEntry) -> WorkerStateCode {
    match entry {
        WorkerEntry::Reported(facts) => facts.state,
        WorkerEntry::WithoutSnapshot { state, .. } => *state,
    }
}

/// Whether a live-check problem is a disagreement between workers on how a task runs.
fn is_mode_disagreement(code: CheckProblemCode) -> bool {
    matches!(
        code,
        CheckProblemCode::WorkersDisagreeOnTaskMode
            | CheckProblemCode::WorkersDisagreeOnTaskQueueOrOptions
    )
}

/// Watches fleet health AND runs `check_live()` to catch task-mode disagreements between workers
/// (such as `WorkersDisagreeOnTaskMode`) before they cause misrouted work.
pub async fn watch_fleet_health(app: &Client) -> Result<FleetHealthSnapshot, FleetOpsError> {
    let report = app.ops().health().await.map_err(|err| to_ops_error(&err))?;

    let mut live_workers = 0;
    let mut draining_workers = 0;
    let mut stopped_workers = 0;
    let mut dead_workers = 0;
    for worker in &report.workers {
        match worker_entry_state(worker) {
            WorkerStateCode::Live => live_workers += 1,
            WorkerStateCode::DrainRequested => draining_workers += 1,
            WorkerStateCode::Stopped => stopped_workers += 1,
            WorkerStateCode::DeclaredDead => dead_workers += 1,
        }
    }

    let checks = report
        .checks
        .into_iter()
        .map(|check| {
            let passing = match check.status {
                HealthCheckStatus::Passing => true,
                HealthCheckStatus::Failing => false,
            };
            HealthCheckSummary {
                name: health_check_name(check.name).to_string(),
                passing,
                detail: check.detail,
            }
        })
        .collect();

    let mut mode_disagreements = Vec::new();
    let mut other_live_problems = Vec::new();

    match app
        .ops()
        .check_live()
        .await
        .map_err(|err| to_ops_error(&err))?
    {
        LiveCheckAnswer::LiveCheckPassed { .. } => {}
        LiveCheckAnswer::LiveCheckReport {
            problems, findings, ..
        } => {
            for problem in problems.into_iter().chain(findings) {
                let entry = format!(
                    "{} on {}: {}",
                    problem.code.text(),
                    problem.subject,
                    problem.detail
                );
                match is_mode_disagreement(problem.code) {
                    true => mode_disagreements.push(entry),
                    false => other_live_problems.push(entry),
                }
            }
        }
    }

    Ok(FleetHealthSnapshot {
        live_workers,
        draining_workers,
        stopped_workers,
        dead_workers,
        checks,
        mode_disagreements,
        other_live_problems,
    })
}
