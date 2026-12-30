//! The world of the step table: a durable function run with its step, the
//! production function of each event, and the settling of both.
//!
//! `step_rows` reads the states.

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

use futures::future::BoxFuture;
use uuid::Uuid;

use super::attempt_worker::{
    options_with_one_retry, AttemptWorker, ClaimsOfTheWorker, FINAL_CODE, RETRIED_CODE,
};
use super::standing::{RunningSteps, Standing};
use super::step_table::{
    step_table, Owner, OwnerCode, OwnerCommand, OwnerWakeUp, Row, StepAnswer, StepAt, StepEvent,
    StepPlace, StepState, StepTry, StepWalk,
};
use super::task_calls::{cancel_a_task_run, TWENTY_MINUTES};
use super::task_table::{Canceller, EndOfBody, Release, Stop, TaskAnswer};
use super::task_world::one_place_limit;
use super::walk::Machine;
use perennial_core_durable::durable::wake_up::{
    record_wake_up_crash_or_quarantine, WakeUpCrashRecordRequest, WakeUpFailureKind,
};
use perennial_core_durable::durable::{
    DurableBodyError, DurableBodyResult, DurableContext, DurableTaskRequest, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::catalog::{ChildProcessExitKind, EndingTaskPolicy, SeatEndCode};
use perennial_core_model::core::declarations::{RunLimitBinding, RunLimitScope, WorkflowForm};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_store::broker::claims::SkippedTaskNameIds;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url;
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::workflow_engine::lifecycle::{
    CommandAnswer, CommandError, WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    StepsRecorded, WakeUpExitFacts, WakeUpReleaseOutcome,
};
use perennial_core_worker::worker::recovery::TaskEndDeadWorkerReleaser;

/// The durable function that owns the step.
const OWNER: &str = "walk.owner";
const OWNER_VERSION: i16 = 1;
const STEP_TASK: &str = "walk.step";
/// The task of another step of the owner. The worker of the walk leaves its runs
/// alone.
const SIBLING_TASK: &str = "walk.sibling";
const ONE_PLACE_LIMIT: &str = "walk.one_place";
/// The lease of a claim: longer than every chain of the walk. The walks of
/// `task_table` have the rules of a lease that ends.
const LEASE: Duration = Duration::from_secs(24 * 3_600);
/// The first crash of a wake-up reaches this limit.
const FIRST_CRASH_LIMIT: i16 = 1;
/// The signal of the operating system that killed the process.
const KILLED: i32 = 9;
/// Test tuning: a step and its owner settle in far fewer events.
const SETTLE_EVENTS: usize = 30;

/// The one start of a walk: the first wake-up of the owner started the step, and
/// its code waits for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FirstTurnRan;

/// The start of a walk, with the state after it. Pure.
pub(super) fn step_starts() -> Vec<(FirstTurnRan, StepState)> {
    let state = StepState {
        owner: Owner::Open {
            standing: Standing::Active,
            wake_up: OwnerWakeUp::NotArmed,
        },
        step: StepAt::Waits {
            place: StepPlace::Due,
            attempt: StepTry::First,
        },
    };
    vec![(FirstTurnRan, state)]
}

/// One step of the walk with its owner.
pub(super) struct StepSubject {
    pub(super) owner: Uuid,
    /// The task run of the step.
    pub(super) step: Uuid,
    claims: ClaimsOfTheWorker,
    /// Whether the journal of the owner holds the call that stops the step.
    stopped_by_code: bool,
}

pub(super) struct StepWorld {
    pub(super) h: GraphTestHarness,
    worker: AttemptWorker,
    releaser: TaskEndDeadWorkerReleaser,
    walk: StepWalk,
}

impl StepWorld {
    pub(super) async fn new(walk: StepWalk) -> Self {
        let h = Box::pin(GraphTestHarness::new(configuration(walk))).await;
        h.install_test_clock().await;
        let sibling = h.ids.task_names[SIBLING_TASK];
        let worker = AttemptWorker {
            pool: Arc::clone(&h.pool),
            id: h.ids.worker_id,
            routes: h.all_attempt_routes(),
            lease: LEASE,
            skipped_tasks: SkippedTaskNameIds::from_ids([sibling]).expect("one skipped task"),
        };
        let releaser =
            TaskEndDeadWorkerReleaser::new(open_pools_with_held_pump_for_test_url(h.db.url()));
        Self {
            h,
            worker,
            releaser,
            walk,
        }
    }

    pub(super) async fn teardown(self) {
        self.h.teardown().await;
    }

    async fn start_the_owner(&self) -> StepSubject {
        // No open run is left, so the clock can go back to the server's.
        self.execute("UPDATE perennial.perennial_test_clock SET offset_by = interval '0'")
            .await;
        let owner = self.h.start_graph(OWNER, OWNER_VERSION, b"{}").await;
        let first_turn = self.run_the_body(OwnerCode::AwaitsTheStep).await;
        assert_eq!(first_turn, StepAnswer::OwnerWaits, "the first turn");
        let step = self.first_step_of(owner).await;
        StepSubject {
            owner,
            step,
            claims: ClaimsOfTheWorker::none_of(step, Some(owner), self.h.workflow_class_id),
            stopped_by_code: false,
        }
    }

    async fn send_event(&self, subject: &mut StepSubject, event: StepEvent) -> StepAnswer {
        match event {
            StepEvent::Claim => StepAnswer::Task(self.claim(subject).await),
            StepEvent::Begin => StepAnswer::Task(self.begin(subject).await),
            StepEvent::End(body) => StepAnswer::Task(self.end(subject, body).await),
            StepEvent::ReleaseUnreached => {
                StepAnswer::Task(self.release(subject, Release::Unreached).await)
            }
            StepEvent::ReleaseAtDrain => {
                StepAnswer::Task(self.release(subject, Release::AtDrain).await)
            }
            StepEvent::WorkerDies => {
                let answer = self.worker.dies(self.h.db.client(), &self.releaser).await;
                subject.claims.loses();
                StepAnswer::Task(answer)
            }
            StepEvent::LateBegin => {
                StepAnswer::Task(self.worker.begins(subject.claims.lost()).await)
            }
            StepEvent::LateEnd => {
                let (claim, body) = (subject.claims.lost(), EndOfBody::Completes);
                StepAnswer::Task(self.worker.ends(claim, body, Stop::NotRequested).await)
            }
            StepEvent::CancelOfTheStep => {
                let (class, by) = (self.h.workflow_class_id, Canceller::Operator);
                let scope = CancelScope::StopIfRunning;
                StepAnswer::Task(
                    cancel_a_task_run(&self.h.pool, subject.step, class, by, scope).await,
                )
            }
            StepEvent::Command(command) => self.command(subject.owner, command).await,
            StepEvent::OwnerTurn(code) => self.owner_turn(subject, code).await,
            StepEvent::OwnerCrashes => self.owner_crashes(subject.owner).await,
            StepEvent::TwentyMinutesPass => {
                let seconds = i64::try_from(TWENTY_MINUTES.as_secs()).expect("twenty minutes");
                self.h.advance_clock(seconds).await;
                StepAnswer::TimePassed
            }
        }
    }

    // --- the worker of the step ------------------------------------------------

    async fn claim(&self, subject: &mut StepSubject) -> TaskAnswer {
        let Some(claim) = self.worker.claim_next().await else {
            return TaskAnswer::NothingDue;
        };
        assert_eq!(claim.task_run_id, subject.step, "the only step that is due");
        subject.claims.takes(claim);
        TaskAnswer::Claimed
    }

    async fn begin(&self, subject: &mut StepSubject) -> TaskAnswer {
        let answer = self.worker.begins(subject.claims.held_or_lost()).await;
        if matches!(
            answer,
            TaskAnswer::OwnerIsPaused | TaskAnswer::OwnerIsQuarantined | TaskAnswer::OwnerIsEnding
        ) {
            subject.claims.loses();
        }
        answer
    }

    async fn end(&self, subject: &mut StepSubject, body: EndOfBody) -> TaskAnswer {
        let told_to_stop = self.stop_request_of(subject.step).await;
        let claim = subject.claims.held_or_lost();
        let answer = self.worker.ends(claim, body, told_to_stop).await;
        if matches!(answer, TaskAnswer::Applied | TaskAnswer::AppliedWithRetry) {
            subject.claims.ends();
        }
        answer
    }

    async fn release(&self, subject: &mut StepSubject, release: Release) -> TaskAnswer {
        let claim = subject.claims.held_or_lost();
        let answer = self.worker.releases(claim, release).await;
        if answer == TaskAnswer::Released {
            subject.claims.loses();
        }
        answer
    }

    // --- the owner -------------------------------------------------------------

    async fn command(&self, owner: Uuid, command: OwnerCommand) -> StepAnswer {
        let action = match command {
            OwnerCommand::Pause => WorkflowRunCommandAction::Pause,
            OwnerCommand::Resume => WorkflowRunCommandAction::Resume,
            OwnerCommand::Cancel(running_steps) => WorkflowRunCommandAction::Cancel {
                running_steps: match running_steps {
                    RunningSteps::Finish => EndingTaskPolicy::WaitingOrClaimedOnly,
                    RunningSteps::Stop => EndingTaskPolicy::IncludeRunning,
                },
            },
            OwnerCommand::Unblock => WorkflowRunCommandAction::Unblock {
                quarantine: QuarantineId::from_event_seq(self.quarantine_of(owner).await),
            },
        };
        match self.h.command(owner, action).await {
            Ok(CommandAnswer::Applied { .. }) => StepAnswer::CommandApplied,
            Ok(CommandAnswer::AlreadyInTargetState { .. }) | Err(CommandError::Refused(_)) => {
                StepAnswer::CommandRefused
            }
            other => panic!("the command gives {other:?}"),
        }
    }

    /// Runs the next wake-up of the owner. A code that stopped the step before
    /// makes the same call again.
    async fn owner_turn(&self, subject: &mut StepSubject, code: OwnerCode) -> StepAnswer {
        if !self.owner_is_due(subject.owner).await {
            return StepAnswer::OwnerSleeps;
        }
        let code = if subject.stopped_by_code {
            OwnerCode::StopsTheStep
        } else {
            code
        };
        let answer = self.run_the_body(code).await;
        subject.stopped_by_code = self.journal_has_a_stop(subject.owner).await;
        answer
    }

    async fn run_the_body(&self, code: OwnerCode) -> StepAnswer {
        let walk = self.walk;
        let report = Box::pin(self.h.durable_turn_of(OWNER, move |ctx| {
            Box::pin(code_of_the_owner(ctx, code, walk))
        }))
        .await;
        answer_of_turn(&report.outcome)
    }

    async fn owner_crashes(&self, owner: Uuid) -> StepAnswer {
        if !self.owner_is_due(owner).await {
            return StepAnswer::OwnerSleeps;
        }
        let begun = self.h.begin_next_wake_up_of(OWNER).await;
        let exit = WakeUpExitFacts::new(ChildProcessExitKind::OsSignal, Some(KILLED))
            .expect("a signal has its number");
        let request = WakeUpCrashRecordRequest {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
            crash_limit: FIRST_CRASH_LIMIT,
            failure: WakeUpFailureKind::BlamedCrash {
                ended_how: SeatEndCode::CrashedAloneInFreshChildProcess,
                exit: Some(exit),
                steps_recorded: StepsRecorded::CountFromJournal,
                next_due_at: None,
                next_route_id: None,
            },
        };
        let recorded = Box::pin(record_wake_up_crash_or_quarantine(
            &self.h.pool,
            StatementLog::Off,
            &request,
        ))
        .await
        .expect("the record of the crash");
        match recorded {
            WakeUpReleaseOutcome::Quarantined => StepAnswer::OwnerIsQuarantined,
            other @ (WakeUpReleaseOutcome::Suspended
            | WakeUpReleaseOutcome::Released
            | WakeUpReleaseOutcome::AlreadyEnded
            | WakeUpReleaseOutcome::LostClaim
            | WakeUpReleaseOutcome::WakeUpAbsent
            | WakeUpReleaseOutcome::RunAbsent
            | WakeUpReleaseOutcome::Defect) => panic!("the crash gives {other:?}"),
        }
    }

    // --- the end of a pair -------------------------------------------------------

    /// The error code of the end of a new step after `events`. `None`: the step
    /// is open, or it completed.
    pub(super) async fn end_code_after(&self, events: &[StepEvent]) -> Option<String> {
        let mut subject = self.start_the_owner().await;
        for &event in events {
            let _answer = self.send_event(&mut subject, event).await;
        }
        let code = self.end_code_of(subject.step).await;
        let wrong = self.settle_step(subject).await;
        assert!(wrong.is_empty(), "after {events:?}: {}", wrong.join("; "));
        code
    }

    async fn settle_step(&self, mut subject: StepSubject) -> Vec<String> {
        for _ in 0..SETTLE_EVENTS {
            let state = match self.read_step(&subject).await {
                Ok(state) => state,
                Err(unknown) => return vec![unknown],
            };
            match next_work(state) {
                NextWork::Send(event) => {
                    let _answer = self.send_event(&mut subject, event).await;
                }
                NextWork::NothingWakesTheOwner => {
                    return vec![format!("nothing wakes the owner at {state:?}")];
                }
                NextWork::Settled => return self.left_behind(subject.owner).await,
            }
        }
        vec![format!("the owner does not end in {SETTLE_EVENTS} events")]
    }
}

/// What brings an owner and its step nearer to their end.
enum NextWork {
    Send(StepEvent),
    /// The owner has nothing to wait for, and no wake-up.
    NothingWakesTheOwner,
    Settled,
}

/// The next work of a step and its owner: the due wake-up, then the attempt of
/// the step, then the command that lets a stopped owner go on. Pure.
fn next_work(state: StepState) -> NextWork {
    let standing = match state.owner {
        Owner::Ended(_) => return NextWork::Settled,
        Owner::Open {
            standing: _,
            wake_up: OwnerWakeUp::Due,
        } => return NextWork::Send(StepEvent::OwnerTurn(OwnerCode::AwaitsTheStep)),
        Owner::Open {
            standing,
            wake_up: OwnerWakeUp::NotArmed,
        } => standing,
    };
    let goes_on = match standing {
        Standing::Active | Standing::Ending(_) => NextWork::NothingWakesTheOwner,
        Standing::Paused(_) => NextWork::Send(StepEvent::Command(OwnerCommand::Resume)),
        Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_)
        | Standing::QuarantinedWhileEnding(_) => {
            NextWork::Send(StepEvent::Command(OwnerCommand::Unblock))
        }
    };
    match state.step {
        StepAt::Waits { place, attempt: _ } => match place {
            StepPlace::Due => NextWork::Send(StepEvent::Claim),
            StepPlace::DueLater => NextWork::Send(StepEvent::TwentyMinutesPass),
            StepPlace::Claimed => NextWork::Send(StepEvent::Begin),
            StepPlace::Parked | StepPlace::ParkedDueLater => goes_on,
        },
        StepAt::Runs { .. } => NextWork::Send(StepEvent::End(EndOfBody::Completes)),
        StepAt::Ended(_) => goes_on,
    }
}

/// The code of the owner. It starts its step, and the sibling when the walk has
/// one, and returns after the end of the step. The return ends a sibling that
/// still waits.
///
/// Errors: the suspend of a call with no answer, and the refusals of the engine,
/// as the code of a durable function passes them on.
async fn code_of_the_owner(
    ctx: &mut DurableContext,
    code: OwnerCode,
    walk: StepWalk,
) -> Result<DurableBodyResult, DurableBodyError> {
    let step = ctx
        .start_task(DurableTaskRequest::new(STEP_TASK, b"1".to_vec()))
        .await?;
    match walk {
        StepWalk::Alone => {}
        StepWalk::WithAWaitingSibling => {
            let _sibling = ctx
                .start_task(DurableTaskRequest::new(SIBLING_TASK, b"1".to_vec()))
                .await?;
        }
    }
    match code {
        OwnerCode::AwaitsTheStep => {}
        OwnerCode::StopsTheStep => ctx.stop_steps(&[step]).await?,
    }
    let _outcome = ctx.await_step(step)?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn answer_of_turn(outcome: &DurableTurnOutcome) -> StepAnswer {
    match outcome {
        DurableTurnOutcome::Suspend { .. } => StepAnswer::OwnerWaits,
        DurableTurnOutcome::Ending { .. } => StepAnswer::OwnerDrains,
        DurableTurnOutcome::Completed { .. }
        | DurableTurnOutcome::Failed { .. }
        | DurableTurnOutcome::Cancelled { .. } => StepAnswer::OwnerEnds,
        DurableTurnOutcome::Quarantined { .. } => StepAnswer::OwnerIsQuarantined,
        other @ (DurableTurnOutcome::Lingering { .. }
        | DurableTurnOutcome::Yield { .. }
        | DurableTurnOutcome::RunPausedAtNewSegment { .. }
        | DurableTurnOutcome::RunPausedAtCall { .. }
        | DurableTurnOutcome::NewSegment { .. }
        | DurableTurnOutcome::WakeUpTimeLimit { .. }
        | DurableTurnOutcome::VersionMoveRefused { .. }
        | DurableTurnOutcome::VersionMoveSuperseded { .. }
        | DurableTurnOutcome::LostClaim
        | DurableTurnOutcome::RunEndedInAnotherState
        | DurableTurnOutcome::WakeUpAbsent
        | DurableTurnOutcome::RunEndedAtRelease
        | DurableTurnOutcome::RunAbsent) => panic!("the turn of the owner gives {other:?}"),
    }
}

/// The definitions of a walk. The step and its sibling share a limit of one
/// place in the walk that has a sibling. The step is started first, so it holds
/// the place.
fn configuration(walk: StepWalk) -> HarnessConfig {
    let limit = match walk {
        StepWalk::Alone => None,
        StepWalk::WithAWaitingSibling => Some(RunLimitBinding {
            limit_name: ONE_PLACE_LIMIT.to_owned(),
            scope: RunLimitScope::WholeLimit,
        }),
    };
    let owner = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(OWNER)
    };
    let mut configuration = HarnessConfig::default()
        .with_run_limit(one_place_limit(ONE_PLACE_LIMIT))
        .with_task(STEP_TASK, limit.clone())
        .with_task(SIBLING_TASK, limit)
        .with_task_options(STEP_TASK, options_with_one_retry())
        .with_workflow(owner);
    configuration
        .error_codes
        .extend([RETRIED_CODE, FINAL_CODE].map(str::to_owned));
    configuration
}

impl Machine for StepWorld {
    type Start = FirstTurnRan;
    type State = StepState;
    type Event = StepEvent;
    type Answer = StepAnswer;
    type Subject = StepSubject;

    fn starts(&self) -> Vec<(FirstTurnRan, StepState)> {
        step_starts()
    }

    fn events(&self) -> Vec<StepEvent> {
        self.walk.events()
    }

    fn table(&self, state: StepState, event: StepEvent) -> Row {
        step_table(state, event)
    }

    fn start(&self, _start: FirstTurnRan) -> BoxFuture<'_, StepSubject> {
        Box::pin(self.start_the_owner())
    }

    fn send<'a>(
        &'a self,
        subject: &'a mut StepSubject,
        event: StepEvent,
    ) -> BoxFuture<'a, StepAnswer> {
        Box::pin(self.send_event(subject, event))
    }

    fn state<'a>(&'a self, subject: &'a StepSubject) -> BoxFuture<'a, Result<StepState, String>> {
        Box::pin(self.read_step(subject))
    }

    fn settle(&self, subject: StepSubject) -> BoxFuture<'_, Vec<String>> {
        Box::pin(self.settle_step(subject))
    }

    fn clear(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.delete_open_work())
    }
}
