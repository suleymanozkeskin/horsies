//! The walk over the runs at a run limit, as a machine: the production function of
//! each event, and the read of the state from the rows.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use futures::future::BoxFuture;
use tokio_postgres::Row;
use uuid::Uuid;

use super::limit_table::{
    limit_events, limit_starts, limit_table, Deadline, Holder, LimitAnswer, LimitEvent, LimitStart,
    LimitState, LimitedRun, ParentCancel, Place,
};
use super::run_rows::{ending_of, paused_by, run_state_of};
use super::run_starts::RunStart;
use super::run_table::{Does, ParentCommand, RunAnswer, RunEvent};
use super::run_world::{end_of, LimitOfTheWalk, RunSubject, RunWorld, WalkWorkflow};
use super::standing::{RunningSteps, Standing};
use super::walk::{Gives, Machine};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::expiry_and_orphans::run_wake_up_deadline_pass;
use perennial_core_store::broker::run_limits::run_workflow_arrival_pass;

/// Test tuning: above the open runs of the walk.
const PASS_BATCH: i32 = 10;
/// Test tuning: a run settles in far fewer steps.
const SETTLE_STEPS: usize = 10;

/// The run, its entry, and who stands where at the run limit.
const READ_LIMITED_RUN: &str = "\
SELECT r.state, r.pause_reason, r.intended_end, r.ending_task_policy, \
       r.deadline <= perennial.perennial_now() AS deadline_has_passed, \
       r.wake_up_generation IS NOT NULL AS had_a_wake_up, \
       EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_inbox i \
               WHERE i.workflow_run_id = r.id AND i.kind = 4 AND i.command = 3 \
                 AND i.ending_task_policy = 2) AS parent_cancels, \
       q.state AS entry_state, q.due_at <= perennial.perennial_now() AS entry_is_due, \
       EXISTS (SELECT 1 FROM perennial.perennial_run_limit_waiters w WHERE w.subject_id = r.id) \
           AS stands_in_line, \
       EXISTS (SELECT 1 FROM perennial.perennial_run_limit_places p WHERE p.holder_id = r.id) \
           AS has_the_place, \
       EXISTS (SELECT 1 FROM perennial.perennial_run_limit_places p WHERE p.holder_id <> r.id) \
           AS another_has_the_place \
FROM perennial.perennial_workflow_runs r \
LEFT JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id \
WHERE r.id = $1";

/// The counts of the limit, which are 0 when no run of it is open.
const COUNT_THE_LIMIT: &str = "\
SELECT coalesce(sum(holders), 0)::int8, coalesce(sum(waiters), 0)::int8 \
FROM perennial.perennial_run_limit_keys";

/// The other run of the limit. Its worker holds its first wake-up from the start
/// of the pair on, so no claim of the pair takes it.
enum OtherRun {
    HasThePlace(Box<RunSubject>),
    HasEnded,
}

pub(super) struct LimitSubject {
    run: RunSubject,
    other: OtherRun,
}

pub(super) struct LimitMachine {
    world: RunWorld,
}

impl LimitMachine {
    pub(super) async fn new() -> Self {
        let world = RunWorld::new(LimitOfTheWalk::OnePlace).await;
        Self { world }
    }

    pub(super) async fn teardown(self) {
        self.world.teardown().await;
    }

    async fn start_subject(&self, start: LimitStart) -> LimitSubject {
        self.world.reset_the_clock().await;
        let function = WalkWorkflow::Function;
        let mut holder = self.world.start_run(function, RunStart::Now).await;
        for (event, answer) in [
            (RunEvent::Claim, RunAnswer::Claimed),
            (RunEvent::Begin, RunAnswer::Begun),
        ] {
            assert_eq!(self.world.send_event(&mut holder, event).await, answer);
        }
        let start = match start {
            LimitStart::Now => RunStart::Now,
            LimitStart::InAWhile => RunStart::InAWhile,
            LimitStart::NowWithADeadline => RunStart::NowWithADeadline,
            LimitStart::InAWhileWithADeadline => RunStart::InAWhileWithADeadline,
        };
        LimitSubject {
            run: self.world.start_run(function, start).await,
            other: OtherRun::HasThePlace(Box::new(holder)),
        }
    }

    async fn send_event(&self, subject: &mut LimitSubject, event: LimitEvent) -> LimitAnswer {
        match event {
            LimitEvent::Command(command) => {
                self.of_the_run(subject, RunEvent::Command(command)).await
            }
            LimitEvent::ParentCancels => {
                let cancel = RunEvent::FromParent(ParentCommand::Cancel);
                self.of_the_run(subject, cancel).await
            }
            LimitEvent::Signal => self.of_the_run(subject, RunEvent::Signal).await,
            LimitEvent::Claim => self.of_the_run(subject, RunEvent::Claim).await,
            LimitEvent::HolderEnds => self.end_the_holder(subject).await,
            LimitEvent::ArrivalPass => {
                let report =
                    run_workflow_arrival_pass(&self.world.h.pool, StatementLog::Off, PASS_BATCH)
                        .await
                        .expect("the arrival pass");
                LimitAnswer::PassTook(report.total_arrived())
            }
            LimitEvent::DeadlinePass => {
                let report =
                    run_wake_up_deadline_pass(&self.world.h.pool, StatementLog::Off, PASS_BATCH)
                        .await
                        .expect("the deadline pass");
                LimitAnswer::PassTook(report.total_ended())
            }
            LimitEvent::HourPasses => self.of_the_run(subject, RunEvent::HourPasses).await,
        }
    }

    /// Sends an event that a run with no limit has too.
    async fn of_the_run(&self, subject: &mut LimitSubject, event: RunEvent) -> LimitAnswer {
        let answer = Box::pin(self.world.send_event(&mut subject.run, event)).await;
        answer_of_the_run(answer)
    }

    async fn end_the_holder(&self, subject: &mut LimitSubject) -> LimitAnswer {
        match std::mem::replace(&mut subject.other, OtherRun::HasEnded) {
            OtherRun::HasEnded => LimitAnswer::HolderEndedBefore,
            OtherRun::HasThePlace(mut holder) => {
                let returns = RunEvent::Turn(Does::Return);
                let answer = Box::pin(self.world.send_event(&mut holder, returns)).await;
                assert_eq!(
                    answer,
                    RunAnswer::ReturnedCompleted,
                    "the end of the holder"
                );
                LimitAnswer::HolderEnded
            }
        }
    }

    async fn read_state(&self, run: Uuid) -> Result<LimitState, String> {
        let row = self
            .world
            .h
            .db
            .client()
            .query_one(READ_LIMITED_RUN, &[&run])
            .await
            .expect("read the run");
        let state = run_state_of(row.get("state"))?;
        let standing = match state {
            WorkflowRunState::Active => Standing::Active,
            WorkflowRunState::Paused => Standing::Paused(paused_by(&row)?),
            WorkflowRunState::Quarantined => Standing::Quarantined,
            WorkflowRunState::QuarantinedWhilePaused => {
                Standing::QuarantinedWhilePaused(paused_by(&row)?)
            }
            WorkflowRunState::Ending => Standing::Ending(ending_of(&row)?),
            WorkflowRunState::QuarantinedWhileEnding => {
                Standing::QuarantinedWhileEnding(ending_of(&row)?)
            }
            WorkflowRunState::Completed
            | WorkflowRunState::Failed
            | WorkflowRunState::Cancelled
            | WorkflowRunState::Expired => return end_of(state).map(LimitState::Ended),
        };
        if row.get("had_a_wake_up") {
            return Err("the run had a wake-up".to_owned());
        }
        let parent_cancel = parent_cancel_of(&row, standing);
        Ok(LimitState::Open(LimitedRun {
            standing,
            place: place_of(&row, standing, parent_cancel)?,
            holder: match row.get("another_has_the_place") {
                true => Holder::HasThePlace,
                false => Holder::HasEnded,
            },
            deadline: deadline_of(&row, standing),
            parent_cancel,
        }))
    }

    /// Ends the holder, brings the run to its first wake-up, and lets it end.
    async fn settle_subject(&self, mut subject: LimitSubject) -> Vec<String> {
        let _answer = self.end_the_holder(&mut subject).await;
        for _ in 0..SETTLE_STEPS {
            let event = match self.read_state(subject.run.run).await {
                Err(unknown) => return vec![unknown],
                Ok(LimitState::Ended(_)) => return self.leftovers_of(subject.run.run).await,
                Ok(LimitState::Open(run)) => match run.place {
                    Place::StartsLater => LimitEvent::HourPasses,
                    Place::Arrives => LimitEvent::ArrivalPass,
                    Place::InLine => return vec![format!("it waits for a free place: {run:?}")],
                    Place::Due | Place::Claimed => {
                        return self.settle_after_the_limit(subject).await
                    }
                },
            };
            let _answer = self.send_event(&mut subject, event).await;
        }
        vec![format!(
            "the run is still at its limit after {SETTLE_STEPS} steps"
        )]
    }

    async fn settle_after_the_limit(&self, subject: LimitSubject) -> Vec<String> {
        let run = subject.run.run;
        let mut wrong = self.world.settle_run(subject.run).await;
        wrong.extend(self.leftovers_of(run).await);
        wrong
    }

    /// The rows of open work that the ended `run` leaves, and the counts of the
    /// limit, whose runs have all ended.
    async fn leftovers_of(&self, run: Uuid) -> Vec<String> {
        let mut left = self.world.leftovers(run).await;
        let counts = self
            .world
            .h
            .db
            .client()
            .query_one(COUNT_THE_LIMIT, &[])
            .await
            .expect("count the limit");
        let (holders, waiters): (i64, i64) = (counts.get(0), counts.get(1));
        if (holders, waiters) != (0, 0) {
            left.push(format!(
                "the limit counts {holders} holders and {waiters} waiters"
            ));
        }
        left
    }
}

/// Where the run is. The rows of the limit must say the same as its entry.
fn place_of(row: &Row, standing: Standing, cancel: ParentCancel) -> Result<Place, String> {
    let entry: Option<i16> = row.get("entry_state");
    let due: Option<bool> = row.get("entry_is_due");
    let stands_in_line: bool = row.get("stands_in_line");
    let has_the_place: bool = row.get("has_the_place");
    let ends = cancel == ParentCancel::Waits || ending_policy(standing).is_some();
    match (entry, due, stands_in_line, has_the_place) {
        (Some(7), Some(false), false, false) => Ok(Place::StartsLater),
        (Some(7), Some(true), false, false) => Ok(Place::Arrives),
        (Some(6), Some(_), true, false) => Ok(Place::InLine),
        (Some(1), Some(true), false, holds) if holds || ends => Ok(Place::Due),
        (Some(2), Some(_), false, holds) if holds || ends => Ok(Place::Claimed),
        (entry, due, in_line, holds) => Err(format!(
            "entry {entry:?}, due {due:?}, in line: {in_line}, has the place: {holds}"
        )),
    }
}

/// What the ending of the run does with its running steps. `None`: it does not end.
const fn ending_policy(standing: Standing) -> Option<RunningSteps> {
    match standing {
        Standing::Ending(ending) | Standing::QuarantinedWhileEnding(ending) => {
            Some(ending.running_steps)
        }
        Standing::Active
        | Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_) => None,
    }
}

fn deadline_of(row: &Row, standing: Standing) -> Deadline {
    let passed: Option<bool> = row.get("deadline_has_passed");
    match (ending_policy(standing), passed) {
        (Some(_), _) | (None, None) => Deadline::NotSet,
        (None, Some(false)) => Deadline::Ahead,
        (None, Some(true)) => Deadline::Passed,
    }
}

fn parent_cancel_of(row: &Row, standing: Standing) -> ParentCancel {
    match (row.get("parent_cancels"), ending_policy(standing)) {
        (false, _) | (true, Some(RunningSteps::Stop)) => ParentCancel::Nothing,
        (true, None | Some(RunningSteps::Finish)) => ParentCancel::Waits,
    }
}

/// The answer of an event that a run with no limit has too.
fn answer_of_the_run(answer: RunAnswer) -> LimitAnswer {
    match answer {
        RunAnswer::CommandApplied => LimitAnswer::CommandApplied,
        RunAnswer::ParentServed => LimitAnswer::ParentServed,
        RunAnswer::CommandRefused(refused) => LimitAnswer::CommandRefused(refused),
        RunAnswer::SignalBuffered => LimitAnswer::SignalBuffered,
        RunAnswer::SignalRunEnding => LimitAnswer::SignalRunEnding,
        RunAnswer::SignalRunEnded => LimitAnswer::SignalRunEnded,
        RunAnswer::Claimed => LimitAnswer::Claimed,
        RunAnswer::NothingDue => LimitAnswer::NothingDue,
        RunAnswer::HourPassed => LimitAnswer::HourPassed,
        other @ (RunAnswer::EndRequestRecorded
        | RunAnswer::EndRequestedBefore
        | RunAnswer::SignalDelivered
        | RunAnswer::Begun
        | RunAnswer::AlreadyBegun
        | RunAnswer::LostClaim
        | RunAnswer::FoundItEnded
        | RunAnswer::MoveRecorded
        | RunAnswer::MoveRefused
        | RunAnswer::MoveSuperseded
        | RunAnswer::ReleasedToItsVersion
        | RunAnswer::Suspended
        | RunAnswer::Yielded
        | RunAnswer::PausedAtCall
        | RunAnswer::SegmentBegun
        | RunAnswer::PausedAtNewSegment
        | RunAnswer::Draining
        | RunAnswer::ReturnedCompleted
        | RunAnswer::ReturnedFailed
        | RunAnswer::ReturnedCancelled
        | RunAnswer::TurnQuarantined
        | RunAnswer::Released
        | RunAnswer::ReleaseQuarantined
        | RunAnswer::NothingToRelease
        | RunAnswer::EngineSettled
        | RunAnswer::WorkerReaped
        | RunAnswer::StepBegun
        | RunAnswer::StepParked
        | RunAnswer::StepCancelled
        | RunAnswer::StepEnded
        | RunAnswer::StepRetries
        | RunAnswer::StepLostClaim
        | RunAnswer::NoStepDue) => panic!("a run before its first wake-up answers {other:?}"),
    }
}

impl Machine for LimitMachine {
    type Start = LimitStart;
    type State = LimitState;
    type Event = LimitEvent;
    type Answer = LimitAnswer;
    type Subject = LimitSubject;

    fn starts(&self) -> Vec<(LimitStart, LimitState)> {
        limit_starts()
    }

    fn events(&self) -> Vec<LimitEvent> {
        limit_events()
    }

    fn table(&self, state: LimitState, event: LimitEvent) -> Gives<LimitState, LimitAnswer> {
        limit_table(state, event)
    }

    fn start(&self, start: LimitStart) -> BoxFuture<'_, LimitSubject> {
        Box::pin(self.start_subject(start))
    }

    fn send<'a>(
        &'a self,
        subject: &'a mut LimitSubject,
        event: LimitEvent,
    ) -> BoxFuture<'a, LimitAnswer> {
        Box::pin(self.send_event(subject, event))
    }

    fn state<'a>(&'a self, subject: &'a LimitSubject) -> BoxFuture<'a, Result<LimitState, String>> {
        Box::pin(self.read_state(subject.run.run))
    }

    fn settle(&self, subject: LimitSubject) -> BoxFuture<'_, Vec<String>> {
        Box::pin(self.settle_subject(subject))
    }

    fn clear(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.world.delete_open_work())
    }
}
