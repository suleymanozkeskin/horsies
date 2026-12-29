//! The walk over the runs that move to another version, as a machine: the production
//! function of each event, and the read of the state from the rows.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use futures::future::BoxFuture;
use uuid::Uuid;

use super::limit_table::Deadline;
use super::move_table::{
    move_starts, move_table, Code, Move, MoveEntry, MoveEvent, MoveState, MovingRun, Record, Row,
    MOVE_EVENTS,
};
use super::run_starts::RunStart;
use super::run_table::{
    Body, Does, Entry, OpenRun, RunAnswer, RunEvent, RunState, TimedEnd, Timer,
};
use super::run_world::{LimitOfTheWalk, RunSubject, RunWorld, WalkWorkflow};
use super::standing::Command;
use super::walk::Machine;

/// The versions of a run: the one that it has, the one that it is to move to, and the
/// one of the route of its entry.
const READ_VERSIONS: &str = "\
SELECT r.pending_version_id IS NOT NULL AS move_is_pending, \
       c.workflow_version_id = r.workflow_version_id AS held_for_its_version, \
       c.workflow_version_id = coalesce(r.pending_version_id, r.workflow_version_id) \
           AS held_for_the_next_version \
FROM perennial.perennial_workflow_runs r \
LEFT JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id \
LEFT JOIN perennial.perennial_claim_routes c ON c.route_id = q.route_id \
WHERE r.id = $1";

pub(super) struct MoveMachine {
    world: RunWorld,
}

impl MoveMachine {
    pub(super) async fn new() -> Self {
        let world = RunWorld::new(LimitOfTheWalk::NoLimit).await;
        Self { world }
    }

    pub(super) async fn teardown(self) {
        self.world.teardown().await;
    }

    async fn start_run(&self, start: RunStart) -> RunSubject {
        self.world.reset_the_clock().await;
        self.world.start_run(WalkWorkflow::Function, start).await
    }

    async fn send_event(&self, subject: &mut RunSubject, event: MoveEvent) -> RunAnswer {
        let event = match event {
            MoveEvent::MoveToTheOtherVersion => {
                return self.world.move_to_the_other_version(subject.run).await
            }
            MoveEvent::Turn(Code::Differs) => {
                return Box::pin(self.world.turn_of_other_code(subject)).await
            }
            MoveEvent::MoveToItsOwnVersion => RunEvent::Command(Command::MoveToOwnVersion),
            MoveEvent::Command(command) => RunEvent::Command(command),
            MoveEvent::Signal => RunEvent::Signal,
            MoveEvent::Claim => RunEvent::Claim,
            MoveEvent::Begin => RunEvent::Begin,
            MoveEvent::Turn(Code::WaitsAgain) => RunEvent::Turn(Does::WaitForSignal),
            MoveEvent::Turn(Code::Returns) => RunEvent::Turn(Does::Return),
            MoveEvent::Crash => RunEvent::Crash,
            MoveEvent::CrashAtLimit => RunEvent::CrashAtLimit,
            MoveEvent::HourPasses => RunEvent::HourPasses,
        };
        Box::pin(self.world.send_event(subject, event)).await
    }

    async fn read_state(&self, run: Uuid) -> Result<MoveState, String> {
        let open = match self.world.read_state(run).await? {
            RunState::Ended(end) => return Ok(MoveState::Ended(end)),
            RunState::Open(open) => open,
        };
        let row = self
            .world
            .h
            .db
            .client()
            .query_one(READ_VERSIONS, &[&run])
            .await
            .expect("read the versions of the run");
        let held = HeldFor {
            its_version: row.get("held_for_its_version"),
            the_next_version: row.get("held_for_the_next_version"),
        };
        let recorded = self.world.recorded_steps(run).await;
        Ok(MoveState::Open(MovingRun {
            standing: open.standing,
            entry: entry_of(open, held)?,
            to_other: match row.get("move_is_pending") {
                true => Move::Pending,
                false => Move::NotAsked,
            },
            record: record_of(open.body, recorded)?,
            deadline: deadline_of(open.timer)?,
        }))
    }
}

/// The version of the route of the entry. `None`: the run has no entry.
#[derive(Debug, Clone, Copy)]
struct HeldFor {
    its_version: Option<bool>,
    the_next_version: Option<bool>,
}

fn entry_of(run: OpenRun, held: HeldFor) -> Result<MoveEntry, String> {
    match (run.entry, held.its_version, held.the_next_version) {
        (Entry::Absent, None, None) => Ok(MoveEntry::Absent),
        (Entry::Due, Some(_), Some(_)) => Ok(MoveEntry::Due),
        (Entry::Later, Some(_), Some(_)) => Ok(MoveEntry::Later),
        (Entry::Claimed, Some(_), Some(true)) => Ok(MoveEntry::ClaimedForItsVersion),
        (Entry::Claimed, Some(_), Some(false)) => Ok(MoveEntry::ClaimedForAnotherVersion),
        (Entry::Begun, Some(true), Some(_)) => Ok(MoveEntry::RunsItsCode),
        (Entry::Begun, Some(false), Some(_)) => Ok(MoveEntry::ReplaysTheOtherCode),
        (Entry::BegunBeforeTheEnding, Some(_), Some(_)) => Ok(MoveEntry::BegunBeforeTheEnding),
        (entry, _, _) => Err(format!("{entry:?} on a route {held:?}")),
    }
}

fn record_of(body: Body, recorded: i64) -> Result<Record, String> {
    match body {
        Body::GoesOn if recorded == 0 => Ok(Record::Empty),
        Body::GoesOn => Ok(Record::Answered),
        Body::WaitsForSignal => Ok(Record::OpenWait),
        other @ (Body::StartsLater
        | Body::WaitsForTime
        | Body::WaitsForRetry(_)
        | Body::WaitsForStep(_)) => Err(format!("no code of the walk stands at {other:?}")),
    }
}

fn deadline_of(timer: Timer) -> Result<Deadline, String> {
    match timer {
        Timer::NotSet => Ok(Deadline::NotSet),
        Timer::Ahead(TimedEnd::Deadline) => Ok(Deadline::Ahead),
        Timer::Passed(TimedEnd::Deadline) => Ok(Deadline::Passed),
        Timer::Ahead(TimedEnd::EndWindow) | Timer::Passed(TimedEnd::EndWindow) => {
            Err("an end window that nothing asked for".to_owned())
        }
    }
}

impl Machine for MoveMachine {
    type Start = RunStart;
    type State = MoveState;
    type Event = MoveEvent;
    type Answer = RunAnswer;
    type Subject = RunSubject;

    fn starts(&self) -> Vec<(RunStart, MoveState)> {
        move_starts()
    }

    fn events(&self) -> Vec<MoveEvent> {
        MOVE_EVENTS.to_vec()
    }

    fn table(&self, state: MoveState, event: MoveEvent) -> Row {
        move_table(state, event)
    }

    fn start(&self, start: RunStart) -> BoxFuture<'_, RunSubject> {
        Box::pin(self.start_run(start))
    }

    fn send<'a>(
        &'a self,
        subject: &'a mut RunSubject,
        event: MoveEvent,
    ) -> BoxFuture<'a, RunAnswer> {
        Box::pin(self.send_event(subject, event))
    }

    fn state<'a>(&'a self, subject: &'a RunSubject) -> BoxFuture<'a, Result<MoveState, String>> {
        Box::pin(self.read_state(subject.run))
    }

    fn settle(&self, subject: RunSubject) -> BoxFuture<'_, Vec<String>> {
        Box::pin(self.world.settle_run(subject))
    }

    fn clear(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.world.delete_open_work())
    }
}
