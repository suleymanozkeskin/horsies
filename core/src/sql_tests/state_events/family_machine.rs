//! The walk over a parent run and its child run, as a machine: the production function
//! of each event, and the read of both runs from their rows.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use futures::future::BoxFuture;
use tokio_postgres::Row as TableRow;
use uuid::Uuid;

use super::family_table::{
    family_table, ChildStep, Family, FamilyEvent, OpenParent, Parent, ParentCode, ParentWakeUp,
    Row, ToPassOn, FAMILY_EVENTS, FAMILY_START,
};
use super::run_rows::{ending_of, paused_by, run_state_of};
use super::run_starts::RunStart;
use super::run_table::{Does, Entry, RunAnswer, RunEvent, RunState};
use super::run_world::{
    answer_of_turn, end_of, LimitOfTheWalk, RunSubject, RunWorld, WalkWorkflow,
};
use super::standing::{Command, RunningSteps, Standing};
use super::walk::Machine;
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext,
    DurableRunOptions,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::stored_run::DurableStepState;

/// Test tuning: a parent and its child settle in far fewer steps.
const SETTLE_STEPS: usize = 40;

/// The parent, its entry, its step of the child, and what its inbox holds.
const READ_PARENT: &str = "\
SELECT r.state, r.pause_reason, r.intended_end, r.ending_task_policy, \
       q.state AS entry_state, q.due_at <= perennial.perennial_now() AS entry_is_due, \
       s.state AS child_step_state, \
       EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_inbox i \
               WHERE i.workflow_run_id = r.id AND i.kind = 4 AND i.command IN (1, 2)) \
           AS has_a_change_to_pass_on, \
       EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_inbox i \
               WHERE i.workflow_run_id = r.id AND i.kind = 3) AS is_told_of_the_end \
FROM perennial.perennial_workflow_runs r \
LEFT JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id \
LEFT JOIN perennial.perennial_workflow_run_steps s ON s.workflow_run_id = r.id AND s.kind = 4 \
WHERE r.id = $1";

/// How the one run of the walk starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ParentStartedItsChild;

pub(super) struct FamilySubject {
    parent: RunSubject,
    child: RunSubject,
}

pub(super) struct FamilyMachine {
    world: RunWorld,
}

/// Whether a wake-up of a run was due, and began.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextWakeUp {
    NothingDue,
    Begun,
}

impl FamilyMachine {
    pub(super) async fn new() -> Self {
        let world = RunWorld::new(LimitOfTheWalk::NoLimit).await;
        Self { world }
    }

    pub(super) async fn teardown(self) {
        self.world.teardown().await;
    }

    /// Starts the parent and runs its first turn, which starts the child.
    async fn start_family(&self) -> FamilySubject {
        self.world.reset_the_clock().await;
        let workflow = WalkWorkflow::Parent;
        let mut parent = self.world.start_run(workflow, RunStart::Now).await;
        let first = self.begin_next_wake_up(&mut parent).await;
        assert_eq!(first, NextWakeUp::Begun, "the first wake-up of the parent");
        let answer = self
            .code_runs(&mut parent, ParentCode::AwaitsTheChild)
            .await;
        assert_eq!(answer, RunAnswer::Suspended, "the first turn of the parent");
        let child: Uuid = self
            .world
            .h
            .db
            .client()
            .query_one(
                "SELECT child_workflow_run_id FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND kind = 4",
                &[&parent.run],
            )
            .await
            .expect("read the child")
            .get(0);
        let child = RunSubject::new(WalkWorkflow::Function, child);
        FamilySubject { parent, child }
    }

    async fn begin_next_wake_up(&self, run: &mut RunSubject) -> NextWakeUp {
        let claimed = Box::pin(self.world.send_event(run, RunEvent::Claim)).await;
        if claimed == RunAnswer::NothingDue {
            return NextWakeUp::NothingDue;
        }
        let begun = Box::pin(self.world.send_event(run, RunEvent::Begin)).await;
        assert_eq!(begun, RunAnswer::Begun, "the begin of a claimed wake-up");
        NextWakeUp::Begun
    }

    /// Runs the code of the parent in its begun wake-up.
    async fn code_runs(&self, parent: &mut RunSubject, code: ParentCode) -> RunAnswer {
        let begun = self.world.begun_of(parent);
        let options = DurableRunOptions::for_test_url(self.world.h.db.url());
        let pool = Arc::clone(&self.world.h.pool);
        let report = Box::pin(run_durable_wake_up(
            pool,
            StatementLog::Off,
            &begun,
            &options,
            move |ctx| Box::pin(code_of_the_parent(ctx, code)),
        ))
        .await
        .expect("the turn of the parent");
        parent.gave_its_wake_up_back();
        answer_of_turn(&report.outcome)
    }

    /// Runs the next wake-up of `run` up to its `end`, when one is due.
    async fn wake_up_with(&self, run: &mut RunSubject, end: RunEvent) -> RunAnswer {
        match self.begin_next_wake_up(run).await {
            NextWakeUp::NothingDue => RunAnswer::NothingDue,
            NextWakeUp::Begun => Box::pin(self.world.send_event(run, end)).await,
        }
    }

    async fn send_event(&self, family: &mut FamilySubject, event: FamilyEvent) -> RunAnswer {
        let FamilySubject { parent, child } = family;
        match event {
            FamilyEvent::OnParent(command) => {
                Box::pin(self.world.send_event(parent, RunEvent::Command(command))).await
            }
            FamilyEvent::ParentTurn(code) => match self.begin_next_wake_up(parent).await {
                NextWakeUp::NothingDue => RunAnswer::NothingDue,
                NextWakeUp::Begun => self.code_runs(parent, code).await,
            },
            FamilyEvent::ParentCrashes => self.wake_up_with(parent, RunEvent::CrashAtLimit).await,
            FamilyEvent::OnChild(command) => {
                Box::pin(self.world.send_event(child, RunEvent::Command(command))).await
            }
            FamilyEvent::ChildTurn(does) => self.wake_up_with(child, RunEvent::Turn(does)).await,
            FamilyEvent::ChildCrashes => self.wake_up_with(child, RunEvent::CrashAtLimit).await,
        }
    }

    async fn read_family(&self, family: &FamilySubject) -> Result<Family, String> {
        let child = self
            .world
            .read_state(family.child.run)
            .await
            .map_err(|wrong| format!("the child: {wrong}"))?;
        let row = self
            .world
            .h
            .db
            .client()
            .query_one(READ_PARENT, &[&family.parent.run])
            .await
            .expect("read the parent");
        let parent = parent_of(&row).map_err(|wrong| format!("the parent: {wrong}"))?;
        let is_told: bool = row.get("is_told_of_the_end");
        match (parent, child) {
            (Parent::Open(open), RunState::Ended(_))
                if open.child_step == ChildStep::Open && !is_told =>
            {
                Err("the child has ended, and nothing tells its parent".to_owned())
            }
            (parent, child) => Ok(Family { parent, child }),
        }
    }

    // --- the end of a chain ---------------------------------------------------------

    /// The next event that brings both runs nearer to their end. The error side says
    /// why there is none.
    fn next_to_settle(family: Family) -> Result<FamilyEvent, String> {
        let cancel = Command::Cancel(RunningSteps::Stop);
        let child_is_due = match family.child {
            RunState::Open(child) => child.entry == Entry::Due,
            RunState::Ended(_) => false,
        };
        if child_is_due {
            return Ok(FamilyEvent::ChildTurn(Does::Return));
        }
        let parent = match family.parent {
            Parent::Ended(_) => return Err("the parent ended before its child".to_owned()),
            Parent::Open(parent) => parent,
        };
        match (parent.wake_up, parent.standing, family.child) {
            (ParentWakeUp::Due, _, _) => Ok(FamilyEvent::ParentTurn(ParentCode::Returns)),
            (
                ParentWakeUp::NotArmed,
                Standing::Active
                | Standing::Paused(_)
                | Standing::Quarantined
                | Standing::QuarantinedWhilePaused(_)
                | Standing::QuarantinedWhileEnding(_),
                _,
            ) => Ok(FamilyEvent::OnParent(cancel)),
            (ParentWakeUp::NotArmed, Standing::Ending(_), RunState::Open(child)) => {
                match child.standing {
                    Standing::QuarantinedWhileEnding(_) => Ok(FamilyEvent::OnChild(cancel)),
                    Standing::Active
                    | Standing::Paused(_)
                    | Standing::Quarantined
                    | Standing::QuarantinedWhilePaused(_)
                    | Standing::Ending(_) => Err(format!(
                        "the ending waits for a child that waits: {child:?}"
                    )),
                }
            }
            (ParentWakeUp::NotArmed, Standing::Ending(_), RunState::Ended(_)) => {
                Err("the ending does not see the end of its child".to_owned())
            }
        }
    }

    async fn settle_family(&self, mut subject: FamilySubject) -> Vec<String> {
        for _ in 0..SETTLE_STEPS {
            let family = match self.read_family(&subject).await {
                Ok(family) => family,
                Err(unknown) => return vec![unknown],
            };
            if let (Parent::Ended(_), RunState::Ended(_)) = (family.parent, family.child) {
                let mut left = self.world.leftovers(subject.parent.run).await;
                left.extend(self.world.leftovers(subject.child.run).await);
                return left;
            }
            match Self::next_to_settle(family) {
                Ok(event) => {
                    let _answer = self.send_event(&mut subject, event).await;
                }
                Err(stuck) => return vec![stuck],
            }
        }
        vec![format!("the two runs do not end in {SETTLE_STEPS} steps")]
    }
}

/// Starts the child, or replays its start, and goes on as `code` says.
///
/// Errors: the suspend of the wait for an open child, and the refusals of the engine,
/// as the code of a durable function passes them on.
async fn code_of_the_parent(
    ctx: &mut DurableContext,
    code: ParentCode,
) -> Result<DurableBodyResult, DurableBodyError> {
    let request = DurableChildRequest::new(WalkWorkflow::Function.name(), b"{}".to_vec());
    let child = ctx.start_child(request).await?;
    match code {
        ParentCode::AwaitsTheChild => {
            let _outcome = ctx.await_step(child)?;
        }
        ParentCode::Returns => {}
    }
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn parent_of(row: &TableRow) -> Result<Parent, String> {
    let state = run_state_of(row.get("state"))?;
    let standing = match state {
        WorkflowRunState::Completed
        | WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired => return end_of(state).map(Parent::Ended),
        WorkflowRunState::Active => Standing::Active,
        WorkflowRunState::Paused => Standing::Paused(paused_by(row)?),
        WorkflowRunState::Quarantined => Standing::Quarantined,
        WorkflowRunState::QuarantinedWhilePaused => {
            Standing::QuarantinedWhilePaused(paused_by(row)?)
        }
        WorkflowRunState::Ending => Standing::Ending(ending_of(row)?),
        WorkflowRunState::QuarantinedWhileEnding => {
            Standing::QuarantinedWhileEnding(ending_of(row)?)
        }
    };
    Ok(Parent::Open(OpenParent {
        standing,
        wake_up: wake_up_of(row)?,
        to_pass_on: to_pass_on_of(row, standing),
        child_step: child_step_of(row)?,
    }))
}

fn wake_up_of(row: &TableRow) -> Result<ParentWakeUp, String> {
    let state: Option<i16> = row.get("entry_state");
    let is_due: Option<bool> = row.get("entry_is_due");
    match (state, is_due) {
        (None, None) => Ok(ParentWakeUp::NotArmed),
        (Some(1), Some(true)) => Ok(ParentWakeUp::Due),
        (state, is_due) => Err(format!("its entry is in state {state:?}, due {is_due:?}")),
    }
}

/// An ending does not look at a pause or a resume any more.
fn to_pass_on_of(row: &TableRow, standing: Standing) -> ToPassOn {
    let has_a_change: bool = row.get("has_a_change_to_pass_on");
    match (standing, has_a_change) {
        (
            Standing::Active
            | Standing::Paused(_)
            | Standing::Quarantined
            | Standing::QuarantinedWhilePaused(_),
            true,
        ) => ToPassOn::HowItStands,
        (_, _) => ToPassOn::Nothing,
    }
}

fn child_step_of(row: &TableRow) -> Result<ChildStep, String> {
    let state: Option<i16> = row.get("child_step_state");
    match state.and_then(DurableStepState::from_db_code) {
        Some(DurableStepState::Started) => Ok(ChildStep::Open),
        Some(
            DurableStepState::Succeeded | DurableStepState::Failed | DurableStepState::Cancelled,
        ) => Ok(ChildStep::HasEnded),
        other @ (Some(
            DurableStepState::Pending
            | DurableStepState::Ready
            | DurableStepState::Skipped
            | DurableStepState::KeptRunning,
        )
        | None) => Err(format!("its step of the child is in state {other:?}")),
    }
}

impl Machine for FamilyMachine {
    type Start = ParentStartedItsChild;
    type State = Family;
    type Event = FamilyEvent;
    type Answer = RunAnswer;
    type Subject = FamilySubject;

    fn starts(&self) -> Vec<(ParentStartedItsChild, Family)> {
        vec![(ParentStartedItsChild, FAMILY_START)]
    }

    fn events(&self) -> Vec<FamilyEvent> {
        FAMILY_EVENTS.to_vec()
    }

    fn table(&self, family: Family, event: FamilyEvent) -> Row {
        family_table(family, event)
    }

    fn start(&self, _start: ParentStartedItsChild) -> BoxFuture<'_, FamilySubject> {
        Box::pin(self.start_family())
    }

    fn send<'a>(
        &'a self,
        family: &'a mut FamilySubject,
        event: FamilyEvent,
    ) -> BoxFuture<'a, RunAnswer> {
        Box::pin(self.send_event(family, event))
    }

    fn state<'a>(&'a self, family: &'a FamilySubject) -> BoxFuture<'a, Result<Family, String>> {
        Box::pin(self.read_family(family))
    }

    fn settle(&self, family: FamilySubject) -> BoxFuture<'_, Vec<String>> {
        Box::pin(self.settle_family(family))
    }

    fn clear(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.world.delete_open_work())
    }
}
