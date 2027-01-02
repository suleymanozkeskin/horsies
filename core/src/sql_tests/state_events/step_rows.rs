//! The state of a step and its owner, read from their rows, and what an ended
//! owner must not leave behind.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Row;
use uuid::Uuid;

use super::attempt_worker::revive_the_workers;
use super::run_rows::paused_by;
use super::standing::{End, Ending, EndsAs, RunningSteps, Standing};
use super::step_table::{
    HowStepEnded, Owner, OwnerWakeUp, StepAt, StepPlace, StepState, StepStop, StepTry,
};
use super::step_world::{StepSubject, StepWorld};
use super::task_table::Stop;
use perennial_core_model::catalog::{
    AttemptEndedBy, EndingTaskPolicy, RunEndKind, WorkflowRunState,
};
use perennial_core_model::core::lifecycle::AttemptQueueState;

/// The event numbers come from a sequence: no quarantine has this one.
const QUARANTINE_OF_NO_RUN: i64 = i64::MAX;

/// The owner `$1` with its wake-up entry, and the task run `$2` of its step with
/// its entry and its end.
const READ_STEP: &str = "\
SELECT r.state AS owner_state, r.pause_reason, r.intended_end, r.ending_task_policy, \
       w.state AS wake_up_state, w.due_at <= perennial.perennial_now() AS wake_up_is_due, \
       q.state AS entry_state, q.attempt, q.stop_cause, \
       q.due_at <= perennial.perennial_now() AS entry_is_due, \
       e.outcome, e.ended_by \
FROM perennial.perennial_workflow_runs r \
LEFT JOIN perennial.perennial_wake_up_queue w ON w.workflow_run_id = r.id \
LEFT JOIN perennial.perennial_attempt_queue q ON q.task_run_id = $2 \
LEFT JOIN perennial.perennial_task_run_ends e ON e.task_run_id = $2 \
WHERE r.id = $1";

/// The tables of open work. The database has one open owner at a time, so they
/// are empty after its end.
const OPEN_WORK: [&str; 11] = [
    "perennial_wake_up_queue",
    "perennial_attempt_queue",
    "perennial_workflow_run_inbox",
    "perennial_workflow_run_open_waits",
    "perennial_workflow_run_wait_answers",
    "perennial_workflow_run_ready_steps",
    "perennial_workflow_run_quarantines",
    "perennial_run_change_waiters",
    "perennial_run_limit_waiters",
    "perennial_run_limit_places",
    "perennial_run_limit_keys",
];

/// What an ended owner `$1` has none of, with the count of it.
const NEVER_OPEN_AFTER_THE_END: [(&str, &str); 2] = [
    (
        "open steps in its journal",
        "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
         WHERE workflow_run_id = $1 AND state IN (1, 2, 3)",
    ),
    (
        "step task runs with no end",
        "SELECT count(*) FROM perennial.perennial_task_runs t \
         WHERE t.workflow_run_id = $1 AND NOT EXISTS ( \
             SELECT 1 FROM perennial.perennial_task_run_ends e WHERE e.task_run_id = t.id)",
    ),
];

impl StepWorld {
    /// Runs one statement of the test on the connection of the harness.
    pub(super) async fn execute(&self, sql: &str) {
        self.h
            .db
            .client()
            .batch_execute(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    /// The one row of `sql` for the run `id`.
    async fn read(&self, sql: &str, id: Uuid) -> Row {
        self.h
            .db
            .client()
            .query_one(sql, &[&id])
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    }

    /// The state of `subject`. The error side names a combination of rows that
    /// no state of the table has.
    pub(super) async fn read_step(&self, subject: &StepSubject) -> Result<StepState, String> {
        let row = self
            .h
            .db
            .client()
            .query_one(READ_STEP, &[&subject.owner, &subject.step])
            .await
            .expect("read the owner and its step");
        Ok(StepState {
            owner: owner_of(&row)?,
            step: step_of(&row)?,
        })
    }

    /// The task run of the step that the owner started first.
    pub(super) async fn first_step_of(&self, owner: Uuid) -> Uuid {
        let sql = "SELECT task_run_id FROM perennial.perennial_workflow_run_steps \
                   WHERE workflow_run_id = $1 AND task_run_id IS NOT NULL \
                   ORDER BY step_seq LIMIT 1";
        self.read(sql, owner).await.get(0)
    }

    pub(super) async fn owner_is_due(&self, owner: Uuid) -> bool {
        let sql = "SELECT EXISTS (SELECT 1 FROM perennial.perennial_wake_up_queue \
                   WHERE workflow_run_id = $1 AND state = 1 \
                   AND due_at <= perennial.perennial_now())";
        self.read(sql, owner).await.get(0)
    }

    /// Whether the journal holds a call of `stop_steps` (kind 15).
    pub(super) async fn journal_has_a_stop(&self, owner: Uuid) -> bool {
        let sql = "SELECT EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_steps \
                   WHERE workflow_run_id = $1 AND kind = 15)";
        self.read(sql, owner).await.get(0)
    }

    /// Whether the attempt of `step` was asked to stop, as its worker learns it.
    pub(super) async fn stop_request_of(&self, step: Uuid) -> Stop {
        let sql = "SELECT EXISTS (SELECT 1 FROM perennial.perennial_attempt_queue \
                   WHERE task_run_id = $1 AND state = 5)";
        let is_requested: bool = self.read(sql, step).await.get(0);
        match is_requested {
            true => Stop::Requested,
            false => Stop::NotRequested,
        }
    }

    /// The error code of the end of `step`, when it has one.
    pub(super) async fn end_code_of(&self, step: Uuid) -> Option<String> {
        let sql = "SELECT (SELECT c.code FROM perennial.perennial_task_run_ends e \
                   JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
                   WHERE e.task_run_id = $1)";
        self.read(sql, step).await.get(0)
    }

    /// The current quarantine of the owner, or one of no run.
    pub(super) async fn quarantine_of(&self, owner: Uuid) -> i64 {
        let sql =
            "SELECT quarantine_event_seq FROM perennial.perennial_workflow_runs WHERE id = $1";
        let current: Option<i64> = self.read(sql, owner).await.get(0);
        current.unwrap_or(QUARANTINE_OF_NO_RUN)
    }

    /// One text for each kind of row that the ended `owner` left behind.
    pub(super) async fn left_behind(&self, owner: Uuid) -> Vec<String> {
        let mut left = Vec::new();
        for table in OPEN_WORK {
            let sql = format!("SELECT count(*) FROM perennial.{table}");
            let count: i64 = self
                .h
                .db
                .client()
                .query_one(&sql, &[])
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .get(0);
            if count > 0 {
                left.push(format!("the ended owner leaves {count} rows in {table}"));
            }
        }
        for (what, sql) in NEVER_OPEN_AFTER_THE_END {
            let count: i64 = self.read(sql, owner).await.get(0);
            if count > 0 {
                left.push(format!("the ended owner leaves {count} {what}"));
            }
        }
        left
    }

    /// Removes every open run, after a pair that broke.
    pub(super) async fn delete_open_work(&self) {
        for table in OPEN_WORK {
            self.execute(&format!("DELETE FROM perennial.{table}"))
                .await;
        }
        revive_the_workers(self.h.db.client()).await;
    }
}

// --- the owner -----------------------------------------------------------------

fn owner_of(row: &Row) -> Result<Owner, String> {
    let code: i16 = row.get("owner_state");
    let state =
        WorkflowRunState::from_db_code(code).ok_or_else(|| format!("the run state {code}"))?;
    let standing = match state {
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
        WorkflowRunState::Completed => return Ok(Owner::Ended(End::Completed)),
        WorkflowRunState::Failed => return Ok(Owner::Ended(End::Failed)),
        WorkflowRunState::Cancelled => return Ok(Owner::Ended(End::Cancelled)),
        WorkflowRunState::Expired => return Ok(Owner::Ended(End::Expired)),
    };
    let wake_up = wake_up_of(row)?;
    Ok(Owner::Open { standing, wake_up })
}

/// The walk leaves no wake-up claimed, and no wait of its code has a time.
fn wake_up_of(row: &Row) -> Result<OwnerWakeUp, String> {
    let state: Option<i16> = row.get("wake_up_state");
    let is_due: Option<bool> = row.get("wake_up_is_due");
    match (state, is_due) {
        (None, None) => Ok(OwnerWakeUp::NotArmed),
        (Some(1), Some(true)) => Ok(OwnerWakeUp::Due),
        (state, is_due) => Err(format!(
            "a wake-up of the owner in state {state:?}, due {is_due:?}"
        )),
    }
}

fn ending_of(row: &Row) -> Result<Ending, String> {
    let intended: Option<i16> = row.get("intended_end");
    let policy: Option<i16> = row.get("ending_task_policy");
    let to = match intended.and_then(WorkflowRunState::from_db_code) {
        Some(WorkflowRunState::Failed) => EndsAs::Failed,
        Some(WorkflowRunState::Cancelled) => EndsAs::Cancelled,
        Some(WorkflowRunState::Expired) => EndsAs::Expired,
        _ => return Err(format!("an ending with the end {intended:?}")),
    };
    let running_steps = match policy.and_then(EndingTaskPolicy::from_db_code) {
        Some(EndingTaskPolicy::WaitingOrClaimedOnly) => RunningSteps::Finish,
        Some(EndingTaskPolicy::IncludeRunning) => RunningSteps::Stop,
        None => return Err(format!("an ending with the policy {policy:?}")),
    };
    Ok(Ending { to, running_steps })
}

// --- the step --------------------------------------------------------------------

fn step_of(row: &Row) -> Result<StepAt, String> {
    let entry: Option<i16> = row.get("entry_state");
    let outcome: Option<i16> = row.get("outcome");
    match (entry.map(AttemptQueueState::from_db_code), outcome) {
        (Some(Some(state)), None) => in_the_queue(row, state),
        (None, Some(outcome)) => how_ended(row, outcome).map(StepAt::Ended),
        (Some(None), None) => Err(format!("the entry state {entry:?}")),
        (Some(_), Some(_)) => Err("the step has an entry and an end".to_owned()),
        (None, None) => Err("the step has no entry and no end".to_owned()),
    }
}

fn in_the_queue(row: &Row, state: AttemptQueueState) -> Result<StepAt, String> {
    let is_due: bool = row.get("entry_is_due");
    let number: i16 = row.get("attempt");
    let attempt = match number {
        1 => StepTry::First,
        2 => StepTry::Last,
        more => return Err(format!("the attempt {more} of a step with two")),
    };
    let place = match state {
        AttemptQueueState::Waiting if is_due => StepPlace::Due,
        AttemptQueueState::Waiting => StepPlace::DueLater,
        AttemptQueueState::Claimed => StepPlace::Claimed,
        AttemptQueueState::Parked if is_due => StepPlace::Parked,
        AttemptQueueState::Parked => StepPlace::ParkedDueLater,
        AttemptQueueState::Begun => {
            let stop = StepStop::NotRequested;
            return Ok(StepAt::Runs { stop, attempt });
        }
        AttemptQueueState::StopRequested => {
            let stop = stop_of(row)?;
            return Ok(StepAt::Runs { stop, attempt });
        }
        AttemptQueueState::WaitsForLimitPlace | AttemptQueueState::ArrivesWhenDue => {
            return Err("the step that started first waits for its limit".to_owned())
        }
    };
    Ok(StepAt::Waits { place, attempt })
}

fn stop_of(row: &Row) -> Result<StepStop, String> {
    let cause: Option<i16> = row.get("stop_cause");
    match cause.and_then(AttemptEndedBy::from_db_code) {
        Some(AttemptEndedBy::WorkflowRunEnding) => Ok(StepStop::ByTheEnding),
        Some(AttemptEndedBy::StoppedByWorkflowCode) => Ok(StepStop::ByTheCode),
        _ => Err(format!("a stop of a step with the cause {cause:?}")),
    }
}

fn how_ended(row: &Row, outcome: i16) -> Result<HowStepEnded, String> {
    let ended_by: Option<i16> = row.get("ended_by");
    let facts = (
        RunEndKind::from_db_code(outcome),
        ended_by.and_then(AttemptEndedBy::from_db_code),
    );
    match facts {
        (Some(RunEndKind::Completed), Some(AttemptEndedBy::Worker)) => Ok(HowStepEnded::Completed),
        (Some(RunEndKind::Failed), Some(AttemptEndedBy::Worker)) => Ok(HowStepEnded::Failed),
        (Some(RunEndKind::Failed), Some(AttemptEndedBy::Recovery)) => {
            Ok(HowStepEnded::LostWithWorker)
        }
        (Some(RunEndKind::Cancelled), Some(AttemptEndedBy::WorkflowRunEnding)) => {
            Ok(HowStepEnded::StoppedByTheEnding)
        }
        (Some(RunEndKind::Cancelled), Some(AttemptEndedBy::StoppedByWorkflowCode)) => {
            Ok(HowStepEnded::StoppedByTheCode)
        }
        (_, _) => Err(format!("the end {facts:?} of a step")),
    }
}
