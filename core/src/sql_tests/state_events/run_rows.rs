//! The state of a run of the walk, read from its rows, and what an ended run
//! must not leave behind.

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

use super::graph_table::Stage;
use super::run_table::{
    Body, Entry, OpenRun, OwnStep, RunState, StepAttempt, TimedEnd, Timer, Told,
};
use super::run_world::{end_of, ends_as_of, RunWorld};
use super::standing::{Ending, PausedBy, RunningSteps, Standing};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};

/// The run, its entry, its one open step and what that step waits for. The
/// body of the walk makes one call at a time, so at most one step is open.
const READ_RUN: &str = "\
SELECT r.state, r.pause_reason, r.intended_end, r.ending_task_policy, \
       r.deadline <= perennial.perennial_now() AS deadline_has_passed, \
       r.end_window_ends_at <= perennial.perennial_now() AS end_window_has_closed, \
       r.wake_up_state = 2 AS wake_up_runs, \
       coalesce(r.wake_up_began_at < r.ending_started_at, false) AS it_began_before_the_ending, \
       r.wake_up_generation IS NOT NULL AS had_a_wake_up, \
       q.state AS entry_state, q.due_at <= perennial.perennial_now() AS entry_is_due, \
       EXISTS (SELECT 1 FROM perennial.perennial_claim_routes c \
               JOIN perennial.perennial_workflow_versions v \
                 ON v.workflow_version_id = c.workflow_version_id \
               WHERE c.route_id = q.route_id AND c.kind = 2 \
                 AND c.workflow_version_id = \
                     coalesce(r.pending_version_id, r.workflow_version_id) \
                 AND c.queue_id = v.wake_up_queue_id \
                 AND c.execution_mode = \
                     CASE WHEN r.state IN (3, 4, 5, 6) \
                               OR EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_inbox i \
                                          WHERE i.workflow_run_id = r.id AND i.kind = 4 \
                                            AND i.command IN (3, 5)) THEN v.execution_mode \
                          WHEN r.wake_up_placement = 2 THEN 1 \
                          ELSE v.execution_mode END) AS on_its_route, \
       s.kind AS step_kind, a.state AS attempt_state, \
       a.due_at <= perennial.perennial_now() AS attempt_is_due, \
       s.due_at <= perennial.perennial_now() AS its_time_has_come, \
       (SELECT max(u.retry_due_at) <= perennial.perennial_now() \
        FROM perennial.perennial_task_run_superseded_attempts u \
        WHERE u.task_run_id = s.task_run_id) AS its_retry_is_due, \
       EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_inbox i \
               JOIN perennial.perennial_workflow_run_signals g \
                 ON g.workflow_run_id = i.workflow_run_id AND g.signal_seq = i.signal_seq \
               WHERE i.workflow_run_id = r.id AND i.kind = 2 AND g.accept_answer = 1) \
           AS its_signal_has_come, \
       EXISTS (SELECT 1 FROM perennial.perennial_workflow_run_inbox i \
               WHERE i.workflow_run_id = r.id AND i.kind = 4 AND i.command = 3 \
                 AND i.ending_task_policy = 2) AS told_to_cancel, \
       (SELECT i.command FROM perennial.perennial_workflow_run_inbox i \
        WHERE i.workflow_run_id = r.id AND i.kind = 4 AND i.command IN (7, 8) \
        ORDER BY i.seq DESC LIMIT 1) AS told_to_change \
FROM perennial.perennial_workflow_runs r \
LEFT JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id \
LEFT JOIN perennial.perennial_workflow_run_steps s ON s.workflow_run_id = r.id AND s.state = 3 \
LEFT JOIN perennial.perennial_attempt_queue a ON a.task_run_id = s.task_run_id \
WHERE r.id = $1";

/// The tables whose rows belong to open work, with the column of the run. An
/// ended run has no row in any of them.
const OPEN_WORK: [(&str, &str); 10] = [
    ("perennial_wake_up_queue", "workflow_run_id"),
    ("perennial_attempt_queue", "workflow_run_id"),
    ("perennial_workflow_run_inbox", "workflow_run_id"),
    ("perennial_workflow_run_open_waits", "workflow_run_id"),
    ("perennial_workflow_run_wait_answers", "workflow_run_id"),
    ("perennial_workflow_run_ready_steps", "workflow_run_id"),
    ("perennial_workflow_run_quarantines", "workflow_run_id"),
    ("perennial_run_change_waiters", "waiter_run_id"),
    ("perennial_run_limit_waiters", "subject_id"),
    ("perennial_run_limit_places", "holder_id"),
];

impl RunWorld {
    /// The state of `run`. The error side names a combination of rows that no
    /// state of the table has.
    pub(super) async fn read_state(&self, run: Uuid) -> Result<RunState, String> {
        let rows = self
            .h
            .db
            .client()
            .query(READ_RUN, &[&run])
            .await
            .expect("read the run");
        let [row] = rows.as_slice() else {
            return Err(format!("{} open steps", rows.len()));
        };
        let state = run_state_of(row.get("state"))?;
        match state {
            WorkflowRunState::Completed
            | WorkflowRunState::Failed
            | WorkflowRunState::Cancelled
            | WorkflowRunState::Expired => end_of(state).map(RunState::Ended),
            WorkflowRunState::Active => open(row, Standing::Active, timer_of(row)?),
            WorkflowRunState::Paused => {
                open(row, Standing::Paused(paused_by(row)?), timer_of(row)?)
            }
            WorkflowRunState::Quarantined => open(row, Standing::Quarantined, timer_of(row)?),
            WorkflowRunState::QuarantinedWhilePaused => open(
                row,
                Standing::QuarantinedWhilePaused(paused_by(row)?),
                timer_of(row)?,
            ),
            // The times stay in the row of an ending run, and end nothing any more.
            WorkflowRunState::Ending => open(row, Standing::Ending(ending_of(row)?), Timer::NotSet),
            WorkflowRunState::QuarantinedWhileEnding => open(
                row,
                Standing::QuarantinedWhileEnding(ending_of(row)?),
                Timer::NotSet,
            ),
        }
    }

    /// Whether the graph of `run` is built.
    pub(super) async fn read_stage(&self, run: Uuid) -> Result<Stage, String> {
        let stage: Option<i16> = self
            .h
            .db
            .client()
            .query_one(
                "SELECT build_stage FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("read the build stage")
            .get(0);
        match stage {
            Some(1) => Ok(Stage::Built),
            Some(2) => Ok(Stage::NotBuilt),
            other => Err(format!("a graph run with the build stage {other:?}")),
        }
    }

    /// Whether the body stands at the wait for its signal, with no answer.
    pub(super) async fn waits_for_the_signal(&self, run: Uuid) -> bool {
        match self.read_state(run).await {
            Ok(RunState::Open(open)) => open.body == Body::WaitsForSignal,
            Ok(RunState::Ended(_)) | Err(_) => false,
        }
    }

    /// How many calls of the body the journal of `run` holds.
    pub(super) async fn recorded_steps(&self, run: Uuid) -> i64 {
        self.h
            .db
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("count the steps")
            .get(0)
    }

    /// The task run of the open step of `run`.
    pub(super) async fn open_step_task(&self, run: Uuid) -> Option<Uuid> {
        self.h
            .db
            .client()
            .query_opt(
                "SELECT task_run_id FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND state = 3 AND task_run_id IS NOT NULL",
                &[&run],
            )
            .await
            .expect("read the open step")
            .and_then(|row| row.get(0))
    }

    /// Whether a worker can claim the attempt of the step.
    pub(super) async fn step_is_due(&self, run: Uuid) -> bool {
        self.h
            .db
            .client()
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM perennial.perennial_attempt_queue \
                 WHERE workflow_run_id = $1 AND state = 1 AND due_at <= perennial.perennial_now())",
                &[&run],
            )
            .await
            .expect("read the attempt of the step")
            .get(0)
    }

    /// One text for each table of open work that still names the ended `run`.
    pub(super) async fn leftovers(&self, run: Uuid) -> Vec<String> {
        let mut left = Vec::new();
        for (table, column) in OPEN_WORK {
            let count: i64 = self
                .h
                .db
                .client()
                .query_one(
                    &format!("SELECT count(*) FROM perennial.{table} WHERE {column} = $1"),
                    &[&run],
                )
                .await
                .unwrap_or_else(|error| panic!("read {table}: {error}"))
                .get(0);
            if count > 0 {
                left.push(format!("the ended run leaves {count} rows in {table}"));
            }
        }
        left
    }

    /// Deletes every row of open work, after a pair that broke, and the counts of
    /// the run limit with them.
    pub(super) async fn delete_open_work(&self) {
        for (table, _) in OPEN_WORK {
            self.execute(&format!("DELETE FROM perennial.{table}"))
                .await;
        }
        self.execute("DELETE FROM perennial.perennial_run_limit_keys")
            .await;
    }
}

pub(super) fn run_state_of(code: i16) -> Result<WorkflowRunState, String> {
    WorkflowRunState::from_db_code(code).ok_or_else(|| format!("the state code {code}"))
}

/// Who paused a paused run (`pause_reason`): 1 and 2 are a command on the run, 3 is
/// the pause of its parent.
pub(super) fn paused_by(row: &Row) -> Result<PausedBy, String> {
    let reason: Option<i16> = row.get("pause_reason");
    match reason {
        Some(1 | 2) => Ok(PausedBy::Itself),
        Some(3) => Ok(PausedBy::Parent),
        reason => Err(format!("a paused run with the pause reason {reason:?}")),
    }
}

fn open(row: &Row, standing: Standing, timer: Timer) -> Result<RunState, String> {
    Ok(RunState::Open(OpenRun {
        standing,
        entry: entry_of(row)?,
        body: body_of(row)?,
        timer,
        told: told_of(row, standing)?,
    }))
}

/// What the parent told the run and the run did not apply yet. An ending ignores a
/// pause and a resume, and a cancel that asks for no more than it does.
fn told_of(row: &Row, standing: Standing) -> Result<Told, String> {
    let to_cancel: bool = row.get("told_to_cancel");
    let to_change: Option<i16> = row.get("told_to_change");
    let ending = match standing {
        Standing::Active
        | Standing::Paused(_)
        | Standing::Quarantined
        | Standing::QuarantinedWhilePaused(_) => None,
        Standing::Ending(ending) | Standing::QuarantinedWhileEnding(ending) => Some(ending),
    };
    match (ending, to_cancel, to_change) {
        (Some(ending), true, _) if ending.running_steps == RunningSteps::Finish => Ok(Told::Cancel),
        (Some(_), _, _) | (None, false, None) => Ok(Told::Nothing),
        (None, true, _) => Ok(Told::Cancel),
        (None, false, Some(7)) => Ok(Told::Resume),
        (None, false, Some(8)) => Ok(Told::Pause),
        (None, false, Some(command)) => Err(format!("the command {command} of a parent")),
    }
}

fn timer_of(row: &Row) -> Result<Timer, String> {
    let deadline: Option<bool> = row.get("deadline_has_passed");
    let end_window: Option<bool> = row.get("end_window_has_closed");
    match (deadline, end_window) {
        (None, None) => Ok(Timer::NotSet),
        (Some(false), None) => Ok(Timer::Ahead(TimedEnd::Deadline)),
        (Some(true), None) => Ok(Timer::Passed(TimedEnd::Deadline)),
        (None, Some(false)) => Ok(Timer::Ahead(TimedEnd::EndWindow)),
        (None, Some(true)) => Ok(Timer::Passed(TimedEnd::EndWindow)),
        (Some(_), Some(_)) => Err("a deadline and an end window".to_owned()),
    }
}

pub(super) fn ending_of(row: &Row) -> Result<Ending, String> {
    let intended: Option<i16> = row.get("intended_end");
    let policy: Option<i16> = row.get("ending_task_policy");
    let (Some(intended), Some(policy)) = (intended, policy) else {
        return Err(format!(
            "an ending with the end {intended:?} and the policy {policy:?}"
        ));
    };
    let running_steps = match EndingTaskPolicy::from_db_code(policy) {
        Some(EndingTaskPolicy::WaitingOrClaimedOnly) => RunningSteps::Finish,
        Some(EndingTaskPolicy::IncludeRunning) => RunningSteps::Stop,
        None => return Err(format!("the ending policy {policy}")),
    };
    Ok(Ending {
        to: ends_as_of(run_state_of(intended)?)?,
        running_steps,
    })
}

fn entry_of(row: &Row) -> Result<Entry, String> {
    let state: Option<i16> = row.get("entry_state");
    let due: Option<bool> = row.get("entry_is_due");
    let runs: bool = row.get("wake_up_runs");
    let on_its_route: bool = row.get("on_its_route");
    if state == Some(1) && !on_its_route {
        return Err("its entry waits for a worker of another version or placement".to_owned());
    }
    match (state, due, runs) {
        (None, None, false) => Ok(Entry::Absent),
        (Some(1), Some(true), false) => Ok(Entry::Due),
        (Some(1), Some(false), false) => Ok(Entry::Later),
        (Some(2), Some(_), false) => Ok(Entry::Claimed),
        (Some(2), Some(_), true) => match row.get("it_began_before_the_ending") {
            true => Ok(Entry::BegunBeforeTheEnding),
            false => Ok(Entry::Begun),
        },
        (state, due, runs) => Err(format!(
            "the entry state {state:?}, due {due:?}, with a wake-up that runs: {runs}"
        )),
    }
}

fn body_of(row: &Row) -> Result<Body, String> {
    let step_kind: Option<i16> = row.get("step_kind");
    let had_a_wake_up: bool = row.get("had_a_wake_up");
    let entry_is_due: Option<bool> = row.get("entry_is_due");
    let signal_has_come: bool = row.get("its_signal_has_come");
    let still_waits = |column: &str| row.get::<_, Option<bool>>(column) == Some(false);
    let or_goes_on = |waits: bool, body: Body| if waits { body } else { Body::GoesOn };
    match step_kind {
        None => {
            let starts_later = !had_a_wake_up && entry_is_due == Some(false);
            Ok(or_goes_on(starts_later, Body::StartsLater))
        }
        // 1: the queued task.
        Some(1) => step_of(row),
        // 2 and 3: the inline step and the database step, between two attempts.
        Some(2) => Ok(or_goes_on(
            still_waits("its_retry_is_due"),
            Body::WaitsForRetry(OwnStep::Inline),
        )),
        Some(3) => Ok(or_goes_on(
            still_waits("its_retry_is_due"),
            Body::WaitsForRetry(OwnStep::Database),
        )),
        // 5: the sleep.
        Some(5) => Ok(or_goes_on(
            still_waits("its_time_has_come"),
            Body::WaitsForTime,
        )),
        // 13: the wait of a function for the first of its members. 6: the signal wait
        // of a graph.
        Some(6 | 13) => Ok(or_goes_on(!signal_has_come, Body::WaitsForSignal)),
        Some(kind) => Err(format!("an open step of kind {kind}")),
    }
}

/// The queued step of the run. With no attempt entry it has ended, and the run
/// looks at it next.
fn step_of(row: &Row) -> Result<Body, String> {
    let state: Option<i16> = row.get("attempt_state");
    let due: Option<bool> = row.get("attempt_is_due");
    let attempt = match (state, due) {
        (None, None) => return Ok(Body::GoesOn),
        (Some(1), Some(true)) => StepAttempt::Queued,
        (Some(1), Some(false)) => StepAttempt::RetriesLater,
        (Some(3), Some(_)) => StepAttempt::Running,
        (Some(4), Some(true)) => StepAttempt::Parked,
        (Some(4), Some(false)) => StepAttempt::ParkedRetriesLater,
        (Some(5), Some(_)) => StepAttempt::StopRequested,
        (state, due) => return Err(format!("an attempt in state {state:?}, due {due:?}")),
    };
    Ok(Body::WaitsForStep(attempt))
}
