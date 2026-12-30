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

use super::attempt_worker::{revive_the_workers, FINAL_CODE, RETRIED_CODE};
use super::task_calls::cause_of;
use super::task_table::{
    Attempt, Canceller, Deadline, HowEnded, OtherRun, Place, Stop, TaskAt, TaskState,
};
use super::task_world::{TaskSubject, TaskWorld};
use perennial_core_model::catalog::{
    AttemptEndedBy, BuiltInCode, DeadlineCause, RunEndKind, SeatEndCode,
};
use perennial_core_model::core::lifecycle::AttemptQueueState;

const LOST_CODE: &str = BuiltInCode::AttemptLostWithWorker.as_str();
const EXPIRED_BEFORE_ATTEMPT_CODE: &str = DeadlineCause::DeadlinePassedBeforeAttempt.as_str();
const EXPIRED_IN_LINE_CODE: &str = DeadlineCause::DeadlinePassedWaitingForLimitPlace.as_str();

/// The run `$1` with its entry, its end and its ended first attempt, and
/// whether the other run `$2` has ended. Then the rows that must fit the
/// state: the place and the line entry of the run, the permits that are out,
/// and the attempts that hold one.
const READ_TASK: &str = "\
SELECT q.state AS entry_state, q.attempt AS entry_attempt, q.stop_cause, \
       q.due_at <= perennial.perennial_now() AS entry_is_due, \
       q.lease_until > perennial.perennial_now() AS lease_is_live, \
       q.deadline > perennial.perennial_now() AS entry_deadline_is_ahead, \
       r.deadline > perennial.perennial_now() AS sent_deadline_is_ahead, \
       EXISTS (SELECT 1 FROM perennial.perennial_attempt_drain_releases d \
               WHERE d.task_run_id = r.id AND d.attempt = q.attempt) AS body_ran_before, \
       e.outcome, e.ended_by, e.ended_how, e.final_attempt, c.code AS end_code, \
       s.ended_by AS first_attempt_ended_by, \
       EXISTS (SELECT 1 FROM perennial.perennial_task_run_ends o \
               WHERE o.task_run_id = $2) AS other_has_ended, \
       (SELECT count(*) FROM perennial.perennial_run_limit_places p \
        WHERE p.holder_id = r.id) AS places, \
       (SELECT count(*) FROM perennial.perennial_run_limit_waiters w \
        WHERE w.subject_id = r.id) AS line_entries, \
       (SELECT coalesce(sum(t.capacity - t.free), 0) \
        FROM perennial.perennial_queue_permit_stripes t) AS permits_out, \
       (SELECT count(*) FROM perennial.perennial_attempt_queue h \
        WHERE h.state IN (2, 3, 5)) AS attempts_with_a_permit \
FROM perennial.perennial_task_runs r \
LEFT JOIN perennial.perennial_attempt_queue q ON q.task_run_id = r.id \
LEFT JOIN perennial.perennial_task_run_ends e ON e.task_run_id = r.id \
LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
LEFT JOIN perennial.perennial_task_run_superseded_attempts s ON s.task_run_id = r.id \
WHERE r.id = $1";

/// What no run is left to hold after a pair settled, with the count of it. The
/// database has no other open run.
const LEFT_BEHIND: [(&str, &str); 7] = [
    (
        "entries",
        "SELECT count(*) FROM perennial.perennial_attempt_queue",
    ),
    (
        "limit line entries",
        "SELECT count(*) FROM perennial.perennial_run_limit_waiters",
    ),
    (
        "limit places",
        "SELECT count(*) FROM perennial.perennial_run_limit_places",
    ),
    (
        "limit keys",
        "SELECT count(*) FROM perennial.perennial_run_limit_keys",
    ),
    (
        "permits that did not come back",
        "SELECT coalesce(sum(capacity - free), 0) FROM perennial.perennial_queue_permit_stripes",
    ),
    (
        "open idempotency keys",
        "SELECT count(*) FROM perennial.perennial_idempotency_keys WHERE state = 1",
    ),
    (
        "idempotency keys with another end than their run",
        "SELECT count(*) FROM perennial.perennial_idempotency_keys k \
         JOIN perennial.perennial_task_run_ends e ON e.task_run_id = k.subject_id \
         WHERE k.end_kind <> e.outcome",
    ),
];

/// Removes the open work of every run and gives every permit back.
const DELETE_OPEN_WORK: [&str; 6] = [
    "DELETE FROM perennial.perennial_attempt_queue",
    "DELETE FROM perennial.perennial_run_limit_waiters",
    "DELETE FROM perennial.perennial_run_limit_places",
    "DELETE FROM perennial.perennial_run_limit_keys",
    "DELETE FROM perennial.perennial_idempotency_keys",
    "UPDATE perennial.perennial_queue_permit_stripes SET free = capacity",
];

impl TaskWorld {
    /// The state of the run of `subject`. The error side names a combination of
    /// rows that no state of the table has.
    pub(super) async fn read_task(&self, subject: &TaskSubject) -> Result<TaskState, String> {
        let other: Option<Uuid> = subject.other.as_ref().map(|claim| claim.task_run_id);
        let rows = self
            .database
            .client()
            .query(READ_TASK, &[&subject.run, &other])
            .await
            .expect("read the run");
        let row = match rows.as_slice() {
            [row] => row,
            [] => return Err("the run has no row".to_owned()),
            more => return Err(format!("{} attempts of the run ended before", more.len())),
        };
        let other_has_ended: bool = row.get("other_has_ended");
        let state = TaskState {
            at: stands_at(row)?,
            attempt: attempt_of(row)?,
            other: match (&subject.other, other_has_ended) {
                (None, _) => OtherRun::NoLimit,
                (Some(_), false) => OtherRun::HoldsThePlace,
                (Some(_), true) => OtherRun::HasEnded,
            },
        };
        permits_fit(row)?;
        limit_rows_fit(row, state)?;
        canceller_fits(row, state.at, subject.canceller)?;
        Ok(state)
    }

    /// One text for each kind of row that is left after the run of a pair and
    /// the other run of its limit ended.
    pub(super) async fn left_behind(&self) -> Vec<String> {
        let mut left = Vec::new();
        for (what, sql) in LEFT_BEHIND {
            let count: i64 = self
                .database
                .client()
                .query_one(sql, &[])
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .get(0);
            if count > 0 {
                left.push(format!("the ended run leaves {count} {what}"));
            }
        }
        left
    }

    /// Removes every open run, after a pair that broke.
    pub(super) async fn delete_open_work(&self) {
        for sql in DELETE_OPEN_WORK {
            self.execute(sql).await;
        }
        revive_the_workers(self.database.client()).await;
    }
}

fn stands_at(row: &Row) -> Result<TaskAt, String> {
    let entry: Option<i16> = row.get("entry_state");
    let outcome: Option<i16> = row.get("outcome");
    match (entry.map(AttemptQueueState::from_db_code), outcome) {
        (Some(Some(state)), None) => in_the_queue(row, state),
        (None, Some(outcome)) => how_ended(row, outcome).map(TaskAt::Ended),
        (Some(None), None) => Err(format!("the entry state {entry:?}")),
        (Some(_), Some(_)) => Err("the run has an entry and an end".to_owned()),
        (None, None) => Err("the run has no entry and no end".to_owned()),
    }
}

fn in_the_queue(row: &Row, state: AttemptQueueState) -> Result<TaskAt, String> {
    let is_due: bool = row.get("entry_is_due");
    let lease_is_live: Option<bool> = row.get("lease_is_live");
    let place = match state {
        AttemptQueueState::Waiting if is_due => Place::Due,
        AttemptQueueState::Waiting => Place::DueLater,
        AttemptQueueState::Claimed if lease_is_live == Some(true) => Place::Claimed,
        AttemptQueueState::Claimed => Place::ClaimExpired,
        AttemptQueueState::WaitsForLimitPlace => Place::InLine,
        AttemptQueueState::ArrivesWhenDue if is_due => Place::Arrives,
        AttemptQueueState::ArrivesWhenDue => Place::ArrivesLater,
        AttemptQueueState::Begun => return runs(row, Stop::NotRequested),
        AttemptQueueState::StopRequested => return runs(row, Stop::Requested),
        AttemptQueueState::Parked => return Err("a plain task run is parked".to_owned()),
    };
    let deadline = deadline_of_a_waiting_run(row)?;
    Ok(TaskAt::Waits { place, deadline })
}

fn runs(row: &Row, stop: Stop) -> Result<TaskAt, String> {
    let deadline = deadline_of_a_running_attempt(row)?;
    Ok(TaskAt::Runs { stop, deadline })
}

/// The deadline of the entry. An entry of the first attempt with none, of a run
/// that was sent with one, lost it at a begin.
fn deadline_of_a_waiting_run(row: &Row) -> Result<Deadline, String> {
    let attempt: i16 = row.get("entry_attempt");
    let of_entry: Option<bool> = row.get("entry_deadline_is_ahead");
    let sent: Option<bool> = row.get("sent_deadline_is_ahead");
    match (attempt, of_entry, sent) {
        (1, Some(is_ahead), Some(_)) => Ok(deadline_that(is_ahead)),
        (1, None, Some(_)) => Ok(Deadline::Cleared),
        (_, None, _) => Ok(Deadline::NotSet),
        (attempt, Some(_), sent) => Err(format!(
            "the attempt {attempt} waits with a deadline, and the send has {sent:?}"
        )),
    }
}

/// The entry of a running attempt has no deadline. The one of the send applies
/// again while no body of the first attempt ran.
fn deadline_of_a_running_attempt(row: &Row) -> Result<Deadline, String> {
    let attempt: i16 = row.get("entry_attempt");
    let of_entry: Option<bool> = row.get("entry_deadline_is_ahead");
    let sent: Option<bool> = row.get("sent_deadline_is_ahead");
    let body_ran_before: bool = row.get("body_ran_before");
    match (of_entry, attempt, sent) {
        (Some(_), _, _) => Err("a running attempt has a deadline".to_owned()),
        (None, 1, Some(_)) if body_ran_before => Ok(Deadline::Cleared),
        (None, 1, Some(is_ahead)) => Ok(deadline_that(is_ahead)),
        (None, _, _) => Ok(Deadline::NotSet),
    }
}

const fn deadline_that(is_ahead: bool) -> Deadline {
    match is_ahead {
        true => Deadline::Ahead,
        false => Deadline::Passed,
    }
}

fn how_ended(row: &Row, outcome: i16) -> Result<HowEnded, String> {
    let ended_by: i16 = row.get("ended_by");
    let ended_how: Option<i16> = row.get("ended_how");
    let code: Option<&str> = row.get("end_code");
    let facts = (
        RunEndKind::from_db_code(outcome),
        AttemptEndedBy::from_db_code(ended_by),
        ended_how.map(SeatEndCode::from_db_code),
        code,
    );
    match facts {
        (
            Some(RunEndKind::Completed),
            Some(AttemptEndedBy::Worker),
            Some(Some(SeatEndCode::BodyEnded)),
            None,
        ) => Ok(HowEnded::Completed),
        (
            Some(RunEndKind::Failed),
            Some(AttemptEndedBy::Worker),
            Some(Some(SeatEndCode::BodyEnded)),
            Some(RETRIED_CODE | FINAL_CODE),
        ) => Ok(HowEnded::Failed),
        (
            Some(RunEndKind::Failed),
            Some(AttemptEndedBy::Recovery),
            Some(Some(SeatEndCode::WorkerLost)),
            Some(LOST_CODE),
        ) => Ok(HowEnded::LostWithWorker),
        (
            Some(RunEndKind::Cancelled),
            Some(AttemptEndedBy::TaskRunCancel | AttemptEndedBy::TaskRunCancelByRun),
            seat_end,
            Some(_),
        ) => how_a_cancel_ended(seat_end),
        (
            Some(RunEndKind::DeadlinePassed),
            Some(AttemptEndedBy::DeadlineExpiry),
            None,
            Some(EXPIRED_BEFORE_ATTEMPT_CODE),
        ) => Ok(HowEnded::ExpiredBeforeAttempt),
        (
            Some(RunEndKind::DeadlinePassed),
            Some(AttemptEndedBy::DeadlineExpiry),
            None,
            Some(EXPIRED_IN_LINE_CODE),
        ) => Ok(HowEnded::ExpiredInLine),
        (_, _, _, _) => Err(format!("the end {facts:?}")),
    }
}

/// How a cancelled run ended, by the seat end of its last attempt. `None`: no
/// attempt ran.
fn how_a_cancel_ended(seat_end: Option<Option<SeatEndCode>>) -> Result<HowEnded, String> {
    match seat_end {
        None => Ok(HowEnded::CancelledUnbegun),
        Some(Some(SeatEndCode::BodyEnded | SeatEndCode::StoppedAtStopRequest)) => {
            Ok(HowEnded::CancelledAfterStop)
        }
        Some(Some(SeatEndCode::WorkerLost)) => Ok(HowEnded::CancelledAfterLoss),
        Some(other) => Err(format!("a cancelled run with the seat end {other:?}")),
    }
}

/// The attempt by the end of the first one. The entry, or the end, has the
/// number of the attempt.
fn attempt_of(row: &Row) -> Result<Attempt, String> {
    let first_ended_by: Option<i16> = row.get("first_attempt_ended_by");
    let (attempt, number) = match first_ended_by.map(AttemptEndedBy::from_db_code) {
        None => (Attempt::First, 1),
        Some(Some(AttemptEndedBy::Worker)) => (Attempt::LastAfterFailure, 2),
        Some(Some(AttemptEndedBy::Recovery)) => (Attempt::LastAfterLoss, 2),
        Some(other) => return Err(format!("the first attempt was ended by {other:?}")),
    };
    let of_entry: Option<i16> = row.get("entry_attempt");
    let of_end: Option<i16> = row.get("final_attempt");
    match of_entry.or(of_end) {
        Some(stored) if stored != number => Err(format!(
            "the attempt {stored}, and it is the attempt {number}"
        )),
        Some(_) | None => Ok(attempt),
    }
}

/// C5: each claimed, begun and stopping attempt holds one permit, and nothing
/// else does.
fn permits_fit(row: &Row) -> Result<(), String> {
    let out: i64 = row.get("permits_out");
    let holders: i64 = row.get("attempts_with_a_permit");
    if out == holders {
        Ok(())
    } else {
        Err(format!("{out} permits are out for {holders} attempts"))
    }
}

/// A limited run holds its place from its admission to its end. A run in the
/// wait line has a line entry, and one that comes to its limit later has
/// neither.
fn limit_rows_fit(row: &Row, state: TaskState) -> Result<(), String> {
    let places: i64 = row.get("places");
    let line_entries: i64 = row.get("line_entries");
    let wanted = match (state.other, state.at) {
        (OtherRun::NoLimit, _) | (_, TaskAt::Ended(_)) => (0, 0),
        (
            _,
            TaskAt::Waits {
                place: Place::InLine,
                deadline: _,
            },
        ) => (0, 1),
        (
            _,
            TaskAt::Waits {
                place: Place::ArrivesLater | Place::Arrives,
                deadline: _,
            },
        ) => (0, 0),
        (
            _,
            TaskAt::Waits {
                place: Place::Due | Place::DueLater | Place::Claimed | Place::ClaimExpired,
                deadline: _,
            }
            | TaskAt::Runs { .. },
        ) => (1, 0),
    };
    if (places, line_entries) == wanted {
        Ok(())
    } else {
        Err(format!(
            "the run has {places} places and {line_entries} line entries at {:?}",
            state.at
        ))
    }
}

/// The stop request and the end of a cancel name who asked first.
fn canceller_fits(row: &Row, at: TaskAt, canceller: Option<Canceller>) -> Result<(), String> {
    let stop_cause: Option<i16> = row.get("stop_cause");
    let ended_by: Option<i16> = row.get("ended_by");
    let code: Option<&str> = row.get("end_code");
    let cause = canceller.map(cause_of);
    let wanted = cause.map(|cause| cause.ended_by().to_db_code());
    let fits = match at {
        TaskAt::Runs {
            stop: Stop::Requested,
            deadline: _,
        } => stop_cause == wanted,
        TaskAt::Ended(
            HowEnded::CancelledUnbegun
            | HowEnded::CancelledAfterStop
            | HowEnded::CancelledAfterLoss,
        ) => ended_by == wanted && code == cause.map(|cause| cause.error_code()),
        TaskAt::Waits { .. }
        | TaskAt::Runs {
            stop: Stop::NotRequested,
            deadline: _,
        }
        | TaskAt::Ended(
            HowEnded::Completed
            | HowEnded::Failed
            | HowEnded::LostWithWorker
            | HowEnded::ExpiredBeforeAttempt
            | HowEnded::ExpiredInLine,
        ) => true,
    };
    if fits {
        Ok(())
    } else {
        Err(format!(
            "{canceller:?} asked first, and the rows name the stop {stop_cause:?}, the end \
             {ended_by:?} and the code {code:?}"
        ))
    }
}
