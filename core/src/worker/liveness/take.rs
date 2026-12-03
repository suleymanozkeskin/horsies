//! The lock statement of the liveness lock (`horsies_take_worker_liveness`,
//! migrations 1012 and 1020): the worker's id, release line, bounds and
//! capability, and the closed answer of each take.

use std::time::Duration;

use tokio_postgres::types::ToSql;
use tokio_postgres::Row;

use crate::broker::release_line::{LineStage, ReleaseLine};
use crate::core::task::Execution;
use crate::db::LockStatement;
use crate::telemetry::declared::MAX_DECLARED_NAMES;

/// The take: one text parameter (the worker id), the release line
/// (`integer`), three bounds in whole milliseconds (`bigint`), and the
/// capability as three `text[]` (task names, queues, classes). It reads the
/// line row first and tries the lock only when the database is settled at
/// the worker's line; when it took the lock, it writes the capability and a
/// new generation with the line and the bounds in the same transaction. An
/// answer means that the transaction committed: the driver returns the row
/// after the server reported the end of the statement's transaction.
const LIVENESS_LOCK_SQL: &str = "SELECT outcome, state, settled_line, target_line \
     FROM horsies_take_worker_liveness($1, $2, $3, $4, $5, $6, $7, $8)";

/// What a worker can run, published with each take of its liveness lock:
/// a worker that claims a row of a task name that it does not register
/// returns the row to the queue for that worker while a live worker of a
/// capability that fits the row exists, and else only while the grace of
/// the row runs (`horsies_release_unregistered_claims`).
/// Resolved once, before the worker starts; frozen after.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkerCapability {
    /// The task names that the worker registers.
    task_names: Vec<String>,
    /// The queues that the worker claims.
    queues: Vec<String>,
    /// The execution classes whose rows the worker claims (the classes that
    /// its claim plan serves).
    classes: Vec<Execution>,
}

/// The most task names, and the most queues, that one capability holds:
/// the bound of `p_task_names` and of `p_queues` of
/// `horsies_take_worker_liveness` (migration 1020). It is the bound of one
/// declared name set of the telemetry ([`MAX_DECLARED_NAMES`]).
pub(crate) const MAX_CAPABILITY_NAMES: usize = MAX_DECLARED_NAMES;

/// A capability past the bound of the take: the worker does not start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum CapabilityTooLarge {
    #[error(
        "the worker registers {count} task names; the liveness take publishes at most \
         {MAX_CAPABILITY_NAMES}"
    )]
    TaskNames { count: usize },
    #[error(
        "the worker claims {count} queues; the liveness take publishes at most \
         {MAX_CAPABILITY_NAMES}"
    )]
    Queues { count: usize },
}

impl WorkerCapability {
    /// The capability of these task names, queues and classes. The order
    /// and repeats do not count: the take stores each set sorted, once.
    /// `classes` comes from a claim plan, so it holds each class at most
    /// once (at most 3, the bound of `p_classes`). Pure.
    ///
    /// Errors: [`CapabilityTooLarge`] for more than
    /// [`MAX_CAPABILITY_NAMES`] task names or queues.
    pub(crate) fn new(
        task_names: Vec<String>,
        queues: Vec<String>,
        classes: Vec<Execution>,
    ) -> Result<WorkerCapability, CapabilityTooLarge> {
        match (
            task_names.len() > MAX_CAPABILITY_NAMES,
            queues.len() > MAX_CAPABILITY_NAMES,
        ) {
            (true, _) => Err(CapabilityTooLarge::TaskNames {
                count: task_names.len(),
            }),
            (false, true) => Err(CapabilityTooLarge::Queues {
                count: queues.len(),
            }),
            (false, false) => Ok(WorkerCapability {
                task_names,
                queues,
                classes,
            }),
        }
    }
}

/// What each take writes into the worker's liveness row next to its
/// generation, besides the regain bound, which the take statement takes
/// from the rule that the watchdog acts on ([`LivenessTakeStatement::new`]).
/// Resolved once, before the worker starts; frozen after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LivenessRecord {
    /// The release line of this build.
    pub(crate) release_line: ReleaseLine,
    /// The duration of the app's declared outage tolerance; zero for none.
    pub(crate) outage_tolerance: Duration,
    /// The longest time from the worker's stop until its liveness lock is
    /// free (`crate::worker::stop_bounds::lock_release_bound`).
    pub(crate) lock_release_bound: Duration,
}

/// Whole milliseconds of `duration`, rounded up, as the `bigint` of a
/// bound: a bound that a reader waits for is never written shorter than it
/// is. Pure.
///
/// Panics: a duration above `i64::MAX` milliseconds, which no resolved
/// bound reaches (each is a sum of declared values of at most days).
fn bound_millis(duration: Duration) -> i64 {
    let whole = duration.as_millis();
    let rounded = match duration.subsec_nanos() % 1_000_000 {
        0 => whole,
        _ => whole + 1,
    };
    i64::try_from(rounded).expect("a resolved liveness bound fits i64 milliseconds")
}

/// The lock statement of one worker's liveness lock.
#[derive(Debug, Clone)]
pub(crate) struct LivenessTakeStatement {
    worker_id: String,
    release_line: i32,
    regain_bound_ms: i64,
    outage_tolerance_ms: i64,
    lock_release_bound_ms: i64,
    task_names: Vec<String>,
    queues: Vec<String>,
    classes: Vec<String>,
}

impl LivenessTakeStatement {
    /// The take of `worker_id` with the values of `record` and
    /// `regain_bound`, and `capability`. `regain_bound` is the bound of the
    /// worker's liveness rule, the one its watchdog fails closed at. The
    /// reaper judges the owner gone by this recorded value, so it is never
    /// another value than the watchdog's.
    pub(crate) fn new(
        worker_id: &str,
        record: LivenessRecord,
        regain_bound: Duration,
        capability: &WorkerCapability,
    ) -> Self {
        Self {
            worker_id: worker_id.to_owned(),
            release_line: record.release_line.as_sql(),
            regain_bound_ms: bound_millis(regain_bound),
            outage_tolerance_ms: bound_millis(record.outage_tolerance),
            lock_release_bound_ms: bound_millis(record.lock_release_bound),
            task_names: capability.task_names.clone(),
            queues: capability.queues.clone(),
            classes: capability
                .classes
                .iter()
                .map(|class| class.as_str().to_owned())
                .collect(),
        }
    }
}

/// What one take answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LivenessTake {
    /// This session took the lock, and its generation committed.
    Taken,
    /// Another session holds the lock; this session does not.
    HeldElsewhere,
    /// The worker's line is below the settled line, or an advance from it
    /// is requested or migrating. No lock was tried.
    LineSuperseded { stored: LineStage },
    /// The worker's line is above the settled line. No lock was tried.
    LineNotYetAdvanced { stored: LineStage },
}

/// The release line refused a take of the liveness lock: no lock was tried,
/// and nothing was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LivenessLineRefusal {
    /// The database moved past the worker's line, or an advance away from
    /// it runs: this worker must not run on this database.
    #[error(
        "release line {own_line} is superseded: the database is at {stored}; run a build of the \
         database's line"
    )]
    Superseded {
        own_line: ReleaseLine,
        stored: LineStage,
    },
    /// The database runs an older line: the advance to the worker's line
    /// has not settled.
    #[error(
        "release line {own_line} is not yet admitted: the database is at {stored}; advance the \
         database with this build first"
    )]
    NotYetAdvanced {
        own_line: ReleaseLine,
        stored: LineStage,
    },
}

impl LivenessLineRefusal {
    /// The stored stage that the refused take read.
    pub(crate) fn stored(&self) -> LineStage {
        match self {
            Self::Superseded { stored, .. } | Self::NotYetAdvanced { stored, .. } => *stored,
        }
    }
}

/// The lock part of a take that was not refused by the line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LockTake {
    /// This session holds the lock.
    Taken,
    /// Another session holds the lock; this session does not.
    HeldElsewhere,
}

impl LivenessTake {
    /// The lock part of the answer, or the line refusal of a worker of
    /// line `own`. Pure.
    pub(crate) fn lock_take(self, own: ReleaseLine) -> Result<LockTake, LivenessLineRefusal> {
        match self {
            Self::Taken => Ok(LockTake::Taken),
            Self::HeldElsewhere => Ok(LockTake::HeldElsewhere),
            Self::LineSuperseded { stored } => Err(LivenessLineRefusal::Superseded {
                own_line: own,
                stored,
            }),
            Self::LineNotYetAdvanced { stored } => Err(LivenessLineRefusal::NotYetAdvanced {
                own_line: own,
                stored,
            }),
        }
    }

    /// The answer of the outcome text and the stored line stage. Pure.
    ///
    /// Errors: an unknown outcome, or a stored stage that does not decode.
    pub(crate) fn decode(
        outcome: &str,
        state: Option<&str>,
        settled: Option<i32>,
        target: Option<i32>,
    ) -> Result<Self, String> {
        let stored = LineStage::decode_nullable(state, settled, target)?;
        match outcome {
            "TAKEN" => Ok(Self::Taken),
            "HELD_ELSEWHERE" => Ok(Self::HeldElsewhere),
            "LINE_SUPERSEDED" => Ok(Self::LineSuperseded { stored }),
            "LINE_NOT_YET_ADVANCED" => Ok(Self::LineNotYetAdvanced { stored }),
            other => Err(format!("horsies_take_worker_liveness answered {other:?}")),
        }
    }
}

impl LockStatement for LivenessTakeStatement {
    type Answer = LivenessTake;

    fn sql(&self) -> &'static str {
        LIVENESS_LOCK_SQL
    }

    fn parameters(&self) -> Vec<&(dyn ToSql + Sync)> {
        vec![
            &self.worker_id,
            &self.release_line,
            &self.regain_bound_ms,
            &self.outage_tolerance_ms,
            &self.lock_release_bound_ms,
            &self.task_names,
            &self.queues,
            &self.classes,
        ]
    }

    fn decode(&self, row: &Row) -> Result<LivenessTake, String> {
        let outcome: String = row
            .try_get("outcome")
            .map_err(|error| format!("column outcome: {error}"))?;
        let state: Option<String> = row
            .try_get("state")
            .map_err(|error| format!("column state: {error}"))?;
        let settled: Option<i32> = row
            .try_get("settled_line")
            .map_err(|error| format!("column settled_line: {error}"))?;
        let target: Option<i32> = row
            .try_get("target_line")
            .map_err(|error| format!("column target_line: {error}"))?;
        LivenessTake::decode(&outcome, state.as_deref(), settled, target)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::release_line::RELEASE_LINE;

    fn line(value: i32) -> ReleaseLine {
        ReleaseLine::from_stored(value).unwrap()
    }

    #[test]
    fn each_outcome_text_is_its_answer_and_an_unknown_one_is_refused() {
        let settled = LineStage::Settled { line: line(2) };
        assert_eq!(
            LivenessTake::decode("TAKEN", Some("SETTLED"), Some(2), None),
            Ok(LivenessTake::Taken)
        );
        assert_eq!(
            LivenessTake::decode("HELD_ELSEWHERE", Some("SETTLED"), Some(2), None),
            Ok(LivenessTake::HeldElsewhere)
        );
        assert_eq!(
            LivenessTake::decode("LINE_SUPERSEDED", Some("SETTLED"), Some(2), None),
            Ok(LivenessTake::LineSuperseded { stored: settled })
        );
        assert_eq!(
            LivenessTake::decode("LINE_NOT_YET_ADVANCED", Some("MIGRATING"), Some(2), Some(3)),
            Ok(LivenessTake::LineNotYetAdvanced {
                stored: LineStage::Migrating {
                    from: line(2),
                    to: line(3),
                },
            })
        );
        let unknown = LivenessTake::decode("TAKEN_AGAIN", Some("SETTLED"), Some(2), None)
            .expect_err("an unknown outcome is refused");
        assert!(unknown.contains("\"TAKEN_AGAIN\""), "{unknown}");
        let broken = LivenessTake::decode("TAKEN", Some("SETTLED"), Some(2), Some(3))
            .expect_err("a settled stage with a target is refused");
        assert!(broken.contains("SETTLED"), "{broken}");
    }

    #[test]
    fn a_take_with_no_stored_line_is_not_yet_advanced_and_a_partly_empty_line_is_refused() {
        assert_eq!(
            LivenessTake::decode("LINE_NOT_YET_ADVANCED", None, None, None),
            Ok(LivenessTake::LineNotYetAdvanced {
                stored: LineStage::NotSettled,
            })
        );
        let partly_empty = LivenessTake::decode("LINE_NOT_YET_ADVANCED", None, Some(2), None)
            .expect_err("a stored line with a NULL state is refused");
        assert!(partly_empty.contains("partly empty"), "{partly_empty}");
    }

    #[test]
    fn a_refused_take_names_the_worker_line_and_the_stored_stage() {
        let stored = LineStage::AdvanceRequested {
            from: line(2),
            to: line(3),
        };
        assert_eq!(LivenessTake::Taken.lock_take(line(2)), Ok(LockTake::Taken));
        assert_eq!(
            LivenessTake::HeldElsewhere.lock_take(line(2)),
            Ok(LockTake::HeldElsewhere)
        );
        assert_eq!(
            LivenessTake::LineSuperseded { stored }.lock_take(line(2)),
            Err(LivenessLineRefusal::Superseded {
                own_line: line(2),
                stored,
            })
        );
        assert_eq!(
            LivenessTake::LineNotYetAdvanced { stored }.lock_take(line(4)),
            Err(LivenessLineRefusal::NotYetAdvanced {
                own_line: line(4),
                stored,
            })
        );
    }

    #[test]
    fn the_bounds_are_whole_milliseconds_rounded_up() {
        assert_eq!(bound_millis(Duration::ZERO), 0);
        assert_eq!(bound_millis(Duration::from_millis(437_250)), 437_250);
        assert_eq!(bound_millis(Duration::from_micros(1_001)), 2);
        assert_eq!(bound_millis(Duration::from_nanos(1)), 1);
    }

    #[test]
    fn the_statement_carries_the_record_in_whole_milliseconds_and_the_capability() {
        let capability = WorkerCapability::new(
            vec!["tasks.send_email".to_owned()],
            vec!["default".to_owned(), "mail".to_owned()],
            vec![Execution::Isolated, Execution::SharedAsync],
        )
        .expect("a capability within the bounds");
        let statement = LivenessTakeStatement::new(
            "worker-1",
            LivenessRecord {
                release_line: RELEASE_LINE,
                outage_tolerance: Duration::from_secs(60),
                lock_release_bound: Duration::from_millis(437_250),
            },
            Duration::from_secs(95),
            &capability,
        );
        assert_eq!(statement.worker_id, "worker-1");
        assert_eq!(statement.release_line, RELEASE_LINE.as_sql());
        assert_eq!(statement.regain_bound_ms, 95_000);
        assert_eq!(statement.outage_tolerance_ms, 60_000);
        assert_eq!(statement.lock_release_bound_ms, 437_250);
        assert_eq!(statement.task_names, vec!["tasks.send_email".to_owned()]);
        assert_eq!(
            statement.queues,
            vec!["default".to_owned(), "mail".to_owned()]
        );
        assert_eq!(
            statement.classes,
            vec!["ISOLATED".to_owned(), "SHARED_ASYNC".to_owned()]
        );
        let parameters = statement.parameters();
        let bound: [*const (); 8] = [
            std::ptr::from_ref(&statement.worker_id).cast(),
            std::ptr::from_ref(&statement.release_line).cast(),
            std::ptr::from_ref(&statement.regain_bound_ms).cast(),
            std::ptr::from_ref(&statement.outage_tolerance_ms).cast(),
            std::ptr::from_ref(&statement.lock_release_bound_ms).cast(),
            std::ptr::from_ref(&statement.task_names).cast(),
            std::ptr::from_ref(&statement.queues).cast(),
            std::ptr::from_ref(&statement.classes).cast(),
        ];
        assert_eq!(parameters.len(), bound.len());
        for (position, (parameter, field)) in parameters.iter().zip(bound).enumerate() {
            assert!(
                std::ptr::addr_eq(std::ptr::from_ref(*parameter), field),
                "parameter ${} is not its field of the statement",
                position + 1
            );
        }
    }

    /// A capability past the bound of the take is refused before the take:
    /// the bound of the task names and the bound of the queues; at the
    /// bound it is taken.
    #[test]
    fn a_capability_past_the_bound_of_the_take_is_refused() {
        let names = |count: usize| -> Vec<String> {
            (0..count).map(|index| format!("name_{index}")).collect()
        };
        assert_eq!(
            WorkerCapability::new(names(MAX_CAPABILITY_NAMES + 1), names(1), Vec::new()),
            Err(CapabilityTooLarge::TaskNames {
                count: MAX_CAPABILITY_NAMES + 1,
            })
        );
        assert_eq!(
            WorkerCapability::new(names(1), names(MAX_CAPABILITY_NAMES + 1), Vec::new()),
            Err(CapabilityTooLarge::Queues {
                count: MAX_CAPABILITY_NAMES + 1,
            })
        );
        assert!(WorkerCapability::new(
            names(MAX_CAPABILITY_NAMES),
            names(MAX_CAPABILITY_NAMES),
            vec![Execution::Isolated],
        )
        .is_ok());
    }
}
