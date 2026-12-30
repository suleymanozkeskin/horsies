//! The counters of a workflow run, from its row and its last two steps.
//!
//! The row of a run stores how many of its steps are open (`open_steps`) and the rank that the
//! next ended step gets (`next_ended_rank`). An inline step writes neither at its begin nor at
//! its successful end: its step row holds both facts already. So the stored values follow two
//! rules:
//!
//! - `open_steps` counts the open steps with no live attempt. The step row of a live attempt
//!   says that it is live (`inline_attempt_claim_generation`).
//! - `next_ended_rank` is a lower bound. Only inline steps that ended with success can be above
//!   it. Every other write of a step stores the exact value of the rank in the row of the run,
//!   in the same transaction.
//!
//! The last two steps by `step_seq` give the values of now. A durable function makes one call
//! after the other, so a live attempt is on the last step. When the stored rank is behind, no
//! step was recorded after the newest end but one more inline step, so that end is on one of
//! the last two steps. A graph stores exact values, and the rule gives the same values for it.
//!
//! The rule is here twice: as SQL for the reads ([`counters_now_join`]) and as a function for
//! the engine, which has the steps in memory ([`CountersNow::of`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// How many of the last steps of a run the rule reads.
pub(crate) const LAST_STEPS_READ: usize = 2;

/// The counters as the row of the run stores them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StoredCounters {
    /// The open steps with no live attempt.
    pub(crate) open_steps: i32,
    /// A lower bound of the rank that the next ended step gets.
    pub(crate) next_ended_rank: i32,
}

/// What the rule reads of a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepForCounters {
    /// The step ended with this rank.
    Ended { rank: i32 },
    /// The step is open, and an inline attempt of it runs or was lost.
    OpenWithLiveAttempt,
    /// The step is open and has no live attempt: the stored count has it.
    Open,
}

/// The counters of a run at the time of the read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CountersNow {
    pub(crate) open_steps: i32,
    pub(crate) next_ended_rank: i32,
}

impl CountersNow {
    /// The counters of a run whose row stores `stored`. `last_steps` holds at least its last
    /// [`LAST_STEPS_READ`] steps, or all steps when it has fewer; more steps change nothing.
    /// Pure.
    pub(crate) fn of(
        stored: StoredCounters,
        last_steps: impl IntoIterator<Item = StepForCounters>,
    ) -> Self {
        let from_the_row = Self {
            open_steps: stored.open_steps,
            next_ended_rank: stored.next_ended_rank,
        };
        last_steps
            .into_iter()
            .fold(from_the_row, |now, step| match step {
                StepForCounters::Ended { rank } => Self {
                    next_ended_rank: now.next_ended_rank.max(rank + 1),
                    ..now
                },
                StepForCounters::OpenWithLiveAttempt => Self {
                    open_steps: now.open_steps + 1,
                    ..now
                },
                StepForCounters::Open => now,
            })
    }
}

/// The rule as a join: the columns `open_steps` and `next_ended_rank` of the relation
/// `counters_now` for the run row `run`, whose steps are in `steps`. `run` is the alias of the
/// run row in the statement; `steps` is a leaf, or the table of all steps when the statement
/// reads runs of any class. It reads two rows by the primary key. Pure.
pub(crate) fn counters_now_join(run: &str, steps: &str) -> String {
    format!(
        "CROSS JOIN LATERAL ( \
             SELECT {run}.open_steps + count(last.live_generation)::integer AS open_steps, \
                    greatest({run}.next_ended_rank, max(last.ended_rank) + 1) AS next_ended_rank \
             FROM ( \
                 SELECT s.ended_rank, s.inline_attempt_claim_generation AS live_generation \
                 FROM perennial.{steps} s \
                 WHERE s.workflow_run_id = {run}.id \
                   AND s.retention_class_id = {run}.retention_class_id \
                 ORDER BY s.step_seq DESC LIMIT {LAST_STEPS_READ} \
             ) last \
         ) counters_now"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIVE: StepForCounters = StepForCounters::OpenWithLiveAttempt;

    fn ended(rank: i32) -> StepForCounters {
        StepForCounters::Ended { rank }
    }

    fn now(stored: (i32, i32), last_steps: &[StepForCounters]) -> (i32, i32) {
        let stored = StoredCounters {
            open_steps: stored.0,
            next_ended_rank: stored.1,
        };
        let now = CountersNow::of(stored, last_steps.iter().copied());
        (now.open_steps, now.next_ended_rank)
    }

    #[test]
    fn a_run_with_no_step_has_its_stored_counters() {
        assert_eq!(now((0, 1), &[]), (0, 1));
    }

    #[test]
    fn a_live_attempt_is_one_more_open_step() {
        assert_eq!(now((2, 5), &[ended(4), LIVE]), (3, 5));
    }

    /// Ten inline steps ended and the row still says 1: the last end gives the rank, with and
    /// without one more step that runs.
    #[test]
    fn the_newest_inline_end_gives_the_rank_when_the_row_is_behind() {
        assert_eq!(now((0, 1), &[ended(9), ended(10)]), (0, 11));
        assert_eq!(now((0, 1), &[ended(10), LIVE]), (1, 11));
    }

    #[test]
    fn exact_stored_counters_stay_as_they_are() {
        assert_eq!(now((2, 8), &[StepForCounters::Open, ended(3)]), (2, 8));
    }

    /// The engine has all steps of the segment, the read has two: both get the same counters.
    #[test]
    fn more_steps_than_two_change_nothing() {
        let all = [
            ended(1),
            StepForCounters::Open,
            ended(2),
            ended(3),
            ended(4),
            LIVE,
        ];
        let last_two = &all[all.len() - LAST_STEPS_READ..];
        assert_eq!(now((1, 3), &all), now((1, 3), last_two));
        assert_eq!(now((1, 3), &all), (2, 5));
    }

    /// Two tables with the columns that the join reads, and the runs 1 to 6. The steps of each
    /// run are `(step_seq, ended_rank, live)`, in no order.
    const RUNS_AND_STEPS: &str = "\
        CREATE SCHEMA perennial; \
        CREATE TABLE perennial.runs (id int, retention_class_id smallint DEFAULT 1, \
            open_steps int, next_ended_rank int); \
        CREATE TABLE perennial.steps (workflow_run_id int, step_seq int, \
            retention_class_id smallint DEFAULT 1, ended_rank int, \
            inline_attempt_claim_generation bigint); \
        INSERT INTO perennial.runs (id, open_steps, next_ended_rank) \
            VALUES (1, 0, 1), (2, 2, 5), (3, 0, 1), (4, 0, 1), (5, 2, 8), (6, 1, 3); \
        INSERT INTO perennial.steps (workflow_run_id, step_seq, ended_rank, \
                inline_attempt_claim_generation) VALUES \
            (2, 2, NULL, 7), (2, 1, 4, NULL), \
            (3, 9, 9, NULL), (3, 10, 10, NULL), (3, 8, 8, NULL), \
            (4, 11, NULL, 7), (4, 10, 10, NULL), \
            (5, 1, NULL, NULL), (5, 2, 3, NULL), \
            (6, 1, 1, NULL), (6, 2, NULL, NULL), (6, 3, 2, NULL), (6, 4, 3, NULL), \
            (6, 5, 4, NULL), (6, 6, NULL, 7)";

    /// The join gives the counters that the function gives for the same steps.
    #[tokio::test]
    async fn the_join_and_the_function_give_the_same_counters() {
        let database = crate::test_support::TestDatabase::create_empty().await;
        let client = database.client();
        client
            .batch_execute(RUNS_AND_STEPS)
            .await
            .expect("make the runs and their steps");
        let rows = client
            .query(
                &format!(
                    "SELECT counters_now.open_steps, counters_now.next_ended_rank \
                     FROM perennial.runs w {} ORDER BY w.id",
                    counters_now_join("w", "steps")
                ),
                &[],
            )
            .await
            .expect("read the counters");
        let read: Vec<(i32, i32)> = rows.iter().map(|row| (row.get(0), row.get(1))).collect();

        let open = StepForCounters::Open;
        let computed = [
            now((0, 1), &[]),
            now((2, 5), &[ended(4), LIVE]),
            now((0, 1), &[ended(9), ended(10)]),
            now((0, 1), &[ended(10), LIVE]),
            now((2, 8), &[open, ended(3)]),
            now((1, 3), &[ended(4), LIVE]),
        ];
        assert_eq!(read, computed);
    }
}
