//! The fencing token of a run: what task code writes next to its writes to
//! another system, so that the system can refuse the writes of an earlier
//! attempt of the same task (Python: `TaskRuntime.fencing_token`,
//! `clients/python/horsies/core/task_runtime.py`).
//!
//! The value is `(rerun_epoch << 16) | attempt`: the attempt number of the
//! claim that runs the body, with the rerun epoch of its task run above it
//! (nothing above it for a run that is not a rerun). Each retry of a RUNNING
//! row adds 1 to its retry count before the row can be claimed again, and a
//! claim that never started runs no task code. A rerun takes its epoch from
//! a sequence in its own insert, so every rerun of a chain has a greater epoch
//! than every run that was inserted before it. For one operation chain, an
//! attempt whose body runs after another attempt of the chain has a greater
//! value. The value depends on no clock.

use uuid::Uuid;

use crate::core::task::lineage::{AttemptLineage, AttemptOrigin, RerunEpoch, RootOrigin};
use crate::events::{AttemptNumber, MaxRetries, RetriesLeft};

/// The fencing token of one run: the first task run of its operation chain
/// and a value.
///
/// - Two reads in one attempt give the same token.
/// - An attempt that runs after another attempt of the same chain gives a
///   greater value, across retries and across reruns.
/// - The value depends on no clock.
/// - The value is `(rerun_epoch << 16) | attempt`. Compare the values of one
///   chain only; do not depend on the number itself.
///
/// The token has no order across chains: the tokens of two chains are not
/// comparable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FencingToken {
    operation_chain_root: Uuid,
    value: u64,
}

impl FencingToken {
    /// The token of attempt `attempt` of a task run with the rerun epoch
    /// `epoch`, in the chain that starts at `operation_chain_root`.
    pub(crate) fn new(
        operation_chain_root: Uuid,
        epoch: RerunEpoch,
        attempt: AttemptNumber,
    ) -> Self {
        Self {
            operation_chain_root,
            value: epoch.token_part() | u64::from(attempt.get()),
        }
    }

    /// The first task run of the chain. The token orders the attempts of this
    /// chain only.
    pub fn operation_chain_root(&self) -> Uuid {
        self.operation_chain_root
    }

    /// The value, which fits a PostgreSQL `bigint` and a JSON number.
    pub fn value(&self) -> u64 {
        self.value
    }
}

/// The first task run of the operation chain of a task run: the run that its
/// rerun chain starts at when it is a rerun, and the run itself otherwise.
/// The reads and the attempt facts of a body give the id of this run as the
/// operation key. Pure.
pub const fn operation_chain_root(rerun_root: Option<Uuid>, task_run_id: Uuid) -> Uuid {
    match rerun_root {
        Some(root) => root,
        None => task_run_id,
    }
}

/// Where an attempt runs: on a claim of a worker, or in a test run that has
/// no worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AttemptPlace {
    /// The attempt holds a claim that a worker made.
    Claimed(ClaimedPlace),
    /// A test run: no worker claimed it.
    TestRun(TestRunPlace),
}

/// Where a test run gets its retention class from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TestRunPlace {
    /// A run of the test runtime: the retention class of its task run row.
    OfRuntimeRun { retention_class_id: i16 },
    /// A unit test of a body: no database holds a task run, so no class.
    NoDatabase,
}

/// The facts of the claim of an attempt that a worker runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClaimedPlace {
    /// The registered numeric id of the worker that owns the begun attempt.
    pub worker_id: i32,
    /// The partition retention class of the task run.
    pub retention_class_id: i16,
    /// The stored origin code of the task run (1 to 7).
    pub origin_code: i16,
}

/// The facts of one attempt of a task that its body reads: the task id, the
/// attempt number, and the retry budget of the task row.
///
/// - `task_id` is the same on every attempt of the task.
/// - `attempt` is 1 on the first run and rises by 1 on each retry.
/// - `max_retries` is the retry budget that the task row holds.
/// - `retries_left` is `max_retries - (attempt - 1)`, and 0 when the attempt
///   is past the budget. A non-retryable error code or `good_until` can end
///   the retries before it reaches 0.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TaskAttempt {
    task_id: Uuid,
    operation_chain_root: Uuid,
    attempt: AttemptNumber,
    max_retries: MaxRetries,
    place: AttemptPlace,
    lineage: AttemptLineage,
}

impl TaskAttempt {
    /// The facts of attempt `attempt` of task `task_id`, whose row holds the
    /// retry budget `max_retries`, and whose operation chain starts at the
    /// task run `operation_chain_root` (see [`operation_chain_root`]).
    pub(crate) fn new(
        task_id: Uuid,
        operation_chain_root: Uuid,
        attempt: AttemptNumber,
        max_retries: MaxRetries,
    ) -> Self {
        Self {
            task_id,
            operation_chain_root,
            attempt,
            max_retries,
            place: AttemptPlace::TestRun(TestRunPlace::NoDatabase),
            lineage: AttemptLineage::of_plain_send(),
        }
    }

    /// These facts for an attempt whose task run has the lineage `lineage`.
    pub(crate) fn with_lineage(self, lineage: AttemptLineage) -> Self {
        Self { lineage, ..self }
    }

    /// These facts for an attempt that holds the claim `place`.
    pub(crate) fn placed(self, place: AttemptPlace) -> Self {
        Self { place, ..self }
    }

    /// Where the attempt runs: the worker, the retention class and the origin
    /// code of a claimed attempt, or a test run.
    pub fn place(&self) -> AttemptPlace {
        self.place
    }

    /// The id of the task. It is the same on every attempt.
    pub fn task_id(&self) -> Uuid {
        self.task_id
    }

    /// The attempt number: 1 is the first run.
    pub fn attempt(&self) -> AttemptNumber {
        self.attempt
    }

    /// The retry budget of the task.
    pub fn max_retries(&self) -> MaxRetries {
        self.max_retries
    }

    /// The retries left after this attempt: `max_retries - (attempt - 1)`,
    /// and 0 when the attempt is past the budget.
    pub fn retries_left(&self) -> RetriesLeft {
        let used = self.attempt.get() - 1;
        let left = self.max_retries.get().saturating_sub(used);
        match RetriesLeft::try_from(left) {
            Ok(left) => left,
            Err(outside) => unreachable!(
                "a budget of 0 to MAX_TASK_RETRIES less the retries used stays in that range: {outside}"
            ),
        }
    }

    /// The fencing token of this attempt.
    pub fn fencing_token(&self) -> FencingToken {
        FencingToken::new(
            self.operation_chain_root,
            self.lineage.rerun_epoch(),
            self.attempt,
        )
    }

    /// The rerun epoch of the task run of this attempt.
    pub fn rerun_epoch(&self) -> RerunEpoch {
        self.lineage.rerun_epoch()
    }

    /// What made the task run of this attempt.
    pub fn origin(&self) -> &AttemptOrigin {
        self.lineage.origin()
    }

    /// What made the top of the lineage of the task run of this attempt
    /// (through steps, child runs, reruns and end hooks).
    pub fn root_origin(&self) -> &RootOrigin {
        self.lineage.root_origin()
    }

    /// Stable equality idempotency key for the operation of this task run: the
    /// id of the first task run of its chain, as text. It is the key that a
    /// read of the run gives (`TaskRunRecord::operation_key`).
    ///
    /// Pass alone to an outside system that checks idempotency keys for
    /// equality; every retry of the task run and every rerun of its chain
    /// observes the same key, while the runs of other chains receive other
    /// keys.
    pub fn operation_key(&self) -> String {
        self.operation_chain_root.to_string()
    }
}

/// Why no attempt facts were read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TaskAttemptRefused {
    /// The caller is not the body of a run in a worker child, nor work that
    /// an async body started with `spawn_in_run`, nor the thread of a
    /// blocking body.
    #[error(
        "the attempt facts were read outside a task run: only the body of a run, work that an \
         async body started with spawn_in_run, and the thread of a blocking body have them"
    )]
    NotInARun,
}

/// Why no fencing token was read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FencingTokenRefused {
    /// The caller is not the body of a run in a worker child, nor work that
    /// an async body started with `spawn_in_run`, nor the thread of a
    /// blocking body.
    #[error(
        "the fencing token was read outside a task run: only the body of a run, work that an \
         async body started with spawn_in_run, and the thread of a blocking body have one"
    )]
    NotInARun,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attempt(value: u32) -> AttemptNumber {
        AttemptNumber::try_from(value).expect("an attempt number")
    }

    #[test]
    fn a_token_gives_its_chain_root_and_value() {
        let chain_root = Uuid::new_v4();
        let token = FencingToken::new(chain_root, RerunEpoch::NotARerun, attempt(2));
        assert_eq!(token.operation_chain_root(), chain_root);
        assert_eq!(token.value(), 2);
    }

    #[test]
    fn a_later_attempt_of_one_task_has_a_greater_value() {
        let chain_root = Uuid::new_v4();
        let first = FencingToken::new(chain_root, RerunEpoch::NotARerun, attempt(1));
        let second = FencingToken::new(chain_root, RerunEpoch::NotARerun, attempt(2));
        assert_ne!(first, second);
        assert!(second.value() > first.value());
    }

    fn epoch(stored: i32) -> RerunEpoch {
        RerunEpoch::of_stored(Some(stored)).expect("an epoch")
    }

    #[test]
    fn a_rerun_of_a_chain_outranks_every_attempt_of_every_earlier_run() {
        let chain_root = Uuid::new_v4();
        let last_of_source = FencingToken::new(chain_root, RerunEpoch::NotARerun, attempt(32_767));
        let first_of_rerun = FencingToken::new(chain_root, epoch(1), attempt(1));
        assert!(first_of_rerun.value() > last_of_source.value());
        assert_eq!(first_of_rerun.value(), (1 << 16) | 1);
        let last_of_rerun = FencingToken::new(chain_root, epoch(1), attempt(32_767));
        let first_of_later_rerun = FencingToken::new(chain_root, epoch(2), attempt(1));
        assert!(first_of_later_rerun.value() > last_of_rerun.value());
    }

    #[test]
    fn the_token_of_the_greatest_epoch_and_attempt_fits_a_u64() {
        let token = FencingToken::new(Uuid::new_v4(), epoch(i32::MAX), attempt(32_767));
        assert_eq!(
            token.value(),
            (u64::from(i32::MAX.unsigned_abs()) << 16) | u64::from(i16::MAX.unsigned_abs())
        );
    }

    fn facts(attempt_number: u32, max_retries: u32) -> TaskAttempt {
        TaskAttempt::new(
            Uuid::new_v4(),
            Uuid::new_v4(),
            attempt(attempt_number),
            MaxRetries::try_from(max_retries).expect("a retry budget"),
        )
    }

    #[test]
    fn a_first_attempt_has_all_its_retries_left() {
        let first = facts(1, 3);
        assert_eq!(first.attempt().get(), 1);
        assert_eq!(first.max_retries().get(), 3);
        assert_eq!(first.retries_left().get(), 3);
    }

    #[test]
    fn a_retry_is_the_next_attempt_with_one_retry_less() {
        let retry = facts(2, 3);
        assert_eq!(retry.attempt().get(), 2);
        assert_eq!(retry.retries_left().get(), 2);
    }

    #[test]
    fn the_last_attempt_has_no_retries_left() {
        assert_eq!(facts(4, 3).retries_left().get(), 0);
    }

    #[test]
    fn an_attempt_past_the_budget_has_no_retries_left() {
        assert_eq!(facts(9, 3).retries_left().get(), 0);
    }

    #[test]
    fn the_facts_give_the_fencing_token_of_their_attempt() {
        let retry = facts(2, 3);
        let token = retry.fencing_token();
        assert_eq!(token.value(), 2);
        assert_eq!(
            token.operation_chain_root().to_string(),
            retry.operation_key()
        );
    }

    #[test]
    fn the_refusal_names_the_places_that_have_the_facts() {
        let text = TaskAttemptRefused::NotInARun.to_string();
        assert!(text.contains("outside a task run"));
        assert!(text.contains("spawn_in_run"));
    }

    #[test]
    fn the_refusal_names_the_places_that_have_a_token() {
        let text = FencingTokenRefused::NotInARun.to_string();
        assert!(text.contains("outside a task run"));
        assert!(text.contains("spawn_in_run"));
    }

    #[test]
    fn the_operation_key_is_the_chain_root_across_retries_and_reruns_and_differs_per_chain() {
        let task_id = Uuid::new_v4();
        let rerun_id = Uuid::new_v4();
        let other_chain = Uuid::new_v4();
        let budget = MaxRetries::try_from(3).expect("a retry budget");
        let first_root = operation_chain_root(None, task_id);
        let rerun_root = operation_chain_root(Some(task_id), rerun_id);
        assert_eq!(first_root, task_id);
        assert_eq!(rerun_root, task_id);
        let attempt_1 = TaskAttempt::new(task_id, first_root, attempt(1), budget);
        let attempt_2 = TaskAttempt::new(task_id, first_root, attempt(2), budget);
        let rerun = TaskAttempt::new(rerun_id, rerun_root, attempt(1), budget);
        let other = TaskAttempt::new(other_chain, other_chain, attempt(1), budget);

        assert_eq!(attempt_1.operation_key(), task_id.to_string());
        assert_eq!(attempt_1.operation_key(), attempt_2.operation_key());
        assert_eq!(attempt_1.operation_key(), rerun.operation_key());
        assert!(attempt_2.fencing_token().value() > attempt_1.fencing_token().value());
        assert_ne!(attempt_1.operation_key(), other.operation_key());
    }

    #[test]
    fn the_token_of_a_rerun_attempt_outranks_every_attempt_before_it_in_the_chain() {
        let source = Uuid::new_v4();
        let budget = MaxRetries::try_from(3).expect("a retry budget");
        let last_of_source = TaskAttempt::new(source, source, attempt(4), budget);
        let rerun = TaskAttempt::new(Uuid::new_v4(), source, attempt(1), budget).with_lineage(
            AttemptLineage::new(
                epoch(3),
                AttemptOrigin::RerunOf {
                    source: crate::refusal::RunId::Task(crate::refusal::TaskRunId::new(source)),
                },
                RootOrigin::Known(AttemptOrigin::SentByCaller),
            ),
        );
        assert_eq!(rerun.fencing_token().value(), (3 << 16) | 1);
        assert!(rerun.fencing_token().value() > last_of_source.fencing_token().value());
        assert_eq!(
            rerun.fencing_token().operation_chain_root(),
            last_of_source.fencing_token().operation_chain_root()
        );
        assert_eq!(rerun.rerun_epoch(), epoch(3));
        assert_eq!(
            rerun.root_origin(),
            &RootOrigin::Known(AttemptOrigin::SentByCaller)
        );
    }

    #[test]
    fn an_attempt_keeps_the_place_of_its_claim_and_a_test_run_has_none() {
        let task_id = Uuid::from_u128(5);
        let bare = TaskAttempt::new(task_id, task_id, attempt(1), MaxRetries::SMALLEST);
        assert_eq!(
            bare.place(),
            AttemptPlace::TestRun(TestRunPlace::NoDatabase)
        );
        let place = ClaimedPlace {
            worker_id: 7,
            retention_class_id: 3,
            origin_code: 2,
        };
        let claimed = bare.placed(AttemptPlace::Claimed(place));
        assert_eq!(claimed.place(), AttemptPlace::Claimed(place));
    }
}
