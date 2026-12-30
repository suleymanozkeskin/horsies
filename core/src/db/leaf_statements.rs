//! The prepared leaf statements of one connection.
//!
//! A statement that names a leaf partition has no fixed text: the text holds
//! the name of the leaf, and a table gets a new leaf for each retention class
//! and each period. Sent with the unnamed statement, the server parses and
//! plans such a statement at each call. A connection that holds it prepared
//! sends Bind and Execute only, and the server keeps its plan.
//!
//! The leaves of a table come and go, so the texts have no end.
//! [`LeafStatements`] holds at most its [`LeafStatementBound`]. When it is
//! full, the statement that was used longest ago leaves it. The store hands
//! each statement that leaves back to its caller: the server statement is
//! closed when the last handle of it drops (the driver sends a protocol
//! Close, with no round trip of its own).
//!
//! The store does no I/O and prepares nothing. It holds what its caller
//! prepared.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use super::statement::ParameterType;

/// The start of a text whose `WITH` part names its leaves in the order of their drop
/// (`core::history::partitions::drop_order`). Such a text runs unnamed, so no connection holds it prepared.
pub(crate) const LEAVES_IN_DROP_ORDER: &str = "WITH leaves_in_drop_order AS (";

/// The most leaf statements that one connection holds prepared.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LeafStatementBound(NonZeroUsize);

impl LeafStatementBound {
    pub(crate) const fn new(statements: NonZeroUsize) -> Self {
        Self(statements)
    }

    pub(crate) const fn statements(self) -> usize {
        self.0.get()
    }
}

/// The statement texts that the engine holds prepared for the leaves of one
/// period of one retention class. An entry is one text, by the name that its
/// call gives to `PooledConnection::query_leaf`. A statement whose text has
/// two forms for one leaf stands twice.
///
/// A statement that begins to use `PooledConnection::query_leaf` gets its
/// entries here, and a statement that stops loses them. The scan
/// `core/tests/held_leaf_statements.rs` compares the names of this list with
/// the names that the production code gives. It does not see the forms of a
/// text.
///
/// The inserts of the task runs of queued steps and of a child run are not in
/// the list: they name no leaf. They take the trace of the run from the
/// wake-up of the call, and they read no row of the run.
const HELD_LEAF_STATEMENT_TEXTS: &[&str] = &[
    // A claim and a begin.
    //
    // The read of the task inputs, without the join of the owning workflow
    // runs and with it: two texts.
    "claims_read_task_run_inputs_leaf",
    "claims_read_task_run_inputs_leaf",
    // The begin update of the claimed step attempts of workflow runs.
    "claims_begin_update_batch_steps",
    // The read of the wake-ups that the claimed wake-ups replace.
    "claims_read_replaced_wake_ups_leaf",
    // A turn of a durable wake-up.
    //
    // The linger read.
    "durable_read_linger",
    // The read of the run row: with the row lock in a turn, and without it in
    // the dry replay of a live run, which no worker runs: two texts.
    "durable_load_run_row",
    "durable_load_run_row",
    // The fence read of the control columns of the run row (FOR UPDATE).
    "durable_load_run_fence",
    // The read of the open wait.
    "durable_waits_load_open_wait",
    // The read of the steps of the active segment.
    "durable_load_active_segment_steps",
    // The read of the outcomes of the active segment.
    "durable_load_active_segment_outcomes",
    // The write of the step limit of a segment.
    "durable_phase1_store_segment_step_limit",
    // The update of the step rows that end.
    "durable_end_step_rows",
    // The update of the step counters of the run.
    "durable_phase1_update_run_counters",
    // A call of a durable function.
    //
    // The look for an accepted stop of the run as a statement of its own, in
    // a transaction and outside one.
    "durable_frontier_read_stop_accepted",
    // The read of the clock for a recorded value, with that look.
    "durable_record_read_clock_and_stop",
    // The start of queued steps.
    //
    // Of one step: the insert of the step.
    "durable_insert_queued_task_step",
    // Of one step: the count of one more open step on the run.
    "durable_task_bump_open_steps",
    // Of a batch start: the insert of the steps.
    "durable_batch_insert_steps",
    // Of a batch start: the count of the steps on the run.
    "durable_batch_count_steps",
    // An inline step, at the begin and at the end of an attempt.
    //
    // The lock of the run.
    "durable_inline_lock_run",
    // The begin of a new step.
    "durable_inline_begin_new_step",
    // The read of the attempts before the next attempt of an open step.
    "durable_inline_attempts_before",
    // The update that sets the live facts of the next attempt.
    "durable_inline_set_retry_live_facts",
    // The end after a success.
    "durable_inline_end_success",
    // The end after a failure, with a retry and without one: one text.
    "durable_inline_end_failure",
    // The end hooks.
    //
    // The read of the facts of the run.
    "end_hooks_read_run_facts",
    // The read of the hook lists of the steps.
    "durable_read_step_hook_lists",
];

/// The number of the statement texts of one leaf: one for each entry of
/// [`HELD_LEAF_STATEMENT_TEXTS`].
const TEXTS_OF_ONE_LEAF: usize = HELD_LEAF_STATEMENT_TEXTS.len();

/// The leaves of one retention class that take work at one time: the leaf
/// of now, and the leaf before it for the jobs that end after the change of
/// the period.
const LEAVES_IN_WORK_OF_ONE_CLASS: usize = 2;

/// The retention classes whose statements a connection holds at one time:
/// engine tuning.
///
/// The server keeps a prepared statement with its plan in the process of its
/// connection. Measured with PostgreSQL 18 for one statement: a read by a
/// whole key 20 kB, an update of the run row 36 kB, the look for an accepted
/// stop 40 kB, the linger read 163 kB, the begin of a new inline step 263 kB,
/// the end of a successful one 327 kB.
/// The [`TEXTS_OF_ONE_LEAF`] texts of one leaf are 2.6 MB together. A worker
/// holds 26 of them for a leaf of a workflow class (2.3 MB), and one, the
/// input read, for a leaf of a class of plain tasks (0.2 MB).
/// Every pooled connection of every process can reach the bound, so the value
/// counts once for each connection of a deployment. With 2 classes the bound
/// is 10.4 MB for a connection. A connection holds only what it ran: one that
/// works for two workflow classes is below the bound.
///
/// A statement that names the partitioned parent table in place of a leaf
/// keeps a plan with a part for each leaf of that table, of every retention
/// class: the look for an accepted stop keeps 0.5 MB with 31 leaves of the
/// runs and 2 MB with 91.
///
/// A larger value lets the server keep more memory for each connection. A
/// smaller value makes a connection that works for more classes at one time
/// prepare again: one more round trip and one more plan for a use, which is
/// what the unnamed statement costs at every use. No answer depends on the
/// value: a statement that is not held is prepared again.
const CLASSES_HELD: usize = 2;

/// The bound of a pooled connection: the texts of the working set of
/// [`CLASSES_HELD`] retention classes.
pub(crate) const LEAF_STATEMENTS_OF_A_CONNECTION: LeafStatementBound = LeafStatementBound::new(
    match NonZeroUsize::new(TEXTS_OF_ONE_LEAF * LEAVES_IN_WORK_OF_ONE_CLASS * CLASSES_HELD) {
        Some(statements) => statements,
        None => panic!("the bound of the leaf statements must be positive"),
    },
);

/// What the store did to make room for a statement that it now holds.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Kept<S> {
    /// The store had room.
    WithRoom,
    /// The store was full: the statement that was used longest ago left it.
    InPlaceOfTheLeastRecent(S),
    /// The store held a statement for the same text, prepared with other
    /// parameter types: that statement left it.
    InPlaceOfTheSameText(S),
}

struct Held<S> {
    parameter_types: Box<[ParameterType]>,
    statement: S,
    /// The mark of the newest use of the statement ([`LeafStatements::uses`]).
    last_use: u64,
}

/// The prepared leaf statements of one connection, by their SQL text.
///
/// `S` is the handle of a prepared statement: the statement of the driver in
/// a pooled connection.
pub(crate) struct LeafStatements<S> {
    bound: LeafStatementBound,
    /// The count of the uses of the store. The use of a statement takes the
    /// next mark, so the statement with the lowest mark was used longest ago.
    uses: u64,
    held: HashMap<Box<str>, Held<S>>,
}

impl<S: Clone> LeafStatements<S> {
    pub(crate) fn new(bound: LeafStatementBound) -> Self {
        Self {
            bound,
            uses: 0,
            held: HashMap::new(),
        }
    }

    /// The count of the statements that the store holds: at most its bound.
    #[cfg(any(test, feature = "test-support"))]
    fn held_count(&self) -> usize {
        self.held.len()
    }

    /// The statement of `sql`, prepared with `parameter_types`, when the
    /// store holds it. A hit is the newest use of the statement.
    pub(crate) fn held(&mut self, sql: &str, parameter_types: &[ParameterType]) -> Option<S> {
        let mark = self.next_mark();
        let held = self.held.get_mut(sql)?;
        if held.parameter_types.as_ref() != parameter_types {
            return None;
        }
        held.last_use = mark;
        Some(held.statement.clone())
    }

    /// Holds `statement` for `sql` as the newest use. The answer names the
    /// statement that left the store for it, if one did: a statement of the
    /// same text first, else the least recently used one of a full store.
    pub(crate) fn keep(
        &mut self,
        sql: &str,
        parameter_types: &[ParameterType],
        statement: S,
    ) -> Kept<S> {
        let held = Held {
            parameter_types: parameter_types.into(),
            statement,
            last_use: self.next_mark(),
        };
        if let Some(same_text) = self.held.insert(sql.into(), held) {
            return Kept::InPlaceOfTheSameText(same_text.statement);
        }
        if self.held.len() <= self.bound.statements() {
            return Kept::WithRoom;
        }
        match self.take_least_recent() {
            Some(least_recent) => Kept::InPlaceOfTheLeastRecent(least_recent),
            None => Kept::WithRoom,
        }
    }

    /// Takes the statement of `sql` out of the store, when it holds one: the
    /// leaf of the statement is gone.
    pub(crate) fn forget(&mut self, sql: &str) -> Option<S> {
        self.held.remove(sql).map(|held| held.statement)
    }

    fn next_mark(&mut self) -> u64 {
        self.uses = self.uses.saturating_add(1);
        self.uses
    }

    /// Takes out the statement with the lowest mark. A scan of the whole
    /// store, at most its bound, and only when a statement comes into a full
    /// store.
    fn take_least_recent(&mut self) -> Option<S> {
        let least_recent = self
            .held
            .iter()
            .min_by_key(|(_sql, held)| held.last_use)
            .map(|(sql, _held)| sql.clone())?;
        self.forget(&least_recent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONE_UUID: &[ParameterType] = &[ParameterType::Uuid];
    const ONE_TEXT: &[ParameterType] = &[ParameterType::Text];

    fn store_of(statements: usize) -> LeafStatements<u32> {
        let bound = NonZeroUsize::new(statements).expect("a positive bound");
        LeafStatements::new(LeafStatementBound::new(bound))
    }

    #[test]
    fn a_kept_statement_is_held_for_its_text_and_its_parameter_types() {
        let mut store = store_of(2);
        assert_eq!(store.held("SELECT 1 FROM leaf_a", ONE_UUID), None);

        assert_eq!(
            store.keep("SELECT 1 FROM leaf_a", ONE_UUID, 7),
            Kept::WithRoom
        );

        assert_eq!(store.held("SELECT 1 FROM leaf_a", ONE_UUID), Some(7));
        assert_eq!(store.held("SELECT 1 FROM leaf_b", ONE_UUID), None);
        assert_eq!(store.held("SELECT 1 FROM leaf_a", ONE_TEXT), None);
        assert_eq!(store.held_count(), 1);
    }

    #[test]
    fn a_full_store_lets_the_statement_go_that_was_used_longest_ago() {
        let mut store = store_of(2);
        assert_eq!(store.keep("a", ONE_UUID, 1), Kept::WithRoom);
        assert_eq!(store.keep("b", ONE_UUID, 2), Kept::WithRoom);
        // The use of `a` makes `b` the statement that was used longest ago.
        assert_eq!(store.held("a", ONE_UUID), Some(1));

        assert_eq!(
            store.keep("c", ONE_UUID, 3),
            Kept::InPlaceOfTheLeastRecent(2)
        );

        assert_eq!(store.held_count(), 2);
        assert_eq!(store.held("b", ONE_UUID), None);
        assert_eq!(store.held("a", ONE_UUID), Some(1));
        assert_eq!(store.held("c", ONE_UUID), Some(3));
    }

    #[test]
    fn a_text_that_is_kept_again_replaces_its_statement_and_takes_no_room() {
        let mut store = store_of(2);
        assert_eq!(store.keep("a", ONE_UUID, 1), Kept::WithRoom);
        assert_eq!(store.keep("b", ONE_UUID, 2), Kept::WithRoom);

        assert_eq!(store.keep("a", ONE_TEXT, 3), Kept::InPlaceOfTheSameText(1));

        assert_eq!(store.held_count(), 2);
        assert_eq!(store.held("a", ONE_UUID), None);
        assert_eq!(store.held("a", ONE_TEXT), Some(3));
        assert_eq!(store.held("b", ONE_UUID), Some(2));
    }

    #[test]
    fn a_forgotten_statement_leaves_the_store() {
        let mut store = store_of(2);
        assert_eq!(store.keep("a", ONE_UUID, 1), Kept::WithRoom);

        assert_eq!(store.forget("a"), Some(1));

        assert_eq!(store.forget("a"), None);
        assert_eq!(store.held("a", ONE_UUID), None);
        assert_eq!(store.held_count(), 0);
    }

    #[test]
    fn a_miss_with_other_parameter_types_does_not_renew_the_statement() {
        let mut store = store_of(2);
        assert_eq!(store.keep("a", ONE_UUID, 1), Kept::WithRoom);
        assert_eq!(store.keep("b", ONE_UUID, 2), Kept::WithRoom);
        assert_eq!(store.held("a", ONE_TEXT), None);

        // `a` is still the statement that was used longest ago.
        assert_eq!(
            store.keep("c", ONE_UUID, 3),
            Kept::InPlaceOfTheLeastRecent(1)
        );
    }

    #[test]
    fn the_bound_of_a_pooled_connection_is_the_working_set_of_the_classes_held() {
        assert_eq!(
            LEAF_STATEMENTS_OF_A_CONNECTION.statements(),
            TEXTS_OF_ONE_LEAF * LEAVES_IN_WORK_OF_ONE_CLASS * CLASSES_HELD
        );
        // 28 texts, 2 leaves of a class, 2 classes. The docs page
        // `internals/performance.md` states the three numbers and the bound.
        assert_eq!(TEXTS_OF_ONE_LEAF, 28);
        assert_eq!(LEAF_STATEMENTS_OF_A_CONNECTION.statements(), 112);
    }
}
