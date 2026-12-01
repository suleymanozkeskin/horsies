//! Stand-ins for the start function `horsies_start_attempt`, and for the
//! stop of a workflow task whose start missed, in the database of one test:
//! the real function moves aside, and a stand-in with its signature takes
//! its name ([`replace_the_start`], [`refuse_the_stop_before_start`]).
//! Each test has a database of its own, so no other test meets the
//! stand-in.

use crate::test_support::sql::{self, TestPool};

/// Moves the start function of this test's database aside. The stand-ins
/// call it by its new name.
const MOVE_THE_START_ASIDE: &str = "
    ALTER FUNCTION horsies_start_attempt(uuid, text, timestamptz, integer, text, text)
    RENAME TO horsies_start_attempt_in_test
";

/// A start that commits, and whose answer does not decode: the row of
/// `STARTED` has no `started_at`, which the start's row contract refuses
/// (`BrokerError::ClaimContract`, not retryable).
pub(crate) const UNDECODABLE_START: &str = "
    CREATE FUNCTION horsies_start_attempt(
        p_task_id uuid, p_worker_id text, p_claimed_at timestamptz,
        p_worker_pid integer, p_worker_hostname text, p_worker_process_name text
    ) RETURNS TABLE(
        outcome text, miss_reason text, started_at timestamptz,
        workflow_id uuid, workflow_task_index integer, root_workflow_id uuid
    ) LANGUAGE sql AS $$
        SELECT started.outcome, started.miss_reason, NULL::timestamptz,
               started.workflow_id, started.workflow_task_index, started.root_workflow_id
        FROM horsies_start_attempt_in_test(
            p_task_id, p_worker_id, p_claimed_at,
            p_worker_pid, p_worker_hostname, p_worker_process_name
        ) AS started
    $$
";

/// A start that the server refuses with `serialization_failure` (SQLSTATE
/// `40001`, a cause that may clear): it writes nothing.
pub(crate) const TRANSIENT_START: &str = "
    CREATE FUNCTION horsies_start_attempt(
        p_task_id uuid, p_worker_id text, p_claimed_at timestamptz,
        p_worker_pid integer, p_worker_hostname text, p_worker_process_name text
    ) RETURNS TABLE(
        outcome text, miss_reason text, started_at timestamptz,
        workflow_id uuid, workflow_task_index integer, root_workflow_id uuid
    ) LANGUAGE plpgsql AS $$
    BEGIN
        RAISE EXCEPTION 'a start refused in the test' USING ERRCODE = '40001';
    END
    $$
";

/// A start that the server refuses with `read_only_sql_transaction`
/// (SQLSTATE `25006`, the answer of a standby or a demoted primary): it
/// writes nothing.
pub(crate) const READ_ONLY_START: &str = "
    CREATE FUNCTION horsies_start_attempt(
        p_task_id uuid, p_worker_id text, p_claimed_at timestamptz,
        p_worker_pid integer, p_worker_hostname text, p_worker_process_name text
    ) RETURNS TABLE(
        outcome text, miss_reason text, started_at timestamptz,
        workflow_id uuid, workflow_task_index integer, root_workflow_id uuid
    ) LANGUAGE plpgsql AS $$
    BEGIN
        RAISE EXCEPTION 'a start refused in the test' USING ERRCODE = '25006';
    END
    $$
";

/// Moves the stop of a workflow task whose start missed aside.
const MOVE_THE_STOP_BEFORE_START_ASIDE: &str = "
    ALTER FUNCTION horsies_workflow_task_stop_before_start(uuid, text, timestamptz, text, boolean)
    RENAME TO horsies_workflow_task_stop_before_start_in_test
";

/// The SQLSTATE of a stand-in of the stop of a workflow task whose start
/// missed ([`refuse_the_stop_before_start`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StopRefusal {
    /// `raise_exception` (`P0001`): the same stop meets it again.
    ForGood,
    /// `serialization_failure` (`40001`): a cause that may clear.
    MayClear,
}

impl StopRefusal {
    fn sqlstate(self) -> &'static str {
        match self {
            Self::ForGood => "P0001",
            Self::MayClear => "40001",
        }
    }
}

/// Puts a stand-in of `horsies_workflow_task_stop_before_start` in place of
/// the function of the database of `pool`: the server refuses each call
/// with the SQLSTATE of `refusal`, and nothing is written.
pub(crate) async fn refuse_the_stop_before_start(pool: &TestPool, refusal: StopRefusal) {
    let stand_in = format!(
        "CREATE FUNCTION horsies_workflow_task_stop_before_start(
             p_task_id uuid, p_worker_id text, p_claimed_at timestamptz,
             p_expiry_result text, p_orphan_self_heal boolean
         ) RETURNS TABLE(outcome text, move_outcome text) LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'a stop before start refused in the test' USING ERRCODE = '{}';
         END
         $$",
        refusal.sqlstate(),
    );
    let _moved = sql::raw_sql(MOVE_THE_STOP_BEFORE_START_ASIDE)
        .execute(pool)
        .await
        .expect("move the stop before start aside");
    let _created = sql::raw_sql(&stand_in)
        .execute(pool)
        .await
        .expect("create the stand-in of the stop before start");
}

/// Puts `stand_in` ([`UNDECODABLE_START`], [`TRANSIENT_START`] or
/// [`READ_ONLY_START`]) in place of the start function of the database of
/// `pool`.
pub(crate) async fn replace_the_start(pool: &TestPool, stand_in: &str) {
    let _moved = sql::raw_sql(MOVE_THE_START_ASIDE)
        .execute(pool)
        .await
        .expect("move the start function aside");
    let _created = sql::raw_sql(stand_in)
        .execute(pool)
        .await
        .expect("create the stand-in of the start function");
}
