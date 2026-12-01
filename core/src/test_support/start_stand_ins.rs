//! Stand-ins for the start function `horsies_start_attempt` in the database
//! of one test: the real function moves aside, and a stand-in with its
//! signature takes its name ([`replace_the_start`]). Each test has a
//! database of its own, so no other test meets the stand-in.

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

/// Puts `stand_in` ([`UNDECODABLE_START`] or [`TRANSIENT_START`]) in place
/// of the start function of the database of `pool`.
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
