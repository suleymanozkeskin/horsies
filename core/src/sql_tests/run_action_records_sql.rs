//! The run action records of migration 1039
//! (`core/migrations/1039_run_action_records.sql`).
//!
//! - Each CHECK of `horsies_graph_node_actions` and `horsies_run_actions`
//!   refuses its illegal value, and each legal entry state is accepted.
//! - Each new arm of the event kind CHECK accepts its shape and refuses the
//!   neighbour shape; the length arms hold at 1,024 and 255 bytes and refuse
//!   one byte more and an empty text.
//! - The declarations of the start (`cases/run_action_declarations_cases.sql`,
//!   with the helpers of `cases/baseline_workflow_fixtures.sql`): the start
//!   and the `TREE` child start write one row per declaring node and none for
//!   the others; the tree check refuses a declaration on a sub-workflow node
//!   and a declaration that is not a JSON object.
//! - No new column has a default.
//! - The cancel policy of a run: the migration writes it on each cancelled
//!   run; the CHECKs refuse it on a run that a cancel did not end, refuse its
//!   absence on one that a cancel ended, and refuse a skip of the actions on
//!   a run whose intended end is `CANCELLED`; the user cancel writes it on
//!   every run of its tree.

use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::Client;
use uuid::Uuid;

use super::baseline_workflow_functions::FIXTURES_SQL;
use super::harness::{chain_sql_before, describe, BaselineDatabase};
use crate::broker::migrations::RUN_ACTION_RECORDS_MIGRATION_VERSION;
use crate::migration_sql_file_texts;
use crate::test_support::TestDatabase;

/// The run of the rows of these tests.
const RUN: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_00a1);
/// A task node of [`RUN`].
const NODE: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_00b1);
/// The valid entry of [`RUN`] that each case of the entry CHECKs changes.
const ENTRY: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_00c1);
/// A second entry of [`RUN`].
const SECOND_ENTRY: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_00c2);
/// A task id that an entry names.
const ACTION_TASK: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_00d1);

/// The by-state CHECK of the cancel policy.
const POLICY_BY_STATE: &str = "horsies_runs_cancel_policy_by_state";
/// The CHECK that a run whose intended end is `CANCELLED` runs its actions.
const ACTIONS_BY_INTENDED_END: &str = "horsies_runs_cancel_actions_by_intended_end";
/// The event kind CHECK.
const EVENT_KIND_SHAPE: &str = "horsies_run_events_kind_shape";

/// The run of [`RUN`], `ACTIVE`.
const RUN_ROW_SQL: &str = "
    INSERT INTO horsies_runs (
        id, name, status, on_error, depth, root_run_id, sent_at, created_at, updated_at, form, build_stage
    ) VALUES (
        '00000000-0000-4000-8000-0000000000a1', 'records.run', 'ACTIVE', 'fail', 0,
        '00000000-0000-4000-8000-0000000000a1', now(), now(), now(), 'GRAPH', 'BUILT'
    )
";

/// The task node of [`NODE`] in [`RUN`].
const NODE_ROW_SQL: &str = "
    INSERT INTO horsies_graph_nodes (
        id, run_id, node_index, node_id, task_name, input, queue_name, priority, dependencies,
        allow_failed_dependencies, join_type, max_retries, execution, retention_class_key, downstream_child_graph,
        status, node_kind, created_at
    ) VALUES (
        '00000000-0000-4000-8000-0000000000b1', '00000000-0000-4000-8000-0000000000a1', 0, 'node_0',
        'records.task', '{}', 'default', 100, '{}', 'NONE', 'all', 0, 'ISOLATED', 'forever', 'NONE',
        'PENDING', 'TASK', now()
    )
";

/// A valid declaration of [`NODE`].
const DECLARATION_ROW_SQL: &str = "
    INSERT INTO horsies_graph_node_actions (
        node_row_id, task_name, output_parameter, bound_arguments, queue_name, priority, execution, max_retries,
        task_options, retention_class_key
    ) VALUES (
        '00000000-0000-4000-8000-0000000000b1', 'records.undo', 'charge', '{}', 'default', 50, 'ISOLATED', 0,
        NULL, 'forever'
    )
";

/// One `OWN` entry. Parameters: `$1` id, `$2` run, `$3` completion_seq,
/// `$4` state, `$5` failed_attempts, `$6` task id, `$7` last error; the due
/// time is set exactly on `RETRY_WAIT`.
const ENTRY_ROW_SQL: &str = "
    INSERT INTO horsies_run_actions (
        id, run_id, completion_seq, entry_kind, attached_from_run_id, source_node_index, task_name, queue_name,
        priority, execution, max_retries, task_options, retention_class_key, output_parameter, node_output,
        bound_arguments, input_bound, state, failed_attempts, next_due_at, task_id, last_error, registered_at,
        state_changed_at
    ) VALUES (
        $1, $2, $3, 'OWN', NULL, 0, 'records.undo', 'default', 50, 'ISOLATED', 0, NULL, 'forever', 'charge',
        '{\"ok\":1}', '{}', 1048576, $4::text, $5::smallint,
        CASE WHEN $4::text = 'RETRY_WAIT' THEN now() + interval '30 seconds' END, $6::uuid, $7::text, now(), now()
    )
";

/// One run-level event of [`RUN`]. Parameters: `$1` kind, `$2` task id,
/// `$3` blocked reason, `$4` operator reason, `$5` signal key.
const RUN_EVENT_SQL: &str = "
    INSERT INTO horsies_run_events (
        run_id, event_id, event_kind, occurred_at, graph_node_row_id, task_id, history_class, terminalization_kind,
        run_level_run_id, blocked_reason, operator_reason, signal_dedup_key, status_key
    ) VALUES (
        '00000000-0000-4000-8000-0000000000a1', nextval('horsies_run_event_id'), $1::text, now(), NULL, $2::uuid,
        NULL, NULL, '00000000-0000-4000-8000-0000000000a1', $3::text, $4::text, $5::text, NULL
    )
";

/// One root run with the cancel policy. Parameters: `$1` status, `$2`
/// intended end, `$3` task policy, `$4` actions policy. A `BLOCKED` run is
/// blocked on a failed action.
const POLICY_RUN_SQL: &str = "
    INSERT INTO horsies_runs (
        id, name, status, on_error, depth, sent_at, created_at, updated_at, form, build_stage, blocked_reason,
        blocked_detail, intended_end, cancel_task_policy, cancel_actions
    ) VALUES (
        gen_random_uuid(), 'records.policy', $1::text, 'fail', 0, now(), now(), now(), 'GRAPH', 'BUILT',
        CASE WHEN $1::text = 'BLOCKED' THEN 'IF_NOT_COMPLETE_ACTION_FAILED' END,
        CASE WHEN $1::text = 'BLOCKED' THEN '{}' END,
        $2::text, $3::text, $4::text
    )
";

/// The runs that a database before migration 1039 holds, one per stored
/// state, two of them `CANCELLED` (a root and its child).
const RUNS_BEFORE_THE_POLICY_SQL: &str = "
    INSERT INTO horsies_runs (
        id, name, status, on_error, depth, root_run_id, parent_run_id, parent_node_index, sent_at, created_at,
        updated_at, completed_at, form, build_stage, blocked_reason, blocked_detail, intended_end
    )
    SELECT s.id::uuid, s.name, s.status, 'fail', s.depth, '00000000-0000-4000-8000-00000000e001'::uuid,
           CASE WHEN s.depth = 1 THEN '00000000-0000-4000-8000-00000000e001'::uuid END,
           CASE WHEN s.depth = 1 THEN 0 END, now(), now(), now(),
           CASE WHEN s.status IN ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED') THEN now() END, 'GRAPH', 'BUILT',
           CASE WHEN s.status = 'BLOCKED' THEN 'RECORD_UNREADABLE' END,
           CASE WHEN s.status = 'BLOCKED' THEN '{}' END,
           CASE WHEN s.status = 'RUNNING_IF_NOT_COMPLETE_ACTIONS' THEN 'FAILED' END
    FROM (VALUES
        ('00000000-0000-4000-8000-00000000e001', 'fill.1.cancelled', 'CANCELLED', 0),
        ('00000000-0000-4000-8000-00000000e002', 'fill.2.cancelled.child', 'CANCELLED', 1),
        ('00000000-0000-4000-8000-00000000e003', 'fill.3.active', 'ACTIVE', 1),
        ('00000000-0000-4000-8000-00000000e004', 'fill.4.paused', 'PAUSED', 1),
        ('00000000-0000-4000-8000-00000000e005', 'fill.5.completed', 'COMPLETED', 1),
        ('00000000-0000-4000-8000-00000000e006', 'fill.6.failed', 'FAILED', 1),
        ('00000000-0000-4000-8000-00000000e007', 'fill.7.expired', 'EXPIRED', 1),
        ('00000000-0000-4000-8000-00000000e008', 'fill.8.blocked', 'BLOCKED', 1),
        ('00000000-0000-4000-8000-00000000e009', 'fill.9.actions', 'RUNNING_IF_NOT_COMPLETE_ACTIONS', 1)
    ) AS s(id, name, status, depth)
";

/// The cancel policy of each run, by name: `name status task_policy
/// actions_policy`, with `-` for NULL.
const POLICY_BY_NAME_SQL: &str = "
    SELECT name || ' ' || status || ' ' || coalesce(cancel_task_policy, '-') || ' '
           || coalesce(cancel_actions, '-')
    FROM horsies_runs ORDER BY name
";

/// The tree of a user cancel: an `ACTIVE` root, a `PAUSED` child and its
/// `ACTIVE` grandchild, and a `COMPLETED` child.
const CANCEL_TREE_SQL: &str = "
    INSERT INTO horsies_runs (
        id, name, status, on_error, depth, root_run_id, parent_run_id, parent_node_index, sent_at, created_at,
        updated_at, completed_at, form, build_stage
    )
    SELECT s.id::uuid, s.name, s.status, 'fail', s.depth, '00000000-0000-4000-8000-00000000f001'::uuid,
           s.parent::uuid, s.parent_index, now(), now(), now(),
           CASE WHEN s.status = 'COMPLETED' THEN now() END, 'GRAPH', 'BUILT'
    FROM (VALUES
        ('00000000-0000-4000-8000-00000000f001', 'tree.1.root', 'ACTIVE', 0, NULL, NULL),
        ('00000000-0000-4000-8000-00000000f002', 'tree.2.child', 'PAUSED', 1,
         '00000000-0000-4000-8000-00000000f001', 0),
        ('00000000-0000-4000-8000-00000000f003', 'tree.3.grandchild', 'ACTIVE', 2,
         '00000000-0000-4000-8000-00000000f002', 0),
        ('00000000-0000-4000-8000-00000000f004', 'tree.4.completed.child', 'COMPLETED', 1,
         '00000000-0000-4000-8000-00000000f001', 1)
    ) AS s(id, name, status, depth, parent, parent_index)
";

/// The user cancel of the root of [`CANCEL_TREE_SQL`].
const CANCEL_ROOT_SQL: &str = "
    SELECT outcome, cardinality(cancelled_workflow_ids)
    FROM horsies_run_cancel('00000000-0000-4000-8000-00000000f001', build_release_line())
";

/// A database after the whole chain with the run of [`RUN`] and its task
/// node.
async fn database_with_a_node() -> BaselineDatabase {
    BaselineDatabase::create(&[RUN_ROW_SQL, NODE_ROW_SQL]).await
}

/// Asserts that `outcome` is a refusal with `state` by `constraint`.
fn assert_refused(
    outcome: Result<u64, tokio_postgres::Error>,
    state: &SqlState,
    constraint: &str,
    case: &str,
) {
    let error = outcome.expect_err(case);
    let database_error = error
        .as_db_error()
        .unwrap_or_else(|| panic!("{case}: not a server error: {error}"));
    assert_eq!(database_error.code(), state, "{case}: {}", describe(&error));
    assert_eq!(
        database_error.constraint().unwrap_or_default(),
        constraint,
        "{case}: {}",
        describe(&error)
    );
}

/// Runs `statement` with `parameters` and asserts that it wrote one row.
async fn assert_accepted(
    client: &Client,
    statement: &str,
    parameters: &[&(dyn ToSql + Sync)],
    case: &str,
) {
    let written = client
        .execute(statement, parameters)
        .await
        .unwrap_or_else(|error| panic!("{case}: {}", describe(&error)));
    assert_eq!(written, 1, "{case}");
}

/// Runs `statement` in a transaction that is rolled back, and returns its
/// outcome: each case starts from the same rows.
async fn rolled_back(
    client: &Client,
    statement: &str,
    parameters: &[&(dyn ToSql + Sync)],
) -> Result<u64, tokio_postgres::Error> {
    client
        .batch_execute("BEGIN")
        .await
        .unwrap_or_else(|error| panic!("BEGIN: {}", describe(&error)));
    let outcome = client.execute(statement, parameters).await;
    client
        .batch_execute("ROLLBACK")
        .await
        .unwrap_or_else(|error| panic!("ROLLBACK: {}", describe(&error)));
    outcome
}

/// One `(case, SET text, CHECK)` per illegal value of a declaration.
const DECLARATION_REFUSALS: [(&str, &str, &str); 11] = [
    (
        "priority 0",
        "priority = 0",
        "horsies_graph_node_actions_priority_range",
    ),
    (
        "priority 101",
        "priority = 101",
        "horsies_graph_node_actions_priority_range",
    ),
    (
        "max_retries -1",
        "max_retries = -1",
        "horsies_graph_node_actions_max_retries_bounded",
    ),
    (
        "max_retries 21",
        "max_retries = 21",
        "horsies_graph_node_actions_max_retries_bounded",
    ),
    (
        "a queue of 53 bytes",
        "queue_name = repeat('q', 53)",
        "horsies_graph_node_actions_queue_name_length",
    ),
    (
        "an unknown execution",
        "execution = 'THREAD'",
        "horsies_graph_node_actions_execution_known",
    ),
    (
        "an empty output parameter",
        "output_parameter = ''",
        "horsies_graph_node_actions_output_parameter_length",
    ),
    (
        "an output parameter of 256 bytes",
        "output_parameter = repeat('é', 128)",
        "horsies_graph_node_actions_output_parameter_length",
    ),
    (
        "a retention class of 0 days",
        "retention_class_key = 'standard_0d'",
        "horsies_graph_node_actions_retention_class_known",
    ),
    (
        "a retention class of 1,826 days",
        "retention_class_key = 'standard_1826d'",
        "horsies_graph_node_actions_retention_class_known",
    ),
    (
        "an unknown retention class",
        "retention_class_key = 'weekly'",
        "horsies_graph_node_actions_retention_class_known",
    ),
];

/// Each CHECK of the declaration table refuses its illegal value; the
/// bounds themselves are accepted.
#[tokio::test]
async fn each_declaration_check_refuses_its_illegal_value() {
    let database = database_with_a_node().await;
    let session = database.session().await;
    let client = session.client();
    assert_accepted(client, DECLARATION_ROW_SQL, &[], "a valid declaration").await;
    for (case, set, constraint) in DECLARATION_REFUSALS {
        let statement =
            format!("UPDATE horsies_graph_node_actions SET {set} WHERE node_row_id = $1");
        let outcome = rolled_back(client, &statement, &[&NODE]).await;
        assert_refused(outcome, &SqlState::CHECK_VIOLATION, constraint, case);
    }
    let accepted = [
        "priority = 1, max_retries = 20, queue_name = repeat('q', 52), execution = 'SHARED_THREAD', \
         output_parameter = repeat('p', 255), retention_class_key = 'standard_1825d'",
        "priority = 100, max_retries = 0, execution = 'SHARED_ASYNC', output_parameter = 'x', \
         retention_class_key = 'standard_1d', task_options = '{\"max_retries\":3}'",
    ];
    for set in accepted {
        let statement =
            format!("UPDATE horsies_graph_node_actions SET {set} WHERE node_row_id = $1");
        let written = rolled_back(client, &statement, &[&NODE])
            .await
            .unwrap_or_else(|error| panic!("{set}: {}", describe(&error)));
        assert_eq!(written, 1, "{set}");
    }
}

/// One entry of [`ENTRY_ROW_SQL`] in [`RUN`] with `id`, `seq` and its state
/// facts.
async fn insert_entry(
    client: &Client,
    entry: (Uuid, i32),
    state: &str,
    failed_attempts: i16,
    task_id: Option<Uuid>,
    last_error: Option<&str>,
) -> Result<u64, tokio_postgres::Error> {
    let (id, seq) = entry;
    client
        .execute(
            ENTRY_ROW_SQL,
            &[
                &id,
                &RUN,
                &seq,
                &state,
                &failed_attempts,
                &task_id,
                &last_error,
            ],
        )
        .await
}

/// One `(case, SET text, CHECK)` per illegal value of the valid `REGISTERED` entry.
const ENTRY_REFUSALS: [(&str, &str, &str); 23] = [
    (
        "place 0",
        "completion_seq = 0",
        "horsies_run_actions_seq_positive",
    ),
    (
        "an unknown kind",
        "entry_kind = 'LOCAL'",
        "horsies_run_actions_kind_known",
    ),
    (
        "an ATTACHED entry with no source run",
        "entry_kind = 'ATTACHED'",
        "horsies_run_actions_attached_by_kind",
    ),
    (
        "an OWN entry with a source run",
        "attached_from_run_id = run_id",
        "horsies_run_actions_attached_by_kind",
    ),
    // An unknown state also fails horsies_run_actions_task_by_state; the
    // server tests the CHECKs of a row in the order of their names.
    (
        "an unknown state",
        "state = 'WAITING'",
        "horsies_run_actions_state_known",
    ),
    (
        "21 failed attempts",
        "state = 'FAILED', failed_attempts = 21, last_error = '{}'",
        "horsies_run_actions_attempts_bounded",
    ),
    (
        "-1 failed attempts",
        "state = 'SKIPPED', failed_attempts = -1",
        "horsies_run_actions_attempts_bounded",
    ),
    (
        "a due time on a REGISTERED entry",
        "next_due_at = now()",
        "horsies_run_actions_due_by_state",
    ),
    (
        "a RETRY_WAIT entry with no due time",
        "state = 'RETRY_WAIT', task_id = gen_random_uuid(), failed_attempts = 1, last_error = '{}'",
        "horsies_run_actions_due_by_state",
    ),
    (
        "a task on a REGISTERED entry",
        "task_id = gen_random_uuid()",
        "horsies_run_actions_task_by_state",
    ),
    (
        "a failed attempt on a REGISTERED entry",
        "failed_attempts = 1, last_error = '{}'",
        "horsies_run_actions_task_by_state",
    ),
    (
        "a RUNNING entry with no task",
        "state = 'RUNNING'",
        "horsies_run_actions_task_by_state",
    ),
    (
        "a DONE entry with no task",
        "state = 'DONE'",
        "horsies_run_actions_task_by_state",
    ),
    (
        "a FAILED entry with no failed attempt",
        "state = 'FAILED'",
        "horsies_run_actions_failed_by_state",
    ),
    (
        "an error with no failed attempt",
        "last_error = '{}'",
        "horsies_run_actions_error_by_attempts",
    ),
    (
        "a failed attempt with no error",
        "state = 'FAILED', failed_attempts = 1",
        "horsies_run_actions_error_by_attempts",
    ),
    (
        "max_retries -1",
        "max_retries = -1",
        "horsies_run_actions_max_retries_bounded",
    ),
    (
        "max_retries 21",
        "max_retries = 21",
        "horsies_run_actions_max_retries_bounded",
    ),
    (
        "priority 0",
        "priority = 0",
        "horsies_run_actions_priority_range",
    ),
    (
        "priority 101",
        "priority = 101",
        "horsies_run_actions_priority_range",
    ),
    (
        "a queue of 53 bytes",
        "queue_name = repeat('q', 53)",
        "horsies_run_actions_queue_name_length",
    ),
    (
        "an empty output parameter",
        "output_parameter = ''",
        "horsies_run_actions_output_parameter_length",
    ),
    (
        "an input bound of 0",
        "input_bound = 0",
        "horsies_run_actions_input_bound_positive",
    ),
];

/// Each CHECK and unique key of the entry table refuses its illegal value;
/// each entry state is accepted with the facts that it needs.
#[tokio::test]
async fn each_entry_check_refuses_its_illegal_value() {
    let database = database_with_a_node().await;
    let session = database.session().await;
    let client = session.client();
    let written = insert_entry(client, (ENTRY, 1), "REGISTERED", 0, None, None)
        .await
        .unwrap_or_else(|error| panic!("a REGISTERED entry: {}", describe(&error)));
    assert_eq!(written, 1);
    for (case, set, constraint) in ENTRY_REFUSALS {
        let statement = format!("UPDATE horsies_run_actions SET {set} WHERE id = $1");
        let outcome = rolled_back(client, &statement, &[&ENTRY]).await;
        assert_refused(outcome, &SqlState::CHECK_VIOLATION, constraint, case);
    }
    assert_refused(
        rolled_back(
            client,
            "UPDATE horsies_run_actions SET output_parameter = repeat('é', 128) WHERE id = $1",
            &[&ENTRY],
        )
        .await,
        &SqlState::CHECK_VIOLATION,
        "horsies_run_actions_output_parameter_length",
        "an output parameter of 256 bytes",
    );
    assert_refused(
        insert_entry(client, (SECOND_ENTRY, 1), "REGISTERED", 0, None, None).await,
        &SqlState::UNIQUE_VIOLATION,
        "horsies_run_actions_seq_unique",
        "a second entry at place 1",
    );
    let written = insert_entry(
        client,
        (SECOND_ENTRY, 2),
        "RUNNING",
        0,
        Some(ACTION_TASK),
        None,
    )
    .await
    .unwrap_or_else(|error| panic!("a RUNNING entry: {}", describe(&error)));
    assert_eq!(written, 1);
    assert_refused(
        rolled_back(
            client,
            "UPDATE horsies_run_actions SET state = 'DONE', task_id = $2 WHERE id = $1",
            &[&ENTRY, &ACTION_TASK],
        )
        .await,
        &SqlState::UNIQUE_VIOLATION,
        "horsies_run_actions_task_idx",
        "a second entry of one action task",
    );
    let accepted = [
        "state = 'RUNNING', task_id = gen_random_uuid()",
        "state = 'RETRY_WAIT', task_id = gen_random_uuid(), failed_attempts = 1, last_error = '{}', \
         next_due_at = now()",
        "state = 'FAILED', failed_attempts = 20, last_error = '{}'",
        "state = 'DONE', task_id = gen_random_uuid()",
        "state = 'SKIPPED'",
        "state = 'NOT_RUN'",
        "entry_kind = 'ATTACHED', attached_from_run_id = gen_random_uuid()",
        "priority = 1, max_retries = 20, queue_name = repeat('q', 52), output_parameter = repeat('p', 255), \
         input_bound = 1",
    ];
    for set in accepted {
        let statement = format!("UPDATE horsies_run_actions SET {set} WHERE id = $1");
        let written = rolled_back(client, &statement, &[&ENTRY])
            .await
            .unwrap_or_else(|error| panic!("{set}: {}", describe(&error)));
        assert_eq!(written, 1, "{set}");
    }
}

const DECLARATION_CASES_SQL: &str = include_str!("cases/run_action_declarations_cases.sql");

#[tokio::test]
async fn run_action_declaration_cases_pass() {
    let database = BaselineDatabase::create(&[FIXTURES_SQL]).await;
    let session = database.session().await;
    session
        .run_script_rolled_back("run_action_declarations_cases.sql", DECLARATION_CASES_SQL)
        .await;
}

/// No column of the two new tables and no cancel-policy column of the runs
/// has a default: every insert names every value.
#[tokio::test]
async fn no_new_column_has_a_default() {
    let database = database_with_a_node().await;
    let session = database.session().await;
    let rows = session
        .client()
        .query(
            "SELECT c.relname::text || '.' || a.attname::text
             FROM pg_attrdef d
             JOIN pg_class c ON c.oid = d.adrelid
             JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
             WHERE c.relnamespace = current_schema()::regnamespace
               AND (
                   c.relname IN ('horsies_run_actions', 'horsies_graph_node_actions')
                   OR (c.relname = 'horsies_runs' AND a.attname IN ('cancel_task_policy', 'cancel_actions'))
               )
             ORDER BY 1",
            &[],
        )
        .await
        .unwrap_or_else(|error| panic!("read the column defaults: {}", describe(&error)));
    let defaults: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    assert_eq!(defaults, Vec::<String>::new());
}

/// One run-level event of [`RUN_EVENT_SQL`].
async fn insert_run_event(
    client: &Client,
    kind: &str,
    task_id: Option<Uuid>,
    blocked_reason: Option<&str>,
    operator_reason: Option<&str>,
    signal_dedup_key: Option<&str>,
) -> Result<u64, tokio_postgres::Error> {
    client
        .execute(
            RUN_EVENT_SQL,
            &[
                &kind,
                &task_id,
                &blocked_reason,
                &operator_reason,
                &signal_dedup_key,
            ],
        )
        .await
}

/// Each new arm of the event kind CHECK accepts its shape and refuses the
/// shape next to it: `BLOCK_RETRIED` carries a known blocked reason and no
/// operator reason; the two attached kinds carry nothing; `RUN_ENDED` may
/// carry an operator reason and nothing else; `ACTION_SKIPPED` carries an
/// operator reason, with or without a task.
#[tokio::test]
async fn each_new_event_arm_accepts_its_shape_and_refuses_its_neighbour() {
    let database = database_with_a_node().await;
    let session = database.session().await;
    let client = session.client();
    type EventCase<'a> = (
        &'a str,
        &'a str,
        Option<Uuid>,
        Option<&'a str>,
        Option<&'a str>,
    );
    let accepted: [EventCase<'_>; 7] = [
        (
            "a retried block",
            "BLOCK_RETRIED",
            None,
            Some("RECORD_UNREADABLE"),
            None,
        ),
        (
            "the attached actions start",
            "ATTACHED_ACTIONS_STARTED",
            None,
            None,
            None,
        ),
        (
            "the attached actions end",
            "ATTACHED_ACTIONS_ENDED",
            None,
            None,
            None,
        ),
        ("a run end with no reason", "RUN_ENDED", None, None, None),
        (
            "a run end with an operator reason",
            "RUN_ENDED",
            None,
            None,
            Some("stopped by the operator"),
        ),
        (
            "a skip of an action that never started",
            "ACTION_SKIPPED",
            None,
            None,
            Some("cancelled"),
        ),
        (
            "a skip of a started action",
            "ACTION_SKIPPED",
            Some(ACTION_TASK),
            None,
            Some("cancelled"),
        ),
    ];
    for (case, kind, task_id, blocked_reason, operator_reason) in accepted {
        let written =
            insert_run_event(client, kind, task_id, blocked_reason, operator_reason, None)
                .await
                .unwrap_or_else(|error| panic!("{case}: {}", describe(&error)));
        assert_eq!(written, 1, "{case}");
    }
    let refused: [EventCase<'_>; 8] = [
        (
            "a retried block with no reason",
            "BLOCK_RETRIED",
            None,
            None,
            None,
        ),
        (
            "a retried block with an unknown reason",
            "BLOCK_RETRIED",
            None,
            Some("NO_SUCH_REASON"),
            None,
        ),
        (
            "a retried block with an operator reason",
            "BLOCK_RETRIED",
            None,
            Some("RECORD_UNREADABLE"),
            Some("retried"),
        ),
        (
            "an attached start with an operator reason",
            "ATTACHED_ACTIONS_STARTED",
            None,
            None,
            Some("why"),
        ),
        (
            "an attached end with a blocked reason",
            "ATTACHED_ACTIONS_ENDED",
            None,
            Some("RECORD_UNREADABLE"),
            None,
        ),
        (
            "a run end with a blocked reason",
            "RUN_ENDED",
            None,
            Some("RECORD_UNREADABLE"),
            None,
        ),
        (
            "a run end with a task",
            "RUN_ENDED",
            Some(ACTION_TASK),
            None,
            None,
        ),
        (
            "a skip with no operator reason",
            "ACTION_SKIPPED",
            None,
            None,
            None,
        ),
    ];
    for (case, kind, task_id, blocked_reason, operator_reason) in refused {
        let outcome =
            insert_run_event(client, kind, task_id, blocked_reason, operator_reason, None).await;
        assert_refused(outcome, &SqlState::CHECK_VIOLATION, EVENT_KIND_SHAPE, case);
    }
}

/// The operator reason holds 1 to 1,024 bytes and the signal key 1 to 255
/// bytes, counted in bytes: an empty text and one byte more are refused.
#[tokio::test]
async fn the_reason_and_the_signal_key_are_bounded_in_bytes() {
    let database = database_with_a_node().await;
    let session = database.session().await;
    let client = session.client();
    let reason_at_bound = "é".repeat(512);
    let reason_over_bound = format!("{reason_at_bound}x");
    let key_at_bound = format!("{}x", "é".repeat(127));
    let key_over_bound = "é".repeat(128);
    assert_eq!(
        (
            reason_at_bound.len(),
            reason_over_bound.len(),
            key_at_bound.len(),
            key_over_bound.len()
        ),
        (1024, 1025, 255, 256)
    );
    let written = insert_run_event(
        client,
        "RUN_ENDED",
        None,
        None,
        Some(&reason_at_bound),
        None,
    )
    .await
    .unwrap_or_else(|error| panic!("a reason of 1,024 bytes: {}", describe(&error)));
    assert_eq!(written, 1);
    let written = insert_run_event(
        client,
        "SIGNAL_RECEIVED",
        None,
        None,
        None,
        Some(&key_at_bound),
    )
    .await
    .unwrap_or_else(|error| panic!("a signal key of 255 bytes: {}", describe(&error)));
    assert_eq!(written, 1);
    let refused: [(&str, Option<&str>, Option<&str>, &str); 4] = [
        (
            "RUN_ENDED",
            Some(&reason_over_bound),
            None,
            "a reason of 1,025 bytes",
        ),
        ("RUN_ENDED", Some(""), None, "an empty reason"),
        (
            "SIGNAL_RECEIVED",
            None,
            Some(&key_over_bound),
            "a signal key of 256 bytes",
        ),
        ("SIGNAL_RECEIVED", None, Some(""), "an empty signal key"),
    ];
    for (kind, operator_reason, signal_dedup_key, case) in refused {
        let outcome =
            insert_run_event(client, kind, None, None, operator_reason, signal_dedup_key).await;
        assert_refused(outcome, &SqlState::CHECK_VIOLATION, EVENT_KIND_SHAPE, case);
    }
}

/// The text of migration 1039.
fn run_action_records_text() -> &'static str {
    migration_sql_file_texts()
        .into_iter()
        .find(|(version, _, _)| *version == RUN_ACTION_RECORDS_MIGRATION_VERSION)
        .map(|(_, _, text)| text)
        .expect("migration 1039 is a file of the chain")
}

/// Runs `text` on `database` as one simple-query message.
///
/// # Panics
///
/// When a statement fails, with `name` and the server error.
async fn apply(database: &TestDatabase, name: &str, text: &str) {
    database
        .client()
        .batch_execute(text)
        .await
        .unwrap_or_else(|error| panic!("{name}: {}", describe(&error)));
}

/// The cancel policy of each run on `client`, by name.
async fn policy_by_name(client: &Client) -> Vec<String> {
    client
        .query(POLICY_BY_NAME_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the cancel policy: {}", describe(&error)))
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The migration writes `(PENDING_OR_CLAIMED_ONLY,
/// SKIP_IF_NOT_COMPLETE_ACTIONS)` on each run that is `CANCELLED` when it
/// runs, and nothing on a run of another state.
#[tokio::test]
async fn the_migration_writes_the_cancel_policy_on_each_cancelled_run() {
    let database = TestDatabase::create_empty().await;
    apply(
        &database,
        "the chain before migration 1039",
        &chain_sql_before(RUN_ACTION_RECORDS_MIGRATION_VERSION),
    )
    .await;
    apply(
        &database,
        "the runs before migration 1039",
        RUNS_BEFORE_THE_POLICY_SQL,
    )
    .await;
    apply(&database, "migration 1039", run_action_records_text()).await;
    assert_eq!(
        policy_by_name(database.client()).await,
        [
            "fill.1.cancelled CANCELLED PENDING_OR_CLAIMED_ONLY SKIP_IF_NOT_COMPLETE_ACTIONS",
            "fill.2.cancelled.child CANCELLED PENDING_OR_CLAIMED_ONLY SKIP_IF_NOT_COMPLETE_ACTIONS",
            "fill.3.active ACTIVE - -",
            "fill.4.paused PAUSED - -",
            "fill.5.completed COMPLETED - -",
            "fill.6.failed FAILED - -",
            "fill.7.expired EXPIRED - -",
            "fill.8.blocked BLOCKED - -",
            "fill.9.actions RUNNING_IF_NOT_COMPLETE_ACTIONS - -",
        ]
    );
}

/// One root run of [`POLICY_RUN_SQL`].
async fn insert_policy_run(
    client: &Client,
    status: &str,
    intended_end: Option<&str>,
    policy: (Option<&str>, Option<&str>),
) -> Result<u64, tokio_postgres::Error> {
    let (task_policy, actions_policy) = policy;
    client
        .execute(
            POLICY_RUN_SQL,
            &[&status, &intended_end, &task_policy, &actions_policy],
        )
        .await
}

/// The cancel policy that a user cancel writes.
const USER_CANCEL: (Option<&str>, Option<&str>) = (
    Some("PENDING_OR_CLAIMED_ONLY"),
    Some("SKIP_IF_NOT_COMPLETE_ACTIONS"),
);
/// A cancel policy that runs the actions.
const RUNS_ACTIONS: (Option<&str>, Option<&str>) =
    (Some("INCLUDE_RUNNING"), Some("RUN_IF_NOT_COMPLETE_ACTIONS"));
/// No cancel policy.
const NO_POLICY: (Option<&str>, Option<&str>) = (None, None);

/// The cancel policy is set exactly on a run whose status or intended end is
/// `CANCELLED`, and each column holds a known value.
#[tokio::test]
async fn the_cancel_policy_is_set_exactly_on_a_run_that_a_cancel_ended() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    type PolicyCase<'a> = (
        &'a str,
        &'a str,
        Option<&'a str>,
        (Option<&'a str>, Option<&'a str>),
    );
    // A refused case names the CHECK that refuses it.
    type RefusedPolicyCase<'a> = (
        &'a str,
        &'a str,
        Option<&'a str>,
        (Option<&'a str>, Option<&'a str>),
        &'a str,
    );
    let accepted: [PolicyCase<'_>; 6] = [
        ("an ACTIVE run with no policy", "ACTIVE", None, NO_POLICY),
        ("a user cancel", "CANCELLED", None, USER_CANCEL),
        (
            "a cancel that ran the actions",
            "CANCELLED",
            None,
            RUNS_ACTIONS,
        ),
        (
            "a cancel while the actions run",
            "RUNNING_IF_NOT_COMPLETE_ACTIONS",
            Some("CANCELLED"),
            RUNS_ACTIONS,
        ),
        (
            "a cancel blocked on a failed action",
            "BLOCKED",
            Some("CANCELLED"),
            (
                Some("PENDING_OR_CLAIMED_ONLY"),
                Some("RUN_IF_NOT_COMPLETE_ACTIONS"),
            ),
        ),
        (
            "a failure while the actions run, with no policy",
            "RUNNING_IF_NOT_COMPLETE_ACTIONS",
            Some("FAILED"),
            NO_POLICY,
        ),
    ];
    for (case, status, intended_end, policy) in accepted {
        let written = insert_policy_run(client, status, intended_end, policy)
            .await
            .unwrap_or_else(|error| panic!("{case}: {}", describe(&error)));
        assert_eq!(written, 1, "{case}");
    }
    let refused: [RefusedPolicyCase<'_>; 8] = [
        (
            "a policy on an ACTIVE run",
            "ACTIVE",
            None,
            USER_CANCEL,
            POLICY_BY_STATE,
        ),
        (
            "a task policy alone on an ACTIVE run",
            "ACTIVE",
            None,
            (Some("INCLUDE_RUNNING"), None),
            POLICY_BY_STATE,
        ),
        (
            "a policy on a COMPLETED run",
            "COMPLETED",
            None,
            USER_CANCEL,
            POLICY_BY_STATE,
        ),
        (
            "a policy on a failure while the actions run",
            "RUNNING_IF_NOT_COMPLETE_ACTIONS",
            Some("FAILED"),
            RUNS_ACTIONS,
            POLICY_BY_STATE,
        ),
        (
            "a CANCELLED run with no policy",
            "CANCELLED",
            None,
            NO_POLICY,
            POLICY_BY_STATE,
        ),
        (
            "a CANCELLED run with no task policy",
            "CANCELLED",
            None,
            (None, Some("SKIP_IF_NOT_COMPLETE_ACTIONS")),
            POLICY_BY_STATE,
        ),
        (
            "an unknown task policy",
            "CANCELLED",
            None,
            (Some("ALL"), Some("SKIP_IF_NOT_COMPLETE_ACTIONS")),
            "horsies_runs_cancel_task_policy_known",
        ),
        (
            "an unknown actions policy",
            "CANCELLED",
            None,
            (Some("INCLUDE_RUNNING"), Some("NEVER")),
            "horsies_runs_cancel_actions_known",
        ),
    ];
    for (case, status, intended_end, policy, constraint) in refused {
        let outcome = insert_policy_run(client, status, intended_end, policy).await;
        assert_refused(outcome, &SqlState::CHECK_VIOLATION, constraint, case);
    }
}

/// A run whose intended end is `CANCELLED` runs its actions: a skip of the
/// actions is refused on insert and on update, while the actions run and in
/// a block on a failed action. A run that a cancel already ended may hold
/// either actions policy.
#[tokio::test]
async fn a_run_whose_intended_end_is_cancelled_refuses_a_skip_of_its_actions() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();
    for status in ["RUNNING_IF_NOT_COMPLETE_ACTIONS", "BLOCKED"] {
        let outcome = insert_policy_run(client, status, Some("CANCELLED"), USER_CANCEL).await;
        assert_refused(
            outcome,
            &SqlState::CHECK_VIOLATION,
            ACTIONS_BY_INTENDED_END,
            &format!("a skip of the actions on a {status} run"),
        );
    }
    let written = insert_policy_run(
        client,
        "RUNNING_IF_NOT_COMPLETE_ACTIONS",
        Some("CANCELLED"),
        RUNS_ACTIONS,
    )
    .await
    .unwrap_or_else(|error| panic!("a cancel while the actions run: {}", describe(&error)));
    assert_eq!(written, 1);
    let outcome = client
        .execute(
            "UPDATE horsies_runs SET cancel_actions = 'SKIP_IF_NOT_COMPLETE_ACTIONS' \
             WHERE intended_end = 'CANCELLED'",
            &[],
        )
        .await;
    assert_refused(
        outcome,
        &SqlState::CHECK_VIOLATION,
        ACTIONS_BY_INTENDED_END,
        "a later skip of the actions",
    );
    let written = client
        .execute(
            "UPDATE horsies_runs SET status = 'CANCELLED', intended_end = NULL, completed_at = now(), \
             cancel_actions = 'SKIP_IF_NOT_COMPLETE_ACTIONS' WHERE intended_end = 'CANCELLED'",
            &[],
        )
        .await
        .unwrap_or_else(|error| panic!("the end write of the cancel: {}", describe(&error)));
    assert_eq!(written, 1);
}

/// A user cancel writes `(PENDING_OR_CLAIMED_ONLY,
/// SKIP_IF_NOT_COMPLETE_ACTIONS)` on each run of its tree, a paused child
/// and the child of that child included, and nothing on a child that ended
/// before it.
#[tokio::test]
async fn a_user_cancel_writes_the_cancel_policy_on_every_run_of_its_tree() {
    let database = BaselineDatabase::create(&[CANCEL_TREE_SQL]).await;
    let session = database.session().await;
    let client = session.client();
    let row = client
        .query_one(CANCEL_ROOT_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("cancel the root: {}", describe(&error)));
    assert_eq!(
        (row.get::<_, String>(0), row.get::<_, i32>(1)),
        ("CANCELLED".to_owned(), 3)
    );
    let (_sent, _overflow) = session.drain_owed_notices().await;
    assert_eq!(
        policy_by_name(client).await,
        [
            "tree.1.root CANCELLED PENDING_OR_CLAIMED_ONLY SKIP_IF_NOT_COMPLETE_ACTIONS",
            "tree.2.child CANCELLED PENDING_OR_CLAIMED_ONLY SKIP_IF_NOT_COMPLETE_ACTIONS",
            "tree.3.grandchild CANCELLED PENDING_OR_CLAIMED_ONLY SKIP_IF_NOT_COMPLETE_ACTIONS",
            "tree.4.completed.child COMPLETED - -",
        ]
    );
}
