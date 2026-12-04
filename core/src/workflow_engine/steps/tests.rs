//! Tests of the workflow step calls.
//!
//! - The decoders read rows of the shape each function returns. These tests
//!   build the rows with literal `SELECT`s, so they need a database but not
//!   the step functions.
//! - The operation tests call the step functions of `0005_workflow_functions.sql`
//!   through the public lifecycle functions.
//! - The time budget of a drive of deferred child starts (pure): the room
//!   of a drive and its next unit, and the fence that admits that unit.

use std::convert::Infallible;

use tokio_postgres::Row;
use uuid::Uuid;

use super::*;
use crate::core::workflow::handle_types::WorkflowHandleErrorCode;
use crate::test_support::sql::{self, TestPool};
use crate::workflow_engine::lifecycle::{cancel_workflow, pause_workflow};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

async fn test_broker() -> PostgresBroker {
    PostgresBroker::from_test_url(
        crate::test_support::migrated_pool().await.url(),
        crate::ClientFamily::Rust,
    )
}

/// The rows of a literal statement, read through the main core pool.
async fn rows_of(broker: &PostgresBroker, statement: &BoundStatement<'_>) -> Vec<Row> {
    broker
        .query_main(statement)
        .await
        .expect("literal statement runs")
}

async fn seed_workflow(pool: &TestPool, id: Uuid, status: &str, parent: Option<Uuid>) {
    sql::query(
        "INSERT INTO horsies_runs (
             id, name, status, on_error, definition_key, depth,
             root_run_id, parent_run_id, parent_node_index,
             sent_at, created_at, started_at, updated_at, form, build_stage, cancel_task_policy, cancel_actions
         ) VALUES ($1, 'workflow_steps', $2, 'fail', $3, $4, $5, $6, $7,
                   NOW(), NOW(), NOW(), NOW(), 'GRAPH', 'BUILT',
                   CASE WHEN $2 = 'CANCELLED' THEN 'PENDING_OR_CLAIMED_ONLY' END,
                   CASE WHEN $2 = 'CANCELLED' THEN 'SKIP_IF_NOT_COMPLETE_ACTIONS' END)",
    )
    .bind(id)
    .bind(status)
    .bind(format!("test.workflow-steps.{id}"))
    .bind(if parent.is_some() { 1_i32 } else { 0_i32 })
    .bind(parent.unwrap_or(id))
    .bind(parent)
    .bind(parent.map(|_| 0_i32))
    .execute(pool)
    .await
    .expect("seed workflow");
}

/// A CLAIMED task behind an ENQUEUED node at index 0 of `workflow_id`.
async fn seed_claimed_node(pool: &TestPool, workflow_id: Uuid, task_id: Uuid) {
    sql::query(
        "INSERT INTO horsies_tasks (
             id, task_name, queue_name, priority, input, status, sent_at, enqueued_at,
             claimed_at, claimed_by_worker_id, max_retries, retry_count, task_origin,
             command_fingerprint_version, command_fingerprint, retention_class_key,
             retain_rerun_input, created_at, updated_at, execution, claim_expires_at
         ) VALUES (
             $1, 'workflow_steps_task', 'default', 100, 'null', 'CLAIMED', NOW(), NOW(),
             NOW(), 'steps-worker', 0, 0, 'GRAPH_NODE', NULL, NULL, 'forever', FALSE, NOW(), NOW(),
             'ISOLATED', NOW() + interval '1 hour'
         )",
    )
    .bind(task_id)
    .execute(pool)
    .await
    .expect("seed claimed task");
    sql::query(
        "INSERT INTO horsies_graph_nodes (
             downstream_child_graph, id, run_id, node_index, node_id, task_name, input,
             queue_name, priority, dependencies, allow_failed_dependencies, join_type, status,
             node_kind, task_id, created_at, max_retries, execution, retention_class_key
         ) VALUES (
             'NONE', $1, $2, 0, 'root', 'workflow_steps_task', '{}', 'default', 100, '{}',
             'NONE', 'all', 'ENQUEUED', 'TASK', $3, NOW(), 0, 'ISOLATED', 'forever'
         )",
    )
    .bind(Uuid::new_v4())
    .bind(workflow_id)
    .bind(task_id)
    .execute(pool)
    .await
    .expect("seed enqueued node");
}

/// A RUNNING sub-workflow node at index 0 of `workflow_id` whose child is `child_id`: the parent node that
/// `seed_workflow` names for a child.
async fn seed_running_subworkflow_node(pool: &TestPool, workflow_id: Uuid, child_id: Uuid) {
    sql::query(
        "INSERT INTO horsies_graph_nodes (
             downstream_child_graph, id, run_id, node_index, node_id, task_name, input,
             queue_name, priority, dependencies, allow_failed_dependencies, join_type, status,
             node_kind, child_input_given, child_run_id, created_at
         ) VALUES (
             'NONE', $1, $2, 0, 'child', '__sub_workflow:workflow_steps_child', '{}', 'default',
             100, '{}', 'NONE', 'all', 'RUNNING', 'CHILD_GRAPH', 'NOT_GIVEN', $3, NOW()
         )",
    )
    .bind(Uuid::new_v4())
    .bind(workflow_id)
    .bind(child_id)
    .execute(pool)
    .await
    .expect("seed running sub-workflow node");
}

async fn workflow_status(pool: &TestPool, id: Uuid) -> String {
    sql::query_scalar("SELECT status FROM horsies_runs WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("workflow status")
}

/// Status and task id of the node at index 0.
async fn root_node(pool: &TestPool, workflow_id: Uuid) -> (String, Option<Uuid>) {
    sql::query_as(
        "SELECT status, task_id FROM horsies_graph_nodes
         WHERE run_id = $1 AND node_index = 0",
    )
    .bind(workflow_id)
    .fetch_one(pool)
    .await
    .expect("root node")
}

// ---------------------------------------------------------------------------
// Decoders
// ---------------------------------------------------------------------------

static PAUSE_ROW: TypedStatement = TypedStatement::new(
    "test_pause_row",
    "SELECT $1::text AS outcome,
            CASE WHEN $2 THEN ARRAY[$3::uuid] END AS paused_workflow_ids,
            CASE WHEN $2 THEN ARRAY[]::uuid[] END AS abandoned_task_ids",
    &[
        ParameterType::Text,
        ParameterType::Bool,
        ParameterType::Uuid,
    ],
);

static CANCEL_ROW: TypedStatement = TypedStatement::new(
    "test_cancel_row",
    "SELECT $1::text AS outcome,
            CASE WHEN $2 THEN ARRAY[$3::uuid] END AS cancelled_workflow_ids,
            CASE WHEN $2 THEN ARRAY[$3::uuid] END AS cancelled_task_ids",
    &[
        ParameterType::Text,
        ParameterType::Bool,
        ParameterType::Uuid,
    ],
);

async fn pause_row(broker: &PostgresBroker, outcome: &str, with_lists: bool, id: Uuid) -> Vec<Row> {
    let outcome = outcome.to_owned();
    rows_of(
        broker,
        &PAUSE_ROW
            .bind()
            .value(&outcome)
            .value(&with_lists)
            .value(&id)
            .finish(),
    )
    .await
}

async fn cancel_row(
    broker: &PostgresBroker,
    outcome: &str,
    with_lists: bool,
    id: Uuid,
) -> Vec<Row> {
    let outcome = outcome.to_owned();
    rows_of(
        broker,
        &CANCEL_ROW
            .bind()
            .value(&outcome)
            .value(&with_lists)
            .value(&id)
            .finish(),
    )
    .await
}

#[tokio::test]
async fn each_pause_outcome_reads_into_its_variant() {
    let broker = test_broker().await;
    let id = Uuid::new_v4();

    assert_eq!(
        pause_outcome(pause_row(&broker, "PAUSED", true, id).await).expect("paused"),
        PauseOutcome::Paused {
            paused_workflow_ids: vec![id],
            abandoned_task_ids: Vec::new(),
        }
    );
    assert_eq!(
        pause_outcome(pause_row(&broker, "NOT_RUNNING", false, id).await).expect("not running"),
        PauseOutcome::NotRunning
    );
    assert_eq!(
        pause_outcome(pause_row(&broker, "NOT_FOUND", false, id).await).expect("not found"),
        PauseOutcome::NotFound
    );
}

#[tokio::test]
async fn a_pause_row_outside_the_contract_is_refused() {
    let broker = test_broker().await;
    let id = Uuid::new_v4();

    let unknown = pause_outcome(pause_row(&broker, "SUSPENDED", false, id).await)
        .expect_err("unknown outcome");
    assert!(
        matches!(
            &unknown,
            StepContractError::UnknownOutcome { function: "horsies_run_pause", outcome }
                if outcome == "SUSPENDED"
        ),
        "{unknown:?}"
    );
    let without_lists = pause_outcome(pause_row(&broker, "PAUSED", false, id).await)
        .expect_err("PAUSED without its id lists");
    assert!(
        matches!(
            without_lists,
            StepContractError::Row(RowDecodeError::Column { .. })
        ),
        "{without_lists:?}"
    );
    let no_row = pause_outcome(Vec::new()).expect_err("no row");
    assert!(
        matches!(no_row, StepContractError::Row(RowDecodeError::NoRow { .. })),
        "{no_row:?}"
    );
}

#[tokio::test]
async fn each_cancel_outcome_reads_into_its_variant() {
    let broker = test_broker().await;
    let id = Uuid::new_v4();

    assert_eq!(
        cancel_outcome(cancel_row(&broker, "CANCELLED", true, id).await).expect("cancelled"),
        CancelOutcome::Cancelled {
            cancelled_workflow_ids: vec![id],
            cancelled_task_ids: vec![id],
        }
    );
    assert_eq!(
        cancel_outcome(cancel_row(&broker, "NOT_CANCELLABLE", false, id).await)
            .expect("not cancellable"),
        CancelOutcome::NotCancellable
    );
    assert_eq!(
        cancel_outcome(cancel_row(&broker, "NOT_FOUND", false, id).await).expect("not found"),
        CancelOutcome::NotFound
    );
    let unknown = cancel_outcome(cancel_row(&broker, "CANCELLING", false, id).await)
        .expect_err("unknown outcome");
    assert!(
        matches!(unknown, StepContractError::UnknownOutcome { .. }),
        "{unknown:?}"
    );
}

/// A step row outside its function's contract has no handle catalog entry:
/// the handle operation panics with the cause, where Python raises
/// `OutcomeDecodeError`.
#[test]
#[should_panic(expected = "returned the outcome \"SUSPENDED\", which is outside its contract")]
fn a_step_contract_error_has_no_handle_catalog_entry_and_panics() {
    let _error = crate::workflow_engine::lifecycle::workflow_handle_error(
        &crate::core::workflow::handle_types::HandleOperation::Pause,
        WorkflowError::StepContract(StepContractError::UnknownOutcome {
            function: "horsies_run_pause",
            outcome: "SUSPENDED".to_owned(),
        }),
        Uuid::new_v4(),
    );
}

// ---------------------------------------------------------------------------
// Pause and cancel through the step functions
// ---------------------------------------------------------------------------

/// Pause moves the RUNNING root and its RUNNING child to PAUSED, leaves a
/// COMPLETED child alone, abandons the CLAIMED task behind the child's
/// ENQUEUED node and puts that node back to READY with no task.
#[tokio::test]
async fn pause_pauses_the_running_tree_and_abandons_its_claimed_tasks() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let root = Uuid::new_v4();
    let running_child = Uuid::new_v4();
    let completed_child = Uuid::new_v4();
    let claimed_task = Uuid::new_v4();
    seed_workflow(&pool, root, "ACTIVE", None).await;
    seed_workflow(&pool, running_child, "ACTIVE", Some(root)).await;
    seed_workflow(&pool, completed_child, "COMPLETED", Some(root)).await;
    seed_claimed_node(&pool, running_child, claimed_task).await;

    assert!(pause_workflow(&broker, root).await.expect("pause"));

    assert_eq!(workflow_status(&pool, root).await, "PAUSED");
    assert_eq!(workflow_status(&pool, running_child).await, "PAUSED");
    assert_eq!(workflow_status(&pool, completed_child).await, "COMPLETED");
    assert_eq!(
        root_node(&pool, running_child).await,
        ("READY".to_owned(), None)
    );
    let archived: String = sql::query_scalar(
        "SELECT terminalization_kind FROM horsies_task_history WHERE task_id = $1",
    )
    .bind(claimed_task)
    .fetch_one(&pool)
    .await
    .expect("abandoned task in history");
    assert_eq!(archived, "PAUSE_ABANDON_SWEEP");
}

/// A workflow that is not RUNNING is not paused (`false`, nothing written);
/// an id with no workflow is `WORKFLOW_NOT_FOUND`.
#[tokio::test]
async fn pause_answers_not_running_and_missing_workflows() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let paused = Uuid::new_v4();
    seed_workflow(&pool, paused, "PAUSED", None).await;

    assert!(!pause_workflow(&broker, paused)
        .await
        .expect("pause of PAUSED"));
    assert_eq!(workflow_status(&pool, paused).await, "PAUSED");

    let missing = Uuid::new_v4();
    let error = pause_workflow(&broker, missing)
        .await
        .expect_err("pause of a missing workflow");
    assert_eq!(error.code(), WorkflowHandleErrorCode::WorkflowNotFound);
    assert_eq!(error.workflow_id(), missing);
}

/// Cancel moves the root and its PAUSED child to CANCELLED, moves the CLAIMED
/// task behind the child's ENQUEUED node to history, and skips that node.
#[tokio::test]
async fn cancel_cancels_the_tree_and_the_tasks_behind_its_enqueued_nodes() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let root = Uuid::new_v4();
    let paused_child = Uuid::new_v4();
    let claimed_task = Uuid::new_v4();
    seed_workflow(&pool, root, "ACTIVE", None).await;
    seed_workflow(&pool, paused_child, "PAUSED", Some(root)).await;
    seed_claimed_node(&pool, paused_child, claimed_task).await;

    assert!(cancel_workflow(&broker, root).await.expect("cancel"));

    assert_eq!(workflow_status(&pool, root).await, "CANCELLED");
    assert_eq!(workflow_status(&pool, paused_child).await, "CANCELLED");
    assert_eq!(root_node(&pool, paused_child).await.0, "SKIPPED".to_owned());
    let archived: String =
        sql::query_scalar("SELECT status FROM horsies_task_history WHERE task_id = $1")
            .bind(claimed_task)
            .fetch_one(&pool)
            .await
            .expect("cancelled task in history");
    assert_eq!(archived, "CANCELLED");
}

/// A terminal workflow is not cancelled again (`false`, nothing written); an
/// id with no workflow is `WORKFLOW_NOT_FOUND`.
#[tokio::test]
async fn cancel_answers_terminal_and_missing_workflows() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let completed = Uuid::new_v4();
    let cancelled = Uuid::new_v4();
    seed_workflow(&pool, completed, "COMPLETED", None).await;
    seed_workflow(&pool, cancelled, "CANCELLED", None).await;

    assert!(!cancel_workflow(&broker, completed)
        .await
        .expect("cancel of COMPLETED"));
    assert!(!cancel_workflow(&broker, cancelled)
        .await
        .expect("cancel of CANCELLED"));
    assert_eq!(workflow_status(&pool, completed).await, "COMPLETED");

    let missing = Uuid::new_v4();
    let error = cancel_workflow(&broker, missing)
        .await
        .expect_err("cancel of a missing workflow");
    assert_eq!(error.code(), WorkflowHandleErrorCode::WorkflowNotFound);
}

// ---------------------------------------------------------------------------
// Step rows
// ---------------------------------------------------------------------------

/// A step whose `OUTCOME` row comes last, after a `SOURCE` row and the
/// `CHILD_START` row of its node, as `horsies_run_node_finish` returns
/// them. `$3` is the params choice of the `CHILD_START` row; `$4` is the node
/// that the `SOURCE` row names; `$5` is the parent workflow name of the
/// `CHILD_START` row.
static STEP_ROWS_WITH_CHILD_START: TypedStatement = TypedStatement::new(
    "test_step_rows_with_child_start",
    r#"SELECT * FROM (VALUES
         ('SOURCE'::text, NULL::text, $1::uuid, NULL::text, NULL::uuid, NULL::text, $4::integer,
          NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, NULL::integer,
          2::integer, 'source'::text, 'COMPLETED'::text, 'source_task'::text, NULL::text,
          '{"__h_task_result__":true,"ok":7,"err":null}'::text),
         ('CHILD_START', NULL, $1, $5::text, NULL, NULL, 3,
          '{"base": 1}', '{"value": 2}', 'child', 'tests.child.v1', $3::text, 4,
          NULL, NULL, NULL, NULL, NULL, NULL),
         ('OUTCOME', 'APPLIED', $1, NULL, $2::uuid, NULL, NULL,
          NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
     ) AS r(row_kind, disposition, workflow_id, workflow_name, advance_child_workflow_id, detail,
            task_index, node_input, args_from, sub_workflow_name, sub_definition_key,
            sub_workflow_params, parent_depth, source_task_index, source_node_id, source_status,
            source_task_name, source_definition_key, source_result)"#,
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Text,
        ParameterType::Int4,
        ParameterType::Text,
    ],
);

/// The parent workflow name of the `CHILD_START` row of
/// [`STEP_ROWS_WITH_CHILD_START`].
const PARENT_NAME: &str = "parent_workflow";

async fn step_rows_with_child_start(
    broker: &PostgresBroker,
    workflow_id: Uuid,
    ended_child: Uuid,
    params: &str,
    source_node: i32,
    workflow_name: Option<&str>,
) -> Vec<Row> {
    let params = params.to_owned();
    let workflow_name = workflow_name.map(str::to_owned);
    rows_of(
        broker,
        &STEP_ROWS_WITH_CHILD_START
            .bind()
            .value(&workflow_id)
            .value(&ended_child)
            .value(&params)
            .value(&source_node)
            .value(&workflow_name)
            .finish(),
    )
    .await
}

/// Two `OUTCOME` rows.
static STEP_ROWS_TWO_OUTCOMES: TypedStatement = TypedStatement::new(
    "test_step_rows_two_outcomes",
    "SELECT * FROM (VALUES
         ('OUTCOME'::text, 'APPLIED'::text, NULL::uuid, NULL::uuid, NULL::text, NULL::integer),
         ('OUTCOME', 'ALREADY_APPLIED', NULL, NULL, NULL, NULL)
     ) AS r(row_kind, disposition, workflow_id, advance_child_workflow_id, detail, task_index)",
    &[],
);

/// One row of the given kind and disposition, with a detail.
static STEP_ROW_OF_KIND: TypedStatement = TypedStatement::new(
    "test_step_row_of_kind",
    "SELECT $1::text AS row_kind, $2::text AS disposition, NULL::uuid AS workflow_id,
            NULL::uuid AS advance_child_workflow_id, 'observed'::text AS detail,
            NULL::integer AS task_index",
    &[ParameterType::Text, ParameterType::Text],
);

async fn step_row_of_kind(broker: &PostgresBroker, row_kind: &str, disposition: &str) -> Vec<Row> {
    let row_kind = row_kind.to_owned();
    let disposition = disposition.to_owned();
    rows_of(
        broker,
        &STEP_ROW_OF_KIND
            .bind()
            .value(&row_kind)
            .value(&disposition)
            .finish(),
    )
    .await
}

#[tokio::test]
async fn step_rows_read_the_outcome_and_the_owed_child_starts_in_any_order() {
    let broker = test_broker().await;
    let workflow_id = Uuid::new_v4();
    let ended_child = Uuid::new_v4();
    let rows = step_rows_with_child_start(
        &broker,
        workflow_id,
        ended_child,
        "GIVEN",
        3,
        Some(PARENT_NAME),
    )
    .await;

    let step =
        step_rows::<NodeFinishDisposition>(&rows, &STEP_ROWS_WITH_CHILD_START).expect("step rows");
    assert_eq!(
        step,
        StepRows {
            outcome: StepOutcome {
                disposition: NodeFinishDisposition::Applied,
                parent_advance: ParentAdvance::Owed {
                    child_workflow_id: ended_child,
                },
                detail: None,
            },
            owed_child_starts: vec![OwedChildStart {
                workflow_id,
                workflow_name: PARENT_NAME.to_owned(),
                task_index: 3,
                node_input: r#"{"base": 1}"#.to_owned(),
                args_from: Some(r#"{"value": 2}"#.to_owned()),
                sub_workflow_name: Some("child".to_owned()),
                sub_definition_key: Some("tests.child.v1".to_owned()),
                sub_workflow_params: SubWorkflowParameters::Given,
                parent_depth: 4,
                sources: vec![ChildStartSource {
                    task_index: 2,
                    node_id: Some("source".to_owned()),
                    status: "COMPLETED".to_owned(),
                    task_name: "source_task".to_owned(),
                    definition_key: None,
                    result: Some(r#"{"__h_task_result__":true,"ok":7,"err":null}"#.to_owned()),
                }],
            }],
        }
    );
}

/// A `SOURCE` row whose node has no `CHILD_START` row, a params choice
/// outside `GIVEN` and `NOT_GIVEN`, and a `CHILD_START` row with no parent
/// workflow name break the contract.
#[tokio::test]
async fn child_start_rows_outside_the_contract_are_refused() {
    let broker = test_broker().await;
    let workflow_id = Uuid::new_v4();

    let orphan_source = step_rows_with_child_start(
        &broker,
        workflow_id,
        workflow_id,
        "GIVEN",
        9,
        Some(PARENT_NAME),
    )
    .await;
    let refused = step_rows::<NodeFinishDisposition>(&orphan_source, &STEP_ROWS_WITH_CHILD_START);
    assert!(
        matches!(
            refused,
            Err(StepContractError::Row(RowDecodeError::Shape { .. }))
        ),
        "{refused:?}"
    );

    let unknown_params = step_rows_with_child_start(
        &broker,
        workflow_id,
        workflow_id,
        "SOME",
        3,
        Some(PARENT_NAME),
    )
    .await;
    let refused = step_rows::<NodeFinishDisposition>(&unknown_params, &STEP_ROWS_WITH_CHILD_START);
    assert!(
        matches!(
            refused,
            Err(StepContractError::Row(RowDecodeError::Shape { .. }))
        ),
        "{refused:?}"
    );

    let no_parent_name =
        step_rows_with_child_start(&broker, workflow_id, workflow_id, "GIVEN", 3, None).await;
    let refused = step_rows::<NodeFinishDisposition>(&no_parent_name, &STEP_ROWS_WITH_CHILD_START);
    assert!(
        matches!(
            refused,
            Err(StepContractError::Row(RowDecodeError::Column {
                column: "workflow_name",
                ..
            }))
        ),
        "{refused:?}"
    );
}

#[tokio::test]
async fn an_outcome_row_alone_owes_no_child_start_and_keeps_its_detail() {
    let broker = test_broker().await;
    let rows = step_row_of_kind(&broker, "OUTCOME", "NOT_PAUSED").await;

    let step = step_rows::<ChildFinishDisposition>(&rows, &STEP_ROW_OF_KIND);
    assert!(
        matches!(step, Err(StepContractError::UnknownOutcome { .. })),
        "NOT_PAUSED is not a child-finish disposition: {step:?}"
    );
    let rows = step_row_of_kind(&broker, "OUTCOME", "CHILD_NOT_TERMINAL").await;
    let step = step_rows::<ChildFinishDisposition>(&rows, &STEP_ROW_OF_KIND).expect("step rows");
    assert_eq!(
        step.outcome,
        StepOutcome {
            disposition: ChildFinishDisposition::ChildNotTerminal,
            parent_advance: ParentAdvance::NotOwed,
            detail: Some("observed".to_owned()),
        }
    );
    assert!(step.owed_child_starts.is_empty());
}

#[tokio::test]
async fn step_rows_outside_the_contract_are_refused() {
    let broker = test_broker().await;

    let two = rows_of(&broker, &STEP_ROWS_TWO_OUTCOMES.bind().finish()).await;
    assert!(matches!(
        step_rows::<NodeFinishDisposition>(&two, &STEP_ROWS_TWO_OUTCOMES),
        Err(StepContractError::OutcomeRows { count: 2, .. })
    ));
    assert!(matches!(
        step_rows::<NodeFinishDisposition>(&[], &NODE_FINISH),
        Err(StepContractError::OutcomeRows { count: 0, .. })
    ));
    let unknown_kind = step_row_of_kind(&broker, "NOTE", "APPLIED").await;
    assert!(matches!(
        step_rows::<NodeFinishDisposition>(&unknown_kind, &STEP_ROW_OF_KIND),
        Err(StepContractError::UnknownRowKind { .. })
    ));
}

#[test]
fn every_node_finish_disposition_text_reads_and_others_do_not() {
    let cases = [
        ("APPLIED", NodeFinishDisposition::Applied),
        (
            "APPLIED_WORKFLOW_ENDED",
            NodeFinishDisposition::AppliedWorkflowEnded,
        ),
        ("ALREADY_APPLIED", NodeFinishDisposition::AlreadyApplied),
        ("PENDING_ABSENT", NodeFinishDisposition::PendingAbsent),
        (
            "SOURCE_ABSENT",
            NodeFinishDisposition::Retained(SourceFailure::Absent),
        ),
        (
            "SOURCE_STATE_CONFLICT",
            NodeFinishDisposition::Retained(SourceFailure::StateConflict),
        ),
        (
            "SOURCE_VERSION_CONFLICT",
            NodeFinishDisposition::Retained(SourceFailure::VersionConflict),
        ),
        (
            "SOURCE_DIGEST_MISMATCH",
            NodeFinishDisposition::Retained(SourceFailure::DigestMismatch),
        ),
    ];
    for (text, disposition) in cases {
        assert_eq!(NodeFinishDisposition::from_text(text), Some(disposition));
        if let NodeFinishDisposition::Retained(failure) = disposition {
            assert_eq!(failure.as_str(), text);
        }
    }
    assert_eq!(NodeFinishDisposition::from_text("applied"), None);
    assert_eq!(NodeFinishDisposition::from_text("SUPERSEDED"), None);
}

#[test]
fn every_child_finish_disposition_text_reads_and_others_do_not() {
    let cases = [
        ("APPLIED", ChildFinishDisposition::Applied),
        ("ALREADY_APPLIED", ChildFinishDisposition::AlreadyApplied),
        ("CHILD_ABSENT", ChildFinishDisposition::ChildAbsent),
        ("NOT_A_CHILD", ChildFinishDisposition::NotAChild),
        (
            "CHILD_NOT_TERMINAL",
            ChildFinishDisposition::ChildNotTerminal,
        ),
        ("PARENT_ABSENT", ChildFinishDisposition::ParentAbsent),
    ];
    for (text, disposition) in cases {
        assert_eq!(ChildFinishDisposition::from_text(text), Some(disposition));
    }
    assert_eq!(ChildFinishDisposition::from_text("PENDING_ABSENT"), None);
}

#[test]
fn the_dependents_choice_names_the_function_values() {
    assert_eq!(Dependents::NoneToRead.as_sql(), "NONE");
    assert_eq!(Dependents::Read.as_sql(), "READ");
}

/// A drive of `count` advances, each owed once.
fn drive_of(count: usize) -> (Vec<Uuid>, ParentAdvanceDrive) {
    let ids: Vec<Uuid> = (0..count).map(|_| Uuid::new_v4()).collect();
    let mut owed = OwedParentAdvances::default();
    for child_workflow_id in &ids {
        owed.add(ParentAdvance::Owed {
            child_workflow_id: *child_workflow_id,
        });
    }
    let drive = ParentAdvanceDrive::new(&owed);
    (ids, drive)
}

/// A drive runs the levels of a tree: depth 0 to 32.
#[test]
fn a_drive_of_the_tree_depth_runs_every_level() {
    assert_eq!(MAX_PARENT_ADVANCES, (MAX_SUBWORKFLOW_DEPTH + 1) as usize);
    let (ids, mut drive) = drive_of(MAX_PARENT_ADVANCES);
    for expected in &ids {
        assert_eq!(drive.next().expect("within the bound"), Some(*expected));
    }
    assert_eq!(drive.next().expect("nothing owed"), None);
}

/// One advance past the bound fails closed with `ParentChainTooLong` at
/// that advance.
#[test]
fn a_drive_past_the_tree_depth_fails_closed() {
    let (ids, mut drive) = drive_of(MAX_PARENT_ADVANCES + 1);
    for expected in &ids[..MAX_PARENT_ADVANCES] {
        assert_eq!(drive.next().expect("within the bound"), Some(*expected));
    }
    let failure = drive.next().expect_err("past the bound");
    assert_eq!(failure.failed_child_workflow_id, ids[MAX_PARENT_ADVANCES]);
    assert!(failure.owed_after.is_empty());
    assert!(
        matches!(
            *failure.error,
            WorkflowError::StepContract(StepContractError::ParentChainTooLong { bound })
                if bound == MAX_PARENT_ADVANCES
        ),
        "{:?}",
        failure.error
    );
}

#[test]
fn owed_parent_advances_keep_their_order_and_name_each_child_once() {
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let mut owed = OwedParentAdvances::of(ParentAdvance::NotOwed);
    assert!(owed.is_empty());
    owed.add(ParentAdvance::Owed {
        child_workflow_id: first,
    });
    owed.extend(OwedParentAdvances::of(ParentAdvance::Owed {
        child_workflow_id: second,
    }));
    owed.add(ParentAdvance::Owed {
        child_workflow_id: first,
    });
    assert_eq!(owed.child_workflow_ids(), &[first, second]);
}

#[test]
fn a_failed_parent_advance_owes_its_level_first_then_the_rest_in_order() {
    let failed = Uuid::new_v4();
    let next = Uuid::new_v4();
    let last = Uuid::new_v4();
    // The stack of advance_parents runs its last element next.
    let failure = ParentAdvanceFailure {
        failed_child_workflow_id: failed,
        owed_after: owed_from_stack(vec![last, next]),
        error: Box::new(WorkflowError::Validation("level failed".to_owned())),
    };
    assert_eq!(
        failure.still_owed().child_workflow_ids(),
        &[failed, next, last]
    );
}

// ---------------------------------------------------------------------------
// Resume
// ---------------------------------------------------------------------------

#[test]
fn every_resume_disposition_text_reads_and_others_do_not() {
    for (text, disposition) in [
        ("RESUMED", ResumeDisposition::Resumed),
        ("NOT_PAUSED", ResumeDisposition::NotPaused),
        ("NOT_FOUND", ResumeDisposition::NotFound),
    ] {
        assert_eq!(ResumeDisposition::from_text(text), Some(disposition));
    }
    assert_eq!(ResumeDisposition::from_text("PAUSED"), None);
}

/// A PAUSED tree is resumed in one step: the root and its PAUSED child are
/// RUNNING, and the child's READY node is ENQUEUED with a minted task row.
/// The root's sub-workflow node of the child is still RUNNING, so the
/// completion check of the resume leaves the root RUNNING.
/// A second resume finds the root RUNNING: `false`, nothing written. An id
/// with no workflow is `WORKFLOW_NOT_FOUND`.
#[tokio::test]
async fn resume_resumes_the_paused_tree_and_answers_the_other_outcomes() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let root = Uuid::new_v4();
    let child = Uuid::new_v4();
    let claimed_task = Uuid::new_v4();
    seed_workflow(&pool, root, "ACTIVE", None).await;
    seed_workflow(&pool, child, "ACTIVE", Some(root)).await;
    seed_running_subworkflow_node(&pool, root, child).await;
    seed_claimed_node(&pool, child, claimed_task).await;
    assert!(pause_workflow(&broker, root).await.expect("pause"));
    let children = crate::test_support::child_specs::TestChildSpecs::empty();

    assert!(
        crate::workflow_engine::lifecycle::resume_client_workflow(&broker, root, &children)
            .await
            .expect("resume")
    );
    assert_eq!(workflow_status(&pool, root).await, "ACTIVE");
    assert_eq!(workflow_status(&pool, child).await, "ACTIVE");
    let (node_status, new_task) = root_node(&pool, child).await;
    assert_eq!(node_status, "ENQUEUED");
    assert_ne!(new_task, Some(claimed_task), "a new task row is minted");

    assert!(
        !crate::workflow_engine::lifecycle::resume_client_workflow(&broker, root, &children)
            .await
            .expect("resume of RUNNING")
    );
    let missing = crate::workflow_engine::lifecycle::resume_client_workflow(
        &broker,
        Uuid::new_v4(),
        &children,
    )
    .await
    .expect_err("resume of a missing workflow");
    assert_eq!(missing.code(), WorkflowHandleErrorCode::WorkflowNotFound);
}

// ---------------------------------------------------------------------------
// The time budget of a drive of deferred child starts
// ---------------------------------------------------------------------------

/// The budget of the drive tests.
const DRIVE_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

/// A drive starts a further unit while more than half of its budget is
/// left, with the budget left.
#[test]
fn a_drive_starts_a_unit_while_more_than_half_its_budget_is_left() {
    let more_than_half =
        DRIVE_BUDGET / CHILD_START_WINDOW_DIVISOR + std::time::Duration::from_millis(1);
    assert_eq!(
        drive_room(Some(more_than_half), DRIVE_BUDGET),
        DriveRoom::Unit {
            budget_left: more_than_half
        }
    );
    assert_eq!(
        drive_room(Some(DRIVE_BUDGET), DRIVE_BUDGET),
        DriveRoom::Unit {
            budget_left: DRIVE_BUDGET
        }
    );
}

/// A drive with half of its budget or less left, or with its budget ended,
/// starts no further unit.
#[test]
fn a_drive_stops_when_half_its_budget_is_used() {
    let half = DRIVE_BUDGET / CHILD_START_WINDOW_DIVISOR;
    assert_eq!(drive_room(Some(half), DRIVE_BUDGET), DriveRoom::BudgetUsed);
    assert_eq!(drive_room(None, DRIVE_BUDGET), DriveRoom::BudgetUsed);
}

/// With a budget, a drive gives its next unit a deadline cut to the budget
/// left, and stops with `BudgetUsed` once half of the budget is used.
#[tokio::test(start_paused = true)]
async fn a_drive_with_a_budget_cuts_each_unit_and_stops_at_half_its_budget() {
    let clock = DriveClock::Budget(WorkDeadline::worker_parent_work(DRIVE_BUDGET));
    let bound = MAX_DEFERRED_CHILD_START_UNITS;

    assert!(
        matches!(
            next_unit::<Infallible>(0, bound, clock),
            NextUnit::Run(UnitDeadline::WithinBudget { budget_left }) if budget_left == DRIVE_BUDGET
        ),
        "{:?}",
        next_unit::<Infallible>(0, bound, clock)
    );
    tokio::time::advance(DRIVE_BUDGET / CHILD_START_WINDOW_DIVISOR).await;
    assert!(
        matches!(
            next_unit::<Infallible>(1, bound, clock),
            NextUnit::Stop(LeftReadyCause::BudgetUsed { budget }) if budget == DRIVE_BUDGET
        ),
        "{:?}",
        next_unit::<Infallible>(1, bound, clock)
    );
}

/// With no budget, a drive gives each unit a whole unit deadline until it
/// ran its bound of units; the bound of units also ends a drive with a
/// budget.
#[tokio::test(start_paused = true)]
async fn a_drive_with_no_budget_gives_each_unit_a_whole_deadline_up_to_its_count() {
    assert!(matches!(
        next_unit::<Infallible>(0, 1, DriveClock::UnitCountOnly),
        NextUnit::Run(UnitDeadline::Whole)
    ));
    assert!(matches!(
        next_unit::<Infallible>(1, 1, DriveClock::UnitCountOnly),
        NextUnit::Stop(LeftReadyCause::DriveBound { bound: 1 })
    ));
    let budget = DriveClock::Budget(WorkDeadline::worker_parent_work(DRIVE_BUDGET));
    assert!(matches!(
        next_unit::<Infallible>(1, 1, budget),
        NextUnit::Stop(LeftReadyCause::DriveBound { bound: 1 })
    ));
}

/// A drive asks its fence before each unit that it would run: an admitted
/// unit runs, and a refused unit stops the drive with the refusal
/// (`FenceRefused`). A drive at its bound of units stops without asking.
#[test]
fn a_drive_runs_a_unit_only_when_its_fence_admits_it() {
    let fence = crate::worker::recovery::fence::AdmitFirstUnits::new(1);
    assert!(matches!(
        next_admitted_unit(0, 2, DriveClock::UnitCountOnly, &fence),
        NextUnit::Run(UnitDeadline::Whole)
    ));
    assert!(matches!(
        next_admitted_unit(1, 2, DriveClock::UnitCountOnly, &fence),
        NextUnit::Stop(LeftReadyCause::FenceRefused(()))
    ));
    assert!(matches!(
        next_admitted_unit(2, 2, DriveClock::UnitCountOnly, &fence),
        NextUnit::Stop(LeftReadyCause::DriveBound { bound: 2 })
    ));
    assert_eq!(fence.asked(), 2);
}
