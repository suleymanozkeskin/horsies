//! Tests of the home of a step value: the rule in Rust and in SQL, and the one
//! read of a value from both homes. The tables hold only the columns that the
//! read takes.

use tokio_postgres::Client;

use super::*;
use crate::test_support::TestDatabase;
use crate::workflow_engine::args_merge::encode_step_error_envelope;

const STATEMENT: &str = "step_value_home_tests";
const WORK: Uuid = Uuid::from_u128(7);
const TIMED_OUT: i32 = 3;
const NOT_REGISTERED: i32 = 99;

const EVERY_KIND: std::ops::RangeInclusive<i16> = 1..=19;

/// A step row, as the columns that the read takes.
struct Step {
    kind: i16,
    state: i16,
    task_run_id: Option<Uuid>,
    envelope: Option<Vec<u8>>,
    error_code_id: Option<i32>,
    signal_seq: Option<i64>,
}

impl Step {
    const fn of(kind: i16, state: WorkflowStepState, task_run_id: Option<Uuid>) -> Self {
        Self {
            kind,
            state: state as i16,
            task_run_id,
            envelope: None,
            error_code_id: None,
            signal_seq: None,
        }
    }
}

/// The end row of [`WORK`].
struct End {
    outcome: i16,
    result: Option<Vec<u8>>,
    error_message: Option<String>,
    error_data: Option<Vec<u8>>,
    error_code_id: Option<i32>,
}

impl End {
    const fn of(outcome: i16) -> Self {
        Self {
            outcome,
            result: None,
            error_message: None,
            error_data: None,
            error_code_id: None,
        }
    }
}

async fn tables(database: &TestDatabase) -> Client {
    let client = database.connect().await;
    client
        .batch_execute(
            "CREATE SCHEMA perennial; \
             CREATE TABLE perennial.steps (kind int2, state int2, task_run_id uuid, \
                 retention_class_id int2, envelope bytea, outcome_error_code_id int4, \
                 outcome_signal_seq int8); \
             CREATE TABLE perennial.ends (task_run_id uuid, retention_class_id int2, \
                 outcome int2, ended_by int2, result bytea, error_message text, error_data bytea, \
                 error_code_id int4); \
             CREATE TABLE perennial.perennial_error_codes (error_code_id int4, code text); \
             INSERT INTO perennial.perennial_error_codes VALUES (3, 'TIMED_OUT')",
        )
        .await
        .expect("the tables of the read");
    client
}

/// The row that the read of a value sees for `step` and `end`.
async fn row_of(client: &Client, step: Step, end: Option<End>) -> Row {
    client
        .batch_execute("TRUNCATE perennial.steps, perennial.ends")
        .await
        .expect("empty tables");
    let _inserted = client
        .execute(
            "INSERT INTO perennial.steps VALUES ($1, $2, $3, 1, $4, $5, $6)",
            &[
                &step.kind,
                &step.state,
                &step.task_run_id,
                &step.envelope,
                &step.error_code_id,
                &step.signal_seq,
            ],
        )
        .await
        .expect("the step row");
    if let Some(end) = end {
        let _inserted = client
            .execute(
                "INSERT INTO perennial.ends VALUES ($1, 1, $2, 1, $3, $4, $5, $6)",
                &[
                    &WORK,
                    &end.outcome,
                    &end.result,
                    &end.error_message,
                    &end.error_data,
                    &end.error_code_id,
                ],
            )
            .await
            .expect("the end row");
    }
    let sql = format!(
        "SELECT {STEP_VALUE_COLUMNS} FROM perennial.steps s {}",
        step_value_joins("ends")
    );
    client.query_one(&sql, &[]).await.expect("one step")
}

#[tokio::test]
async fn the_rule_is_the_same_in_rust_and_in_sql_for_every_kind() {
    let database = TestDatabase::create_empty().await;
    let client = database.connect().await;
    let sql = concat!(
        "SELECT ",
        step_value_is_on_the_end_row!("s"),
        " FROM (SELECT $1::int2 AS kind, $2::uuid AS task_run_id) s"
    );
    for code in EVERY_KIND {
        let kind = WorkflowStepKind::from_db_code(code).expect("a step kind");
        for task_run_id in [None, Some(WORK)] {
            let in_sql: bool = client
                .query_one(sql, &[&code, &task_run_id])
                .await
                .expect("the rule")
                .get(0);
            let in_rust = match StepValueHome::of(kind, task_run_id) {
                StepValueHome::OnTheEndRow { task_run_id } => {
                    assert_eq!(task_run_id, WORK);
                    true
                }
                StepValueHome::OnTheStepRow => false,
            };
            assert_eq!(in_rust, in_sql, "{kind:?} with {task_run_id:?}");
        }
    }
    database.drop().await;
}

#[tokio::test]
async fn a_task_step_has_the_result_and_the_error_of_its_end_row() {
    let database = TestDatabase::create_empty().await;
    let client = tables(&database).await;

    let mut end = End::of(1);
    end.result = Some(vec![0, b'5']);
    let step = Step::of(1, WorkflowStepState::Succeeded, Some(WORK));
    let row = row_of(&client, step, Some(end)).await;
    assert_eq!(
        StepValueRead::of_row(&row, STATEMENT).expect("a value"),
        StepValueRead::Stored(StoredStepValue::Succeeded(&[0, b'5']))
    );

    for outcome in [2, 4] {
        let mut end = End::of(outcome);
        end.error_code_id = Some(TIMED_OUT);
        end.error_message = Some("late".to_owned());
        end.error_data = Some(vec![0, b'1']);
        let step = Step::of(2, WorkflowStepState::Failed, Some(WORK));
        let row = row_of(&client, step, Some(end)).await;
        assert_eq!(
            StepValueRead::of_row(&row, STATEMENT).expect("a value"),
            StepValueRead::Stored(StoredStepValue::Failed(StoredStepError {
                error_code_id: TIMED_OUT,
                code: "TIMED_OUT".into(),
                message: Some("late".into()),
                data: Some(vec![0, b'1'].into()),
            })),
            "outcome {outcome}"
        );
    }
    database.drop().await;
}

#[tokio::test]
async fn a_cancelled_end_gives_no_value() {
    let database = TestDatabase::create_empty().await;
    let client = tables(&database).await;
    let mut end = End::of(3);
    end.error_code_id = Some(TIMED_OUT);
    let step = Step::of(1, WorkflowStepState::Cancelled, Some(WORK));
    let row = row_of(&client, step, Some(end)).await;
    assert_eq!(
        StepValueRead::of_row(&row, STATEMENT).expect("no value"),
        StepValueRead::NoneStored
    );
    database.drop().await;
}

#[tokio::test]
async fn a_missing_end_row_is_told_only_for_a_step_that_ended_with_a_value() {
    let database = TestDatabase::create_empty().await;
    let client = tables(&database).await;
    for (state, expected) in [
        (
            WorkflowStepState::Succeeded,
            StepValueRead::EndRowMissing { task_run_id: WORK },
        ),
        (
            WorkflowStepState::Failed,
            StepValueRead::EndRowMissing { task_run_id: WORK },
        ),
        (WorkflowStepState::Started, StepValueRead::NoneStored),
        (WorkflowStepState::Cancelled, StepValueRead::NoneStored),
    ] {
        let row = row_of(&client, Step::of(1, state, Some(WORK)), None).await;
        assert_eq!(
            StepValueRead::of_row(&row, STATEMENT).expect("an answer"),
            expected,
            "{state:?}"
        );
        assert_eq!(
            missing_end_row(&row, STATEMENT).expect("an answer"),
            matches!(expected, StepValueRead::EndRowMissing { .. }).then_some(WORK),
            "{state:?}"
        );
    }
    database.drop().await;
}

#[tokio::test]
async fn a_completed_end_with_no_result_is_a_defect() {
    let database = TestDatabase::create_empty().await;
    let client = tables(&database).await;
    let step = Step::of(3, WorkflowStepState::Succeeded, Some(WORK));
    let row = row_of(&client, step, Some(End::of(1))).await;
    let refused = StepValueRead::of_row(&row, STATEMENT).expect_err("a defect");
    assert!(refused.to_string().contains("has no result"), "{refused}");
    database.drop().await;
}

#[tokio::test]
async fn a_step_with_no_work_of_its_own_has_its_value_on_the_step_row() {
    let database = TestDatabase::create_empty().await;
    let client = tables(&database).await;

    // A recorded send names the task run that it sent, which has an end of its own.
    let mut end_of_the_sent_run = End::of(1);
    end_of_the_sent_run.result = Some(vec![0, b'9']);
    let mut send = Step::of(18, WorkflowStepState::Succeeded, Some(WORK));
    send.envelope = Some(vec![0, b'4']);
    let row = row_of(&client, send, Some(end_of_the_sent_run)).await;
    assert_eq!(
        StepValueRead::of_row(&row, STATEMENT).expect("a value"),
        StepValueRead::Stored(StoredStepValue::Succeeded(&[0, b'4']))
    );

    let mut wait = Step::of(6, WorkflowStepState::Succeeded, None);
    wait.signal_seq = Some(12);
    let row = row_of(&client, wait, None).await;
    assert_eq!(
        StepValueRead::of_row(&row, STATEMENT).expect("a value"),
        StepValueRead::Stored(StoredStepValue::TookSignal { signal_seq: 12 })
    );

    let sleep = Step::of(5, WorkflowStepState::Succeeded, None);
    let row = row_of(&client, sleep, None).await;
    assert_eq!(
        StepValueRead::of_row(&row, STATEMENT).expect("no value"),
        StepValueRead::NoneStored
    );
    database.drop().await;
}

#[tokio::test]
async fn a_task_step_that_failed_before_its_start_has_its_error_on_the_step_row() {
    let database = TestDatabase::create_empty().await;
    let client = tables(&database).await;
    let mut step = Step::of(1, WorkflowStepState::Failed, None);
    step.envelope = Some(encode_step_error_envelope(
        "TIMED_OUT",
        Some("late"),
        Some(&[0, b'1']),
    ));
    step.error_code_id = Some(TIMED_OUT);
    let row = row_of(&client, step, None).await;
    assert_eq!(
        StepValueRead::of_row(&row, STATEMENT).expect("a value"),
        StepValueRead::Stored(StoredStepValue::Failed(StoredStepError {
            error_code_id: TIMED_OUT,
            code: "TIMED_OUT".into(),
            message: Some("late".into()),
            data: Some(vec![0, b'1'].into()),
        }))
    );
    database.drop().await;
}

#[tokio::test]
async fn a_step_error_that_is_not_packed_is_a_defect() {
    let database = TestDatabase::create_empty().await;
    let client = tables(&database).await;
    let mut step = Step::of(4, WorkflowStepState::Failed, None);
    step.envelope = Some(vec![0, b'2']);
    step.error_code_id = Some(TIMED_OUT);
    let row = row_of(&client, step, None).await;
    let refused = StepValueRead::of_row(&row, STATEMENT).expect_err("a defect");
    assert!(
        refused
            .to_string()
            .contains("malformed step error envelope"),
        "{refused}"
    );
    database.drop().await;
}

#[tokio::test]
async fn an_error_code_that_is_not_registered_is_never_read_as_a_success() {
    let database = TestDatabase::create_empty().await;
    let client = tables(&database).await;
    let mut step = Step::of(4, WorkflowStepState::Failed, None);
    step.envelope = Some(encode_step_error_envelope("GONE", None, None));
    step.error_code_id = Some(NOT_REGISTERED);
    let row = row_of(&client, step, None).await;
    let refused = StepValueRead::of_row(&row, STATEMENT).expect_err("a defect");
    assert!(
        refused.to_string().contains("no registered error code"),
        "{refused}"
    );
    database.drop().await;
}

#[test]
fn a_held_value_keeps_every_part_and_a_clone_shares_its_bytes() {
    let stored = StoredStepValue::Failed(StoredStepError {
        error_code_id: TIMED_OUT,
        code: "TIMED_OUT".into(),
        message: Some("late".into()),
        data: Some(vec![0, b'1'].into()),
    });
    let held = stored.into_held();
    assert_eq!(
        held,
        HeldStepValue::Failed(HeldStepError {
            code: "TIMED_OUT".to_owned(),
            message: Some("late".to_owned()),
            data: Some(vec![0, b'1'].into()),
        })
    );
    let bytes = SharedBytes::from(vec![0, b'5']);
    assert_eq!(bytes.clone().as_slice().as_ptr(), bytes.as_slice().as_ptr());
}
