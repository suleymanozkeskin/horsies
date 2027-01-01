//! Tests of the caller contract on the core's own transaction: each array
//! type binds and reads back, each row shape gives its answer, and an answer of
//! another shape is refused.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use crate::broker::core_rows::{checkout_batch, roll_back};
use crate::broker::pools::core_pool_for_test_url;
use perennial_core_db::db::{IsolationLevel, ParameterType, TypedStatement};

static CHECKOUT: TypedStatement = TypedStatement::new("caller_contract_checkout", "SELECT 1", &[]);

macro_rules! echo_statement {
    ($name:literal, $parameter:expr) => {{
        static ECHO: TypedStatement =
            TypedStatement::new($name, "SELECT $1 AS echoed", &[$parameter]);
        &ECHO
    }};
}

static ECHO_COLUMN_INT2: [CallerColumn; 1] = [CallerColumn {
    name: "echoed",
    value_type: CallerType::Int2Array,
}];
static ECHO_COLUMN_INT4: [CallerColumn; 1] = [CallerColumn {
    name: "echoed",
    value_type: CallerType::Int4Array,
}];
static ECHO_COLUMN_INT8: [CallerColumn; 1] = [CallerColumn {
    name: "echoed",
    value_type: CallerType::Int8Array,
}];
static ECHO_COLUMN_TEXT: [CallerColumn; 1] = [CallerColumn {
    name: "echoed",
    value_type: CallerType::TextArray,
}];
static ECHO_COLUMN_BYTEA: [CallerColumn; 1] = [CallerColumn {
    name: "echoed",
    value_type: CallerType::ByteaArray,
}];
static ECHO_COLUMN_UUID: [CallerColumn; 1] = [CallerColumn {
    name: "echoed",
    value_type: CallerType::UuidArray,
}];
static ECHO_COLUMN_TIMESTAMPTZ: [CallerColumn; 1] = [CallerColumn {
    name: "echoed",
    value_type: CallerType::TimestamptzArray,
}];

/// Runs `statement` on a fresh transaction of the test database and rolls it
/// back.
async fn run_in_rolled_back_transaction(
    statements: &[CallerStatement],
) -> Vec<Result<CallerResult, OwnTransactionError>> {
    let url = crate::test_support::migrated_database_url().await;
    let pool = core_pool_for_test_url(&url);
    let deadline = perennial_core_db::db_test_support::errors::test_deadline();
    let mut connection = checkout_batch(&pool, &CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let mut answers = Vec::new();
    {
        let mut own = OwnTransaction::new(&mut transaction, deadline);
        for statement in statements {
            let answer = own.run(statement).await;
            let failed = answer.is_err();
            answers.push(answer);
            if failed {
                break;
            }
        }
    }
    roll_back(transaction, deadline).await.expect("roll back");
    answers
}

async fn echo(
    statement: &'static TypedStatement,
    columns: &'static [CallerColumn],
    value: StatementValue,
) -> StatementValue {
    let built = CallerStatement::new(statement, vec![value], columns).expect("the value fits");
    let answers = run_in_rolled_back_transaction(std::slice::from_ref(&built)).await;
    let Some(Ok(CallerResult::One(row))) = answers.into_iter().next() else {
        panic!("the echo gives one row");
    };
    row.value(&built, "echoed")
        .expect("the column is declared")
        .clone()
}

fn instant() -> DateTime<Utc> {
    DateTime::<Utc>::UNIX_EPOCH + chrono::Duration::seconds(86_400)
}

#[tokio::test]
async fn each_array_type_binds_and_reads_back() {
    let cases: Vec<(
        &'static TypedStatement,
        &'static [CallerColumn],
        StatementValue,
    )> = vec![
        (
            echo_statement!("echo_int2_array", ParameterType::Int2Array),
            &ECHO_COLUMN_INT2,
            StatementValue::Int2Array(vec![1, -2, 3]),
        ),
        (
            echo_statement!("echo_int4_array", ParameterType::Int4Array),
            &ECHO_COLUMN_INT4,
            StatementValue::Int4Array(vec![100_000, -5]),
        ),
        (
            echo_statement!("echo_int8_array", ParameterType::Int8Array),
            &ECHO_COLUMN_INT8,
            StatementValue::Int8Array(vec![i64::MAX, i64::MIN]),
        ),
        (
            echo_statement!("echo_text_array", ParameterType::TextArray),
            &ECHO_COLUMN_TEXT,
            StatementValue::TextArray(vec!["a".to_owned(), "b c".to_owned(), String::new()]),
        ),
        (
            echo_statement!("echo_bytea_array", ParameterType::ByteaArray),
            &ECHO_COLUMN_BYTEA,
            StatementValue::ByteaArray(vec![vec![0, 255, 7], Vec::new()]),
        ),
        (
            echo_statement!("echo_uuid_array", ParameterType::UuidArray),
            &ECHO_COLUMN_UUID,
            StatementValue::UuidArray(vec![Uuid::nil(), Uuid::from_u128(7)]),
        ),
        (
            echo_statement!("echo_timestamptz_array", ParameterType::TimestamptzArray),
            &ECHO_COLUMN_TIMESTAMPTZ,
            StatementValue::TimestamptzArray(vec![instant()]),
        ),
    ];
    for (statement, columns, value) in cases {
        assert_eq!(echo(statement, columns, value.clone()).await, value);
    }
}

#[tokio::test]
async fn an_empty_array_and_a_null_array_read_back_as_themselves() {
    let statement = echo_statement!("echo_int4_array_empty", ParameterType::Int4Array);
    let empty = StatementValue::Int4Array(Vec::new());
    assert_eq!(
        echo(statement, &ECHO_COLUMN_INT4, empty.clone()).await,
        empty
    );
    let null = StatementValue::Null(CallerType::Int4Array);
    assert_eq!(echo(statement, &ECHO_COLUMN_INT4, null.clone()).await, null);
}

static CREATE_TABLE: TypedStatement = TypedStatement::new(
    "caller_contract_create",
    "CREATE TEMP TABLE caller_contract_rows (a int4) ON COMMIT DROP",
    &[],
);
static INSERT_ROWS: TypedStatement = TypedStatement::new(
    "caller_contract_insert",
    "INSERT INTO caller_contract_rows SELECT unnest($1::int4[])",
    &[ParameterType::Int4Array],
);
static READ_ROWS: TypedStatement = TypedStatement::new(
    "caller_contract_read",
    "SELECT a FROM caller_contract_rows ORDER BY a",
    &[],
);
static READ_ONE: TypedStatement =
    TypedStatement::new("caller_contract_one", "SELECT 1::int4 AS a", &[]);
static READ_NONE: TypedStatement = TypedStatement::new(
    "caller_contract_none",
    "SELECT a FROM caller_contract_rows WHERE a > 1000",
    &[],
);
static COLUMN_A: [CallerColumn; 1] = [CallerColumn {
    name: "a",
    value_type: CallerType::Int4,
}];

fn at_most(rows: usize) -> RowShape {
    RowShape::AtMost(RowBound::new(rows).expect("a valid bound"))
}

fn statement(
    typed: &'static TypedStatement,
    parameters: Vec<StatementValue>,
    columns: &'static [CallerColumn],
    shape: RowShape,
) -> CallerStatement {
    CallerStatement::with_shape(typed, parameters, columns, shape).expect("the values fit")
}

fn setup() -> Vec<CallerStatement> {
    vec![
        statement(&CREATE_TABLE, vec![], &[], RowShape::NoRows),
        statement(
            &INSERT_ROWS,
            vec![StatementValue::Int4Array(vec![3, 1, 2])],
            &[],
            RowShape::NoRows,
        ),
    ]
}

#[tokio::test]
async fn a_statement_with_no_rows_answers_the_count_of_rows_affected() {
    let answers = run_in_rolled_back_transaction(&setup()).await;
    assert_eq!(answers.len(), 2);
    assert!(matches!(answers[0], Ok(CallerResult::Affected(0))));
    assert!(matches!(answers[1], Ok(CallerResult::Affected(3))));
}

#[tokio::test]
async fn a_statement_with_at_most_n_rows_answers_its_rows_in_order() {
    let mut statements = setup();
    statements.push(statement(&READ_ROWS, vec![], &COLUMN_A, at_most(5)));
    let answers = run_in_rolled_back_transaction(&statements).await;
    let Some(Ok(CallerResult::Rows(rows))) = answers.into_iter().nth(2) else {
        panic!("the read gives rows");
    };
    let values: Vec<StatementValue> = rows
        .rows()
        .iter()
        .map(|row| row.values()[0].clone())
        .collect();
    assert_eq!(
        values,
        vec![
            StatementValue::Int4(1),
            StatementValue::Int4(2),
            StatementValue::Int4(3)
        ]
    );
}

#[tokio::test]
async fn a_statement_with_at_most_n_rows_answers_no_rows_as_an_empty_list() {
    let mut statements = setup();
    statements.push(statement(&READ_NONE, vec![], &COLUMN_A, at_most(5)));
    let answers = run_in_rolled_back_transaction(&statements).await;
    let Some(Ok(CallerResult::Rows(rows))) = answers.into_iter().nth(2) else {
        panic!("the read gives rows");
    };
    assert!(rows.rows().is_empty());
}

#[tokio::test]
async fn a_statement_that_gives_more_rows_than_its_bound_is_refused() {
    let mut statements = setup();
    statements.push(statement(&READ_ROWS, vec![], &COLUMN_A, at_most(2)));
    let answers = run_in_rolled_back_transaction(&statements).await;
    assert!(matches!(
        answers.into_iter().nth(2),
        Some(Err(OwnTransactionError::RowDecode(
            RowDecodeError::Shape { .. }
        )))
    ));
}

#[tokio::test]
async fn a_statement_with_one_row_answers_its_row_and_each_other_count_by_a_result_of_its_own() {
    let answers =
        run_in_rolled_back_transaction(&[statement(&READ_ONE, vec![], &COLUMN_A, RowShape::One)])
            .await;
    assert!(matches!(answers[0], Ok(CallerResult::One(_))));
    let mut statements = setup();
    statements.push(statement(&READ_NONE, vec![], &COLUMN_A, RowShape::One));
    // The table holds three rows.
    statements.push(statement(&READ_ROWS, vec![], &COLUMN_A, RowShape::One));
    let answers = run_in_rolled_back_transaction(&statements).await;
    assert!(matches!(
        answers[2],
        Ok(CallerResult::OneRowStatementGaveNoRow)
    ));
    assert!(matches!(
        answers[3],
        Ok(CallerResult::OneRowStatementGaveRows { given: 3 })
    ));
}

#[test]
fn the_result_of_a_one_row_statement_reads_only_a_single_row() {
    let mut read = 0;
    let mut reader = |value: i32| {
        read += 1;
        Ok::<_, std::convert::Infallible>(CallerRow::new(vec![StatementValue::Int4(value)]))
    };
    assert_eq!(
        CallerResult::of_one_row_statement(Vec::<i32>::new(), &mut reader),
        Ok(CallerResult::OneRowStatementGaveNoRow)
    );
    assert_eq!(
        CallerResult::of_one_row_statement(vec![7], &mut reader),
        Ok(CallerResult::One(CallerRow::new(vec![
            StatementValue::Int4(7)
        ])))
    );
    assert_eq!(
        CallerResult::of_one_row_statement(vec![1, 2], &mut reader),
        Ok(CallerResult::OneRowStatementGaveRows { given: 2 })
    );
    assert_eq!(read, 1, "the rows of a wrong count are not read");
}

#[test]
fn a_wrong_count_of_rows_of_a_one_row_statement_is_refused_with_its_own_cause() {
    let one = statement(&READ_ONE, vec![], &COLUMN_A, RowShape::One);
    let no_rows = statement(&CREATE_TABLE, vec![], &[], RowShape::NoRows);
    assert_eq!(
        CallerResult::OneRowStatementGaveNoRow.in_shape_of(&one),
        Err(CallerRowRefused::OneRowStatementGaveNoRow {
            statement: "caller_contract_one"
        })
    );
    assert_eq!(
        CallerResult::OneRowStatementGaveRows { given: 2 }.in_shape_of(&one),
        Err(CallerRowRefused::OneRowStatementGaveRows {
            statement: "caller_contract_one",
            given: 2
        })
    );
    // For a statement of another shape, a result of a one-row statement is of another shape.
    assert!(matches!(
        CallerResult::OneRowStatementGaveNoRow.in_shape_of(&no_rows),
        Err(CallerRowRefused::ResultOfAnotherShape { .. })
    ));
}

#[test]
fn an_answer_of_another_shape_than_the_statement_declares_is_refused() {
    let one = statement(&READ_ONE, vec![], &COLUMN_A, RowShape::One);
    let rows_statement = statement(&READ_ROWS, vec![], &COLUMN_A, at_most(1));
    let no_rows = statement(&CREATE_TABLE, vec![], &[], RowShape::NoRows);
    let row = CallerRow::new(vec![StatementValue::Int4(1)]);
    let bounded = |rows: Vec<CallerRow>, bound: usize| {
        BoundedRows::new("s", RowBound::new(bound).expect("a bound"), rows).expect("fits")
    };

    assert!(CallerResult::One(row.clone()).in_shape_of(&one).is_ok());
    assert!(CallerResult::Affected(0).in_shape_of(&no_rows).is_ok());
    assert!(CallerResult::Rows(bounded(vec![row.clone()], 1))
        .in_shape_of(&rows_statement)
        .is_ok());

    let wrong = CallerResult::Affected(1).in_shape_of(&one);
    assert!(matches!(
        wrong,
        Err(CallerRowRefused::ResultOfAnotherShape { .. })
    ));
    let wrong = CallerResult::One(row.clone()).in_shape_of(&no_rows);
    assert!(matches!(
        wrong,
        Err(CallerRowRefused::ResultOfAnotherShape { .. })
    ));
    let too_many =
        CallerResult::Rows(bounded(vec![row.clone(), row], 2)).in_shape_of(&rows_statement);
    assert!(matches!(
        too_many,
        Err(CallerRowRefused::MoreRowsThanBound {
            bound: 1,
            given: 2,
            ..
        })
    ));
}

#[test]
fn a_row_bound_is_one_to_the_batch_maximum() {
    assert!(RowBound::new(0).is_err());
    assert_eq!(RowBound::new(1).map(RowBound::get), Ok(1));
    assert_eq!(RowBound::new(1_000).map(RowBound::get), Ok(1_000));
    assert_eq!(RowBound::new(1_001), Err(RowBoundRefused { given: 1_001 }));
    assert!(BoundedRows::new("s", RowBound::new(1).expect("a bound"), vec![]).is_ok());
}

#[test]
fn an_array_above_the_element_bound_is_refused_with_its_statement() {
    let too_long = StatementValue::Int4Array(vec![0; CALLER_ARRAY_ELEMENTS_MAXIMUM + 1]);
    let refused = CallerStatement::with_shape(
        echo_statement!("echo_too_long", ParameterType::Int4Array),
        vec![too_long],
        &ECHO_COLUMN_INT4,
        RowShape::One,
    );
    assert_eq!(
        refused,
        Err(CallerStatementRefused::ArrayTooLong {
            statement: "echo_too_long",
            position: 1,
            given: CALLER_ARRAY_ELEMENTS_MAXIMUM + 1,
        })
    );
    let at_bound = StatementValue::Int4Array(vec![0; CALLER_ARRAY_ELEMENTS_MAXIMUM]);
    assert!(CallerStatement::with_shape(
        echo_statement!("echo_at_bound", ParameterType::Int4Array),
        vec![at_bound],
        &ECHO_COLUMN_INT4,
        RowShape::One,
    )
    .is_ok());
}

#[test]
fn an_array_value_does_not_fit_a_scalar_parameter() {
    static SCALAR: TypedStatement = TypedStatement::new(
        "caller_contract_scalar",
        "SELECT $1",
        &[ParameterType::Int4],
    );
    let refused = CallerStatement::new(&SCALAR, vec![StatementValue::Int4Array(vec![1])], &[]);
    assert!(matches!(
        refused,
        Err(CallerStatementRefused::TypeMismatch { position: 1, .. })
    ));
}
