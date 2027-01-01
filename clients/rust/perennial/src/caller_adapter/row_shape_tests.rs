//! Row-shape contract tests of [`ConnectionAdapter`] and the driver adapters (`tokio-postgres` and `sqlx`).
//!
//! A statement of shape [`RowShape::One`] must return one row: zero rows, and two rows or more (also more than the
//! caller row bound, 1,000), are refused with no panic, each count with a cause of its own that names the statement
//! and the count. A statement of shape [`RowShape::AtMost`] refuses more rows than its declared bound.

use perennial_core::db::TypedStatement;
use perennial_core::operations::caller::runner::{CallerRun, CallerTxError};
use perennial_core::operations::caller::{
    CallerColumn, CallerStatement, CallerType, RowBound, RowShape, SqlStateOf, StatementValue,
};

use super::ConnectionAdapter;
use crate::client::{CallerConnection, CallerStatementError};

static ONE_COLUMN: [CallerColumn; 1] = [CallerColumn {
    name: "n",
    value_type: CallerType::Int4,
}];

static READ_ONE: TypedStatement =
    TypedStatement::new("adapter_test_read_one", "SELECT 7::int4 AS n", &[]);

static READ_ZERO: TypedStatement = TypedStatement::new(
    "adapter_test_read_zero",
    "SELECT 1::int4 AS n WHERE false",
    &[],
);

static READ_TWO: TypedStatement = TypedStatement::new(
    "adapter_test_read_two",
    "SELECT generate_series(1, 2)::int4 AS n",
    &[],
);

static READ_OVER_ROW_MAXIMUM: TypedStatement = TypedStatement::new(
    "adapter_test_read_over_row_maximum",
    "SELECT generate_series(1, 1001)::int4 AS n",
    &[],
);

static READ_THREE: TypedStatement = TypedStatement::new(
    "adapter_test_read_three",
    "SELECT generate_series(1, 3)::int4 AS n",
    &[],
);

struct StubConnection {
    rows: Vec<Vec<Option<String>>>,
}

impl CallerConnection for StubConnection {
    async fn execute(
        &mut self,
        _statement: &str,
        _params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        Ok(0)
    }

    async fn query(
        &mut self,
        _statement: &str,
        _params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        Ok(self.rows.clone())
    }
}

fn one_row_statement(statement: &TypedStatement) -> CallerStatement {
    CallerStatement::new(statement, Vec::new(), &ONE_COLUMN).expect("one-row caller statement")
}

fn at_most_statement(statement: &TypedStatement, bound: usize) -> CallerStatement {
    let row_bound = RowBound::new(bound).expect("positive caller row bound");
    CallerStatement::with_shape(
        statement,
        Vec::new(),
        &ONE_COLUMN,
        RowShape::AtMost(row_bound),
    )
    .expect("bounded caller statement")
}

/// The count of rows that a one-row statement gave in place of one.
enum WrongCount {
    NoRow,
    Rows(usize),
}

fn assert_refused_for_one(
    result: Result<perennial_core::operations::caller::CallerRow, CallerTxError>,
    statement_name: &str,
    count: WrongCount,
) {
    let Err(CallerTxError::Row(refused)) = result else {
        panic!("statement `{statement_name}` must be refused as a row-shape error, got {result:?}");
    };
    let expected = match count {
        WrongCount::NoRow => {
            format!("statement `{statement_name}` gives one row; the driver gave none")
        }
        WrongCount::Rows(given) => {
            format!("statement `{statement_name}` gives one row; the driver gave {given}")
        }
    };
    assert_eq!(refused.to_string(), expected);
}

fn assert_over_at_most_bound(
    result: Result<perennial_core::operations::caller::BoundedRows, CallerTxError>,
    statement_name: &str,
    bound: usize,
    given: usize,
) {
    let Err(CallerTxError::Driver { sqlstate, message }) = result else {
        panic!(
            "statement `{statement_name}` must refuse {given} rows for bound {bound}, got \
             {result:?}"
        );
    };
    assert_eq!(sqlstate, SqlStateOf::NotADatabaseError);
    assert_eq!(
        message,
        format!("statement `{statement_name}` gives at most {bound} rows; the driver gave {given}"),
    );
}

fn int_rows(count: usize) -> Vec<Vec<Option<String>>> {
    (1..=count).map(|n| vec![Some(n.to_string())]).collect()
}

#[tokio::test]
async fn one_row_statement_returns_its_single_row() {
    let mut stub = StubConnection {
        rows: vec![vec![Some("7".to_owned())]],
    };
    let mut adapter = ConnectionAdapter(&mut stub);
    let mut runner = CallerRun::new(&mut adapter);
    let statement = one_row_statement(&READ_ONE);
    let row = runner.one(&statement).await.expect("one row succeeds");
    assert_eq!(row.values(), &[StatementValue::Int4(7)]);
}

#[tokio::test]
async fn one_row_statement_refuses_zero_rows() {
    let mut stub = StubConnection { rows: Vec::new() };
    let mut adapter = ConnectionAdapter(&mut stub);
    let mut runner = CallerRun::new(&mut adapter);
    let statement = one_row_statement(&READ_ZERO);
    assert_refused_for_one(
        runner.one(&statement).await,
        READ_ZERO.name(),
        WrongCount::NoRow,
    );
}

#[tokio::test]
async fn one_row_statement_refuses_more_than_one_row() {
    let mut stub = StubConnection { rows: int_rows(2) };
    let mut adapter = ConnectionAdapter(&mut stub);
    let mut runner = CallerRun::new(&mut adapter);
    let statement = one_row_statement(&READ_TWO);
    assert_refused_for_one(
        runner.one(&statement).await,
        READ_TWO.name(),
        WrongCount::Rows(2),
    );
}

#[tokio::test]
async fn one_row_statement_refuses_more_than_the_caller_row_maximum_without_panicking() {
    let mut stub = StubConnection {
        rows: int_rows(1_001),
    };
    let mut adapter = ConnectionAdapter(&mut stub);
    let mut runner = CallerRun::new(&mut adapter);
    let statement = one_row_statement(&READ_OVER_ROW_MAXIMUM);
    assert_refused_for_one(
        runner.one(&statement).await,
        READ_OVER_ROW_MAXIMUM.name(),
        WrongCount::Rows(1_001),
    );
}

#[tokio::test]
async fn at_most_statement_refuses_more_rows_than_its_bound() {
    let mut stub = StubConnection { rows: int_rows(3) };
    let mut adapter = ConnectionAdapter(&mut stub);
    let mut runner = CallerRun::new(&mut adapter);
    let statement = at_most_statement(&READ_THREE, 2);
    assert_over_at_most_bound(runner.rows(&statement).await, READ_THREE.name(), 2, 3);
}

#[cfg(any(feature = "tokio-postgres", feature = "sqlx"))]
mod live_adapters {
    use perennial_test_support::database::TestDatabase;

    use super::*;

    async fn assert_adapter_enforces_row_shapes<C: CallerConnection>(connection: &mut C) {
        let mut adapter = ConnectionAdapter(connection);
        let mut runner = CallerRun::new(&mut adapter);

        let one = one_row_statement(&READ_ONE);
        let row = runner.one(&one).await.expect("one row succeeds");
        assert_eq!(row.values(), &[StatementValue::Int4(7)]);

        let zero = one_row_statement(&READ_ZERO);
        assert_refused_for_one(runner.one(&zero).await, READ_ZERO.name(), WrongCount::NoRow);

        let two = one_row_statement(&READ_TWO);
        assert_refused_for_one(runner.one(&two).await, READ_TWO.name(), WrongCount::Rows(2));

        let over_maximum = one_row_statement(&READ_OVER_ROW_MAXIMUM);
        assert_refused_for_one(
            runner.one(&over_maximum).await,
            READ_OVER_ROW_MAXIMUM.name(),
            WrongCount::Rows(1_001),
        );

        let three = at_most_statement(&READ_THREE, 2);
        assert_over_at_most_bound(runner.rows(&three).await, READ_THREE.name(), 2, 3);
    }

    #[cfg(feature = "tokio-postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tokio_postgres_adapter_refuses_more_than_one_row_for_one_row_statements() {
        let database = TestDatabase::create().await;
        let mut client = database.connect().await;
        let mut transaction = client.transaction().await.expect("begin transaction");
        assert_adapter_enforces_row_shapes(&mut transaction).await;
    }

    #[cfg(feature = "sqlx")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sqlx_adapter_refuses_more_than_one_row_for_one_row_statements() {
        use sqlx::Connection;

        let database = TestDatabase::create().await;
        let mut connection = sqlx::PgConnection::connect(database.url())
            .await
            .expect("connect with sqlx");
        let mut transaction = connection.begin().await.expect("begin transaction");
        assert_adapter_enforces_row_shapes(&mut transaction).await;
    }
}
