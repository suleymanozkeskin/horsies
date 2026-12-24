//! End-to-end tests of the statements of a database step body on real PostgreSQL (`TestRuntime`): the body goes on
//! while a statement runs (a bound around a statement, work beside a statement), a body that answers a refused lock
//! with its declared error, a statement that runs past the timeout of the step, and the column types that a statement
//! answers as text.
//!
//! Each test makes its own database on the server of `HORSIES_TEST_DATABASE_URL`
//! (`horsies_test_support::database::TestDatabase`, named with the prefix of `HORSIES_TEST_DATABASE_PREFIX`) and drops
//! it at the end.

use std::time::{Duration, Instant};

use horsies::{
    CallerConnection, CallerTransaction, DatabaseStepSpec, DatabaseStepTask, Definitions,
    DurableFunction, DurableFunctionSpec, Execution, HorsiesError, NoError, Retry, RunDeadline,
    RunStop, StartOutcome, StepEndReason, StepError, TestRuntime, TestRuntimeReason, TestSettings,
    WaitAnswer, WorkflowContext,
};
use horsies_test_support::database::TestDatabase;
use serde::{Deserialize, Serialize};

/// The end of a step as one text: `COMPLETED|<output>`, the declared code, or the code and the detail of the reason.
fn described<T: std::fmt::Display, E: HorsiesError>(outcome: &Result<T, StepError<E>>) -> String {
    match outcome {
        Ok(output) => format!("COMPLETED|{output}"),
        Err(StepError::Failed(error)) => error.code().to_owned(),
        Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
            StepEndReason::BuiltInFailure(reason) => format!(
                "{}|{}",
                reason.code.text(),
                reason.detail.clone().unwrap_or_default()
            ),
            StepEndReason::FailedOutcomeReturned(reason) => {
                format!("{}|{}", horsies::Reason::code(reason).text(), reason.detail)
            }
            StepEndReason::Cancelled(reason) => reason.code.text().to_owned(),
            StepEndReason::DeadlinePassed(reason) => reason.code.text().to_owned(),
        },
    }
}

/// A body that bounds a long statement by a timer of its own.
struct BoundedStatement;

impl DatabaseStepTask for BoundedStatement {
    const NAME: &'static str = "statements_bounded";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(tx: &mut CallerTransaction<'_>, _input: String) -> Result<String, NoError> {
        let started = Instant::now();
        let bounded = tokio::time::timeout(
            Duration::from_millis(200),
            tx.connection().execute("SELECT pg_sleep(3)", &[]),
        )
        .await;
        let passed = started.elapsed();
        Ok(format!(
            "timer fired: {}, before the statement ended: {}",
            bounded.is_err(),
            passed < Duration::from_secs(2)
        ))
    }
}

/// A body that drops two statements: the first one had started, and the second one waits behind it when the body ends.
struct DropsStatements;

impl DatabaseStepTask for DropsStatements {
    const NAME: &'static str = "statements_dropped";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(tx: &mut CallerTransaction<'_>, _input: String) -> Result<String, NoError> {
        let mut dropped = Vec::new();
        for statement in [
            "INSERT INTO seats SELECT 2 FROM pg_sleep(2)",
            "INSERT INTO seats VALUES (3)",
        ] {
            let bounded = tokio::time::timeout(
                Duration::from_millis(200),
                tx.connection().execute(statement, &[]),
            );
            dropped.push(bounded.await.is_err());
        }
        Ok(format!("dropped: {dropped:?}"))
    }
}

/// A body that counts its own steps beside a statement.
struct WorkBesideStatement;

impl DatabaseStepTask for WorkBesideStatement {
    const NAME: &'static str = "statements_work_beside";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(tx: &mut CallerTransaction<'_>, _input: String) -> Result<String, NoError> {
        let started = Instant::now();
        let statement = tx.connection().execute("SELECT pg_sleep(2)", &[]);
        let beside = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            started.elapsed()
        };
        let (slept, beside_ended_after) = tokio::join!(statement, beside);
        let _count = slept.expect("the statement runs");
        Ok(format!(
            "the work beside the statement ended before it: {}",
            beside_ended_after < Duration::from_secs(1)
        ))
    }
}

#[derive(Debug, Clone, PartialEq, HorsiesError, Serialize, Deserialize)]
enum SeatError {
    #[horsies(code = "SEAT_TAKEN")]
    SeatTaken,
}

/// Takes the row of a seat with `NOWAIT`: a held row is the declared answer `SEAT_TAKEN`.
async fn seat_reserved(tx: &mut CallerTransaction<'_>) -> Result<String, SeatError> {
    match tx
        .connection()
        .query("SELECT id FROM seats WHERE id = 1 FOR UPDATE NOWAIT", &[])
        .await
    {
        Ok(_rows) => Ok("reserved".to_owned()),
        Err(refused) if refused.sqlstate == "55P03" => Err(SeatError::SeatTaken),
        Err(other) => panic!("the seat statement failed: {other:?}"),
    }
}

/// The step's own timeout is the bound of its statements (it is below the time limit of a wake-up).
struct ReserveSeat;

impl DatabaseStepTask for ReserveSeat {
    const NAME: &'static str = "statements_reserve_seat";
    type Input = String;
    type Output = String;
    type Error = SeatError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(20)).retry(Retry::none())
    }
    async fn run(tx: &mut CallerTransaction<'_>, _input: String) -> Result<String, SeatError> {
        seat_reserved(tx).await
    }
}

/// The time limit of the wake-up is the bound of its statements (the step's own timeout is above it).
struct ReserveSeatWithLongTimeout;

impl DatabaseStepTask for ReserveSeatWithLongTimeout {
    const NAME: &'static str = "statements_reserve_seat_long";
    type Input = String;
    type Output = String;
    type Error = SeatError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(3_600)).retry(Retry::none())
    }
    async fn run(tx: &mut CallerTransaction<'_>, _input: String) -> Result<String, SeatError> {
        seat_reserved(tx).await
    }
}

/// A body whose one statement runs past the timeout of the step. The failure of the statement leaves the body as a
/// panic for `"panics"`, and as the declared error for any other input.
struct RunPastTimeout;

impl DatabaseStepTask for RunPastTimeout {
    const NAME: &'static str = "statements_run_past_timeout";
    type Input = String;
    type Output = String;
    type Error = SeatError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(1)).retry(Retry::none())
    }
    async fn run(tx: &mut CallerTransaction<'_>, input: String) -> Result<String, SeatError> {
        let slept = tx.connection().execute("SELECT pg_sleep(30)", &[]).await;
        match (input.as_str(), slept) {
            (_, Ok(count)) => Ok(format!("slept {count}")),
            ("panics", Err(refused)) => panic!("the statement failed: {refused:?}"),
            (_, Err(_refused)) => Err(SeatError::SeatTaken),
        }
    }
}

/// How many steps a test of the timeout runs: the server and the core count the same time, and either of them can be
/// first, so one step does not show the case.
const TIMED_STEPS: u32 = 12;

/// The input of [`Flow`]: which step runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Step {
    Bounded,
    Dropped,
    Beside,
    Reserve,
    ReserveLong,
    PastTimeout,
    Columns,
}

/// A query of one column of each type that a statement answers, with the text of its value.
const READ_COLUMNS: [(&str, &str); 14] = [
    ("SELECT true", "true"),
    ("SELECT 7::int2", "7"),
    ("SELECT 7::int4", "7"),
    ("SELECT 9007199254740993::int8", "9007199254740993"),
    ("SELECT 'a b'::text", "a b"),
    ("SELECT 'v'::varchar", "v"),
    ("SELECT '\\x00ff'::bytea", "\\x00ff"),
    (
        "SELECT '00000000-0000-0000-0000-000000000007'::uuid",
        "00000000-0000-0000-0000-000000000007",
    ),
    (
        "SELECT TIMESTAMPTZ '2026-12-22 10:00:00.5+00'",
        "2026-12-22T10:00:00.500+00:00",
    ),
    ("SELECT ARRAY[1, 2]::int4[]", "{1,2}"),
    (
        "SELECT ARRAY['a,b', '', 'say \"x\"']::text[]",
        r#"{"a,b","","say \"x\""}"#,
    ),
    (
        "SELECT ARRAY['00000000-0000-0000-0000-000000000007']::uuid[]",
        "{00000000-0000-0000-0000-000000000007}",
    ),
    ("SELECT 12.50::numeric::text", "12.50"),
    ("SELECT '{\"a\": 1}'::jsonb::text", "{\"a\": 1}"),
];

/// A query of one column that a statement does not answer as text, with the PostgreSQL name of its type.
const UNREAD_COLUMNS: [(&str, &str); 7] = [
    ("SELECT 1.5::float8", "float8"),
    ("SELECT 12.50::numeric", "numeric"),
    ("SELECT DATE '2026-12-22'", "date"),
    ("SELECT '{}'::jsonb", "jsonb"),
    ("SELECT NULL::jsonb", "jsonb"),
    ("SELECT ARRAY[true]", "_bool"),
    ("SELECT ARRAY[1, NULL]::int4[]", "_int4"),
];

/// A body that reads each column of [`READ_COLUMNS`] and of [`UNREAD_COLUMNS`], and a NULL. Its output names each
/// answer that differs from the expected one, so it is empty when all are as expected.
struct ReadColumns;

impl DatabaseStepTask for ReadColumns {
    const NAME: &'static str = "statements_read_columns";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(20)).retry(Retry::none())
    }
    async fn run(tx: &mut CallerTransaction<'_>, _input: String) -> Result<String, NoError> {
        let mut others = Vec::new();
        for (sql, text) in READ_COLUMNS {
            match tx.connection().query(sql, &[]).await {
                Ok(rows) if rows == vec![vec![Some(text.to_owned())]] => {}
                other => others.push(format!("{sql}: {other:?}")),
            }
        }
        match tx.connection().query("SELECT NULL::int4", &[]).await {
            Ok(rows) if rows == vec![vec![None]] => {}
            other => others.push(format!("NULL: {other:?}")),
        }
        for (sql, type_name) in UNREAD_COLUMNS {
            match tx.connection().query(sql, &[]).await {
                Err(unread)
                    if unread.message.contains(&format!("of type {type_name} "))
                        && unread.message.contains("`column::text`") => {}
                other => others.push(format!("{sql}: {other:?}")),
            }
        }
        Ok(others.join("\n"))
    }
}

struct Flow;

#[horsies::workflow]
impl DurableFunction for Flow {
    const NAME: &'static str = "statements_flow";
    const VERSION: u16 = 1;
    type Input = Step;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: Step) -> Result<String, RunStop<NoError>> {
        let text = "x".to_owned();
        Ok(match input {
            Step::Bounded => described(&ctx.run_database_step(BoundedStatement::call(text)).await),
            Step::Dropped => described(&ctx.run_database_step(DropsStatements::call(text)).await),
            Step::Beside => {
                described(&ctx.run_database_step(WorkBesideStatement::call(text)).await)
            }
            Step::Reserve => described(&ctx.run_database_step(ReserveSeat::call(text)).await),
            Step::ReserveLong => described(
                &ctx.run_database_step(ReserveSeatWithLongTimeout::call(text))
                    .await,
            ),
            Step::PastTimeout => {
                let mut ends = Vec::new();
                for number in 0..TIMED_STEPS {
                    let how = if number % 2 == 0 {
                        "panics"
                    } else {
                        "declares"
                    };
                    let end = ctx
                        .run_database_step(RunPastTimeout::call(how.to_owned()))
                        .await;
                    let end = described(&end);
                    let code = end.split('|').next().unwrap_or_default();
                    ends.push(format!("{how}: {code}"));
                }
                ends.join(", ")
            }
            Step::Columns => described(&ctx.run_database_step(ReadColumns::call(text)).await),
        })
    }
}

fn definitions() -> Definitions {
    Definitions::new()
        .database_step_task::<BoundedStatement>()
        .database_step_task::<DropsStatements>()
        .database_step_task::<WorkBesideStatement>()
        .database_step_task::<ReserveSeat>()
        .database_step_task::<ReserveSeatWithLongTimeout>()
        .database_step_task::<RunPastTimeout>()
        .database_step_task::<ReadColumns>()
        .durable_function::<Flow>()
}

/// Runs [`Flow`] with `step` on `database` and gives how the step ended.
async fn step_end(database: &TestDatabase, step: Step) -> String {
    let answer: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = match runtime.app().start(Flow::call(step)).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start commits: {other:?}"),
            };
            match runtime.run_until_idle(100).await {
                Ok(_steps) => {}
                Err(reason) => return Ok(format!("the engine stopped: {reason}")),
            }
            Ok(
                match runtime.app().wait(&run, Duration::from_secs(5)).await {
                    Ok(WaitAnswer::Completed(end)) => end,
                    Ok(WaitAnswer::StillOpen(open)) => format!("the run is still open: {open:?}"),
                    Err(error) => format!("the run did not complete: {error:?}"),
                },
            )
        },
    )
    .await;
    answer.expect("the test runtime opens and closes")
}

/// A table `seats` with the seat 1.
async fn seats(database: &TestDatabase) {
    database
        .connect()
        .await
        .batch_execute("CREATE TABLE seats (id int PRIMARY KEY); INSERT INTO seats VALUES (1)")
        .await
        .expect("the seats table");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timer_of_the_body_around_a_statement_fires_while_the_statement_runs() {
    let database = TestDatabase::create().await;
    assert_eq!(
        step_end(&database, Step::Bounded).await,
        "COMPLETED|timer fired: true, before the statement ended: true"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_statement_that_had_started_commits_with_the_step_and_one_that_had_not_does_not_run()
 {
    let database = TestDatabase::create().await;
    seats(&database).await;
    assert_eq!(
        step_end(&database, Step::Dropped).await,
        "COMPLETED|dropped: [true, true]"
    );
    let rows = database
        .connect()
        .await
        .query("SELECT id FROM seats ORDER BY id", &[])
        .await
        .expect("read the seats");
    let ids: Vec<i32> = rows.iter().map(|row| row.get(0)).collect();
    assert_eq!(ids, vec![1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_work_of_a_body_beside_a_statement_goes_on_while_the_statement_runs() {
    let database = TestDatabase::create().await;
    assert_eq!(
        step_end(&database, Step::Beside).await,
        "COMPLETED|the work beside the statement ended before it: true"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_answers_a_refused_lock_with_its_declared_error_ends_with_that_error() {
    for step in [Step::Reserve, Step::ReserveLong] {
        let database = TestDatabase::create().await;
        seats(&database).await;
        let mut other_session = database.connect().await;
        let holder = other_session.transaction().await.expect("begin");
        let _held = holder
            .query("SELECT id FROM seats WHERE id = 1 FOR UPDATE", &[])
            .await
            .expect("the seat is held");
        assert_eq!(
            step_end(&database, step).await,
            "SEAT_TAKEN",
            "the step {step:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_step_whose_statement_runs_past_the_timeout_of_the_step_ends_with_task_timeout() {
    let database = TestDatabase::create().await;
    let ends = step_end(&database, Step::PastTimeout).await;
    let codes: Vec<&str> = ends
        .split(", ")
        .filter_map(|end| end.split_once(": ").map(|(_how, code)| code))
        .collect();
    assert_eq!(codes, vec!["TASK_TIMEOUT"; TIMED_STEPS as usize], "{ends}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_answers_the_text_of_each_listed_column_type_and_refuses_the_others() {
    let database = TestDatabase::create().await;
    assert_eq!(step_end(&database, Step::Columns).await, "COMPLETED|");
}
