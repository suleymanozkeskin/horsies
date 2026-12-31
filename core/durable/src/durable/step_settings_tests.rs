//! Tests of the planner settings and the search path of a database step: the SQL of its body runs with
//! the values of the server, and the statements of the engine with those of the
//! core. Each test runs the engine on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU32;
use std::sync::Arc;

use super::claim_fence_tests::database_target;
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::long_wake_up;
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::pools::handle_for_test_url;

/// The settings as one text; the search path stands last.
const READ_SETTINGS: &str = "concat_ws(' ', current_setting('jit'), \
     current_setting('plan_cache_mode'), current_setting('enable_seqscan'), \
     current_setting('enable_bitmapscan'), current_setting('search_path'))";

/// The settings of the test database: `plan_cache_mode` and the search path are choices of the
/// database, the others have the default of PostgreSQL.
const OF_THE_SERVER: &str = "on force_custom_plan on on app_data, public";
const OF_THE_CORE: &str = "off force_generic_plan off off perennial, pg_temp";

/// How the body of the step ends.
#[derive(Debug, Clone, Copy)]
enum BodyEnds {
    Returns,
    /// It sets a value of its own and raises, so the step rolls back to its
    /// savepoint before the engine writes the failure.
    SetsAValueAndRaises,
}

/// Lets the write of each step outcome record the settings that it runs with, and
/// gives the database a choice of its own for `plan_cache_mode` and the search path. The table
/// `orders` of the user is in a schema of that path; a deferred trigger on it, which runs after
/// the body, writes to a table that it names without a schema.
async fn probe_the_settings(fx: &DurableFixture) {
    fx.db
        .client()
        .batch_execute(&format!(
            "CREATE SCHEMA app_data; CREATE TABLE app_data.orders (id int); \
             INSERT INTO app_data.orders VALUES (7); \
             CREATE TABLE app_data.order_notes (id int); \
             CREATE FUNCTION app_data.note_order() RETURNS trigger LANGUAGE plpgsql AS $f$ \
             BEGIN INSERT INTO order_notes VALUES (NEW.id); RETURN NULL; END $f$; \
             CREATE CONSTRAINT TRIGGER note_order_at_the_end AFTER INSERT ON app_data.orders \
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app_data.note_order(); \
             CREATE TABLE settings_probe (seen text); \
             CREATE FUNCTION settings_probe_write() RETURNS trigger LANGUAGE plpgsql AS $f$ \
             BEGIN INSERT INTO public.settings_probe VALUES ({READ_SETTINGS}); RETURN NEW; END $f$; \
             CREATE TRIGGER settings_probe_at_the_outcome \
             BEFORE INSERT ON perennial.perennial_workflow_run_steps \
             FOR EACH ROW WHEN (NEW.state IN (4, 5)) EXECUTE FUNCTION settings_probe_write(); \
             DO $d$ BEGIN \
             EXECUTE format('ALTER DATABASE %I SET plan_cache_mode = force_custom_plan', \
                 current_database()); \
             EXECUTE format('ALTER DATABASE %I SET search_path = app_data, public', \
                 current_database()); END $d$"
        ))
        .await
        .expect("the probe of the settings");
}

/// The deferred trigger of the user wrote its note when the body returned, and none when the step
/// rolled back.
async fn assert_the_deferred_trigger_ran(fx: &DurableFixture, ends: BodyEnds) {
    let noted: i64 = fx
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM app_data.order_notes WHERE id = 8",
            &[],
        )
        .await
        .expect("read the notes of the trigger")
        .get(0);
    let expected = match ends {
        BodyEnds::Returns => 1,
        BodyEnds::SetsAValueAndRaises => 0,
    };
    assert_eq!(
        noted, expected,
        "{ends:?}: the deferred trigger of the user"
    );
}

/// The body of the step: it sends the settings that it reads to `seen`, and ends as `ends` says.
async fn body_of_the_step(
    tx: &mut DatabaseStepTx<'_, '_>,
    ends: BodyEnds,
    seen: &tokio::sync::mpsc::UnboundedSender<String>,
) -> Result<Vec<u8>, DatabaseStepBodyError> {
    // the table has no schema here, as a user writes it
    let sql = format!("SELECT {READ_SETTINGS} FROM orders WHERE id = 7");
    let rows = tx.query_sql("read_settings", &sql, &[], &[]).await?;
    let text: String = rows.rows.first().expect("one row").get(0);
    seen.send(text).expect("the test reads");
    match ends {
        BodyEnds::Returns => {
            tx.execute_sql("send_an_order", "INSERT INTO orders VALUES (8)", &[], &[])
                .await?;
            Ok(b"\"done\"".to_vec())
        }
        BodyEnds::SetsAValueAndRaises => {
            tx.execute_sql("set_a_value", "SET LOCAL jit = on", &[], &[])
                .await?;
            Err(DatabaseStepBodyError::Unhandled("raised".to_owned()))
        }
    }
}

/// Runs one database step whose body reads its settings. Gives what the body
/// read, and what the write of the step's outcome read.
async fn settings_of_a_step(ends: BodyEnds) -> (Vec<String>, String) {
    let fx = DurableFixture::new().await;
    probe_the_settings(&fx).await;
    let _run = fx.start_parent(b"{}").await;
    // Its connection opens after the choice of the database.
    let steps = handle_for_test_url(fx.db.url())
        .database_step_pool(NonZeroU32::MIN, false)
        .expect("the settings of a test database are accepted");
    let target = DatabaseStepTarget {
        pool: Arc::new(steps),
        ..database_target(&fx)
    };
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (seen, mut read) = tokio::sync::mpsc::unbounded_channel::<String>();
    let options = long_wake_up(&fx);
    let ended = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| {
            Box::pin(async move {
                let config = DatabaseStepConfig::default();
                let _step = ctx
                    .database_step(&target, "work.db", b"{}".to_vec(), config, &[], |mut tx| {
                        let seen = seen.clone();
                        Box::pin(async move { body_of_the_step(&mut tx, ends, &seen).await })
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await;
    assert!(ended.is_ok(), "{ends:?}: {ended:?}");
    let mut of_the_body = Vec::new();
    while let Ok(text) = read.try_recv() {
        of_the_body.push(text);
    }
    let at_the_end: String = fx
        .db
        .client()
        .query_one("SELECT string_agg(seen, ',') FROM settings_probe", &[])
        .await
        .expect("read the probe")
        .get(0);
    assert_the_deferred_trigger_ran(&fx, ends).await;
    (of_the_body, at_the_end)
}

/// The SQL of a body never inherits a planner setting of the core: it runs with
/// the values of the server, a choice of the database included. The engine writes
/// the end of the step with its own values, whatever the body did.
#[tokio::test]
async fn the_body_of_a_database_step_has_the_settings_of_the_server_and_its_end_those_of_the_core()
{
    for ends in [BodyEnds::Returns, BodyEnds::SetsAValueAndRaises] {
        let (of_the_body, at_the_end) = settings_of_a_step(ends).await;
        assert_eq!(of_the_body, [OF_THE_SERVER], "{ends:?}: the body");
        assert_eq!(at_the_end, OF_THE_CORE, "{ends:?}: the end of the step");
    }
}

/// The limits that the body of a step reads: of a statement, of a wait for a lock, and of the
/// code between two statements.
const READ_LIMITS: &str = "SELECT concat_ws(' ', current_setting('statement_timeout'), \
     current_setting('lock_timeout'), current_setting('idle_in_transaction_session_timeout'))";

/// The session of a step has a bound for an idle transaction, and the code of a body may take
/// longer than it: the body gets its own bound, above its budget, so the watchdog ends it first. A
/// shorter value of the server stays.
#[tokio::test]
async fn the_code_of_a_body_may_run_for_its_whole_budget_between_two_statements() {
    assert_eq!(
        limits_of_a_body("0").await,
        "3s 3s 13s",
        "the budget of 3 s for a statement and a lock, and 10 s more for the code"
    );
    assert_eq!(limits_of_a_body("1h").await, "3s 3s 13s", "a longer one");
    assert_eq!(
        limits_of_a_body("5s").await,
        "3s 3s 5s",
        "the shorter value of the server stays"
    );
}

/// What the body of a step with a budget of 3 s reads, on a database whose sessions have
/// `server` as their bound of an idle transaction.
async fn limits_of_a_body(server: &str) -> String {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute(&format!(
            "DO $d$ BEGIN EXECUTE format( \
                 'ALTER DATABASE %I SET idle_in_transaction_session_timeout = %L', \
                 current_database(), '{server}'); END $d$"
        ))
        .await
        .expect("the value of the server");
    let _run = fx.start_parent(b"{}").await;
    // Its connection opens after the choice of the database.
    let steps = handle_for_test_url(fx.db.url())
        .database_step_pool(NonZeroU32::MIN, false)
        .expect("the settings of a test database are accepted");
    let target = DatabaseStepTarget {
        pool: Arc::new(steps),
        ..database_target(&fx)
    };
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (seen, mut read) = tokio::sync::mpsc::unbounded_channel::<String>();
    let options = long_wake_up(&fx);
    let ended = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| {
            Box::pin(async move {
                let config = DatabaseStepConfig {
                    step_timeout: Some(std::time::Duration::from_secs(3)),
                    ..DatabaseStepConfig::default()
                };
                let _step = ctx
                    .database_step(&target, "work.db", b"{}".to_vec(), config, &[], |mut tx| {
                        let seen = seen.clone();
                        Box::pin(async move {
                            let rows = tx.query_sql("read_limits", READ_LIMITS, &[], &[]).await?;
                            let limits: String = rows.rows.first().expect("one row").get(0);
                            seen.send(limits).expect("the test reads");
                            Ok(b"\"done\"".to_vec())
                        })
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await;
    assert!(ended.is_ok(), "{ended:?}");
    read.try_recv().expect("the limits of the body")
}

/// Which object each name without a schema means on the session that runs it, and whether that is
/// the one of Perennial.
static NAMES_ON_THE_SESSION: TypedStatement = TypedStatement::new(
    "test_names_on_the_session",
    "SELECT 'perennial_owe_notice(text, text)'::regprocedure \
                = 'perennial.perennial_owe_notice(text, text)'::regprocedure AS own_function, \
            'perennial_notice_outbox'::regclass \
                = 'perennial.perennial_notice_outbox'::regclass AS own_table",
    &[],
);

/// A function and a table of the user have the names of Perennial, in a schema that the database
/// puts first. On a session of the core the names mean the ones of Perennial, also with a
/// temporary table of that name.
#[tokio::test]
async fn an_object_of_the_user_takes_no_place_of_a_perennial_one_on_a_session_of_the_core() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute(
            "CREATE SCHEMA app_data; \
             CREATE FUNCTION app_data.perennial_owe_notice(text, text) RETURNS void \
                 LANGUAGE sql AS 'SELECT'; \
             CREATE TABLE app_data.perennial_notice_outbox (id int); \
             DO $d$ BEGIN \
             EXECUTE format('ALTER DATABASE %I SET search_path = app_data, public', \
                 current_database()); END $d$",
        )
        .await
        .expect("objects of the user with names of Perennial");
    // Its connection opens after the choice of the database.
    let sessions = handle_for_test_url(fx.db.url())
        .database_step_pool(NonZeroU32::MIN, false)
        .expect("the settings of a test database are accepted");
    let deadline = sessions.caller_work_deadline();
    let mut session = checkout_batch(&sessions, &NAMES_ON_THE_SESSION, deadline)
        .await
        .expect("a session of the core");
    let mut tx = session
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let _temporary = tx
        .execute_unnamed(
            "test_temporary_table",
            "CREATE TEMP TABLE perennial_notice_outbox (id int)",
            &[],
            &[],
            deadline,
        )
        .await
        .expect("a temporary table with a name of Perennial");
    let rows = tx
        .query(&NAMES_ON_THE_SESSION.bind().finish(), deadline)
        .await
        .expect("read the names");
    let row = rows.first().expect("one row");
    let of_perennial: (bool, bool) = (row.get("own_function"), row.get("own_table"));
    assert_eq!(of_perennial, (true, true));
}
