//! Tests of the planner settings of a database step: the SQL of its body runs with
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
use super::step_attempt_tests::long_wake_up;
use super::tests::DurableFixture;
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::handle_for_test_url;

/// The four settings as one text.
const READ_SETTINGS: &str = "concat_ws(' ', current_setting('jit'), \
     current_setting('plan_cache_mode'), current_setting('enable_seqscan'), \
     current_setting('enable_bitmapscan'))";

/// The settings of the test database: `plan_cache_mode` is a choice of the
/// database, the others have the default of PostgreSQL.
const OF_THE_SERVER: &str = "on force_custom_plan on on";
const OF_THE_CORE: &str = "off force_generic_plan off off";

/// How the body of the step ends.
#[derive(Debug, Clone, Copy)]
enum BodyEnds {
    Returns,
    /// It sets a value of its own and raises, so the step rolls back to its
    /// savepoint before the engine writes the failure.
    SetsAValueAndRaises,
}

/// Lets the write of each step outcome record the settings that it runs with, and
/// gives the database a choice of its own for `plan_cache_mode`.
async fn probe_the_settings(fx: &DurableFixture) {
    fx.db
        .client()
        .batch_execute(&format!(
            "CREATE TABLE settings_probe (seen text); \
             CREATE FUNCTION settings_probe_write() RETURNS trigger LANGUAGE plpgsql AS $f$ \
             BEGIN INSERT INTO public.settings_probe VALUES ({READ_SETTINGS}); RETURN NEW; END $f$; \
             CREATE TRIGGER settings_probe_at_the_outcome \
             BEFORE INSERT ON horsies.horsies_workflow_run_step_outcomes \
             FOR EACH ROW EXECUTE FUNCTION settings_probe_write(); \
             DO $d$ BEGIN EXECUTE format('ALTER DATABASE %I SET plan_cache_mode = force_custom_plan', \
             current_database()); END $d$"
        ))
        .await
        .expect("the probe of the settings");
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
                        Box::pin(async move {
                            let sql = format!("SELECT {READ_SETTINGS}");
                            let rows = tx.query_sql("read_settings", &sql, &[], &[]).await?;
                            let text: String = rows.rows.first().expect("one row").get(0);
                            seen.send(text).expect("the test reads");
                            match ends {
                                BodyEnds::Returns => Ok(b"\"done\"".to_vec()),
                                BodyEnds::SetsAValueAndRaises => {
                                    tx.execute_sql("set_a_value", "SET LOCAL jit = on", &[], &[])
                                        .await?;
                                    Err(DatabaseStepBodyError::Unhandled("raised".to_owned()))
                                }
                            }
                        })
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
