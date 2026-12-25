//! Tests of the session of the connection that ran a database step: what the SQL of a body sets
//! for the session ends with the step, and it costs no message more. Each test runs the engine on
//! PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::Arc;

use super::claim_fence_tests::database_target;
use super::database_step::engine_session_sql;
use super::step_attempt_tests::long_wake_up;
use super::tests::DurableFixture;
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::handle_for_test_url;
use crate::db::{CheckoutClass, CorePool, SessionSetup, TypedStatement};

/// Each setting that the session holds with another value than its default, the two users, and the
/// server process. A `SET LOCAL` after a `RESET ALL` in one transaction leaves the default value,
/// but `pg_settings` then names the session as its source, so the source alone says too much.
static READ_SESSION: TypedStatement = TypedStatement::new(
    "test_read_session",
    "SELECT concat_ws(' ', session_user, current_user, \
                nullif(current_setting('test.of_the_body', true), ''), \
                (SELECT string_agg(name || '=' || setting, ' ' ORDER BY name) \
                 FROM pg_settings WHERE source = 'session' \
                     AND setting IS DISTINCT FROM reset_val)) AS session, \
            pg_backend_pid() AS pid",
    &[],
);

/// Statements of a body that change the session: no `SET LOCAL` among them. The last one stands
/// after `RESET ALL`, so the session keeps values of its own and none of the core's.
const CHANGES_OF_THE_SESSION: [&str; 5] = [
    "SELECT set_config('work_mem', '1MB', false)",
    "SET SESSION AUTHORIZATION pg_monitor",
    "RESET ALL",
    "SET statement_timeout = '7s'",
    "SET test.of_the_body = 'left'",
];

/// How the body of the step ends.
#[derive(Debug, Clone, Copy)]
enum BodyEnds {
    Returns,
    Raises,
}

/// A session of the step pool: its settings and users as one text, and its server process.
#[derive(Debug, PartialEq, Eq)]
struct SessionRead {
    session: String,
    pid: i32,
}

/// Reads the one session of `steps`.
async fn session_of(steps: &CorePool) -> SessionRead {
    let deadline = steps.caller_work_deadline();
    let mut connection = steps
        .checkout(CheckoutClass::Batch)
        .await
        .expect("the only connection of the steps");
    let rows = connection
        .query(&READ_SESSION.bind().finish(), deadline)
        .await
        .expect("read the session");
    let row = rows.first().expect("one row");
    SessionRead {
        session: row.get("session"),
        pid: row.get("pid"),
    }
}

/// What one step left: the session before and after it, and how often each statement was sent.
struct StepRun {
    before: SessionRead,
    after: SessionRead,
    sent: BTreeMap<&'static str, u64>,
}

/// Runs one step on a pool of one connection. Its body runs `statements` and ends as `ends` says.
async fn step_with(statements: &'static [&'static str], ends: BodyEnds) -> StepRun {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let steps = Arc::new(
        handle_for_test_url(fx.db.url())
            .database_step_pool(NonZeroU32::MIN, false)
            .expect("the settings of a test database are accepted"),
    );
    let before = session_of(&steps).await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&steps),
        ..database_target(&fx)
    };
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = long_wake_up(&fx);
    let sent_before = steps.sent_by_name().so_far();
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
                        Box::pin(async move {
                            for sql in statements {
                                let _rows = tx.query_sql("of_the_body", sql, &[], &[]).await?;
                            }
                            match ends {
                                BodyEnds::Returns => Ok(b"\"done\"".to_vec()),
                                BodyEnds::Raises => {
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
    let sent = steps.sent_by_name().since(&sent_before);
    StepRun {
        before,
        after: session_of(&steps).await,
        sent,
    }
}

/// The next unit of work on the connection of a step has the session of the core: no setting, no
/// user and no value of the body is left, whether the body returned or raised.
#[tokio::test]
async fn what_a_body_sets_for_the_session_ends_with_its_step() {
    for ends in [BodyEnds::Returns, BodyEnds::Raises] {
        let run = step_with(&CHANGES_OF_THE_SESSION, ends).await;
        assert!(
            run.before.session.contains("enable_seqscan=off"),
            "the session of the core: {:?}",
            run.before
        );
        assert_eq!(run.after, run.before, "{ends:?}");
        assert_eq!(
            run.sent.get("of_the_body"),
            Some(&5),
            "{ends:?}: each statement of the body ran"
        );
    }
}

/// The session comes back in the script that each step sends after its body: one script and one
/// commit, and the same statements as a step whose body sets nothing.
#[tokio::test]
async fn the_session_comes_back_with_no_message_more() {
    let sets_nothing = step_with(&[], BodyEnds::Returns).await;
    let mut changes = step_with(&CHANGES_OF_THE_SESSION, BodyEnds::Returns).await;
    let of_the_body = changes.sent.remove("of_the_body");
    assert_eq!(of_the_body, Some(5));
    assert_eq!(changes.sent, sets_nothing.sent);
    for name in ["begin", "durable_db_step_restore_engine_session", "commit"] {
        assert_eq!(sets_nothing.sent.get(name), Some(&1), "{name}");
    }
}

/// Behind PgBouncer in transaction mode the server session belongs to every client, so the
/// script sets nothing for the session.
#[test]
fn the_script_of_a_shared_server_session_sets_no_session_setting() {
    let shared = engine_session_sql(&SessionSetup::SharedSession);
    assert!(!shared.contains("RESET ALL"), "{shared}");
    for statement in shared.split("; ") {
        assert!(
            statement == "RESET ROLE" || statement.starts_with("SET LOCAL "),
            "{statement}"
        );
    }
    let kept = engine_session_sql(&SessionSetup::Ran("SET jit = off".into()));
    assert!(kept.contains("RESET ALL; SET jit = off; "), "{kept}");
}
