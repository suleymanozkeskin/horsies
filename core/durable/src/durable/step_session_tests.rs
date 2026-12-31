//! Tests of the session of the connection that ran a database step: what the SQL of a body sets
//! or locks for the session ends with the step, and it costs no message more. Each test runs the engine on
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
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::long_wake_up;
use perennial_core_db::db::{
    CheckoutClass, CorePool, CoreSettings, IsolationLevel, RollbackOutcome, SessionLocks,
    SessionSetup, TypedStatement,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::{
    handle_for_test_url, transaction_mode_core_pool_for_test_url,
};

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
            pg_backend_pid() AS pid, \
            (SELECT count(*) FROM pg_locks \
             WHERE locktype = 'advisory' AND pid = pg_backend_pid()) AS locks",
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
pub(super) enum BodyEnds {
    Returns,
    Raises,
}

/// A session of the step pool: its settings and users as one text, its server process, and how
/// many advisory locks it holds with no transaction open.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct SessionRead {
    session: String,
    pub(super) pid: i32,
    locks: i64,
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
        locks: row.get("locks"),
    }
}

/// What one step left: the session before and after it, and how often each statement was sent.
pub(super) struct StepRun {
    before: SessionRead,
    pub(super) after: SessionRead,
    pub(super) sent: BTreeMap<&'static str, u64>,
}

/// Runs one step on a pool of one connection that keeps its session. Its body runs `statements`
/// and ends as `ends` says.
async fn step_with(statements: &'static [&'static str], ends: BodyEnds) -> StepRun {
    let fx = DurableFixture::new().await;
    let steps = handle_for_test_url(fx.db.url())
        .database_step_pool(NonZeroU32::MIN, false)
        .expect("the settings of a test database are accepted");
    step_on(&fx, Arc::new(steps), statements, ends).await
}

/// As [`step_with`], on the pool `steps` of one connection.
pub(super) async fn step_on(
    fx: &DurableFixture,
    steps: Arc<CorePool>,
    statements: &'static [&'static str],
    ends: BodyEnds,
) -> StepRun {
    let _run = fx.start_parent(b"{}").await;
    let before = session_of(&steps).await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&steps),
        ..database_target(fx)
    };
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = long_wake_up(fx);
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

/// Statements of a body that change what a later statement of the engine relies on, for the
/// session.
pub(super) const WEAKENS_LATER_STATEMENTS: [&str; 7] = [
    "SET synchronous_commit = off",
    "SET client_min_messages = error",
    "SET default_transaction_isolation = 'repeatable read'",
    "SET default_transaction_read_only = on",
    "SET statement_timeout = '7s'",
    "SET lock_timeout = '6s'",
    "SET session_replication_role = replica",
];

/// Behind PgBouncer in transaction mode the next statement on the server session can be the
/// begin of an attempt of another worker. It has the values of the server for all that it
/// relies on, whether the body returned or raised.
#[tokio::test]
async fn no_setting_of_a_body_weakens_a_later_statement_on_a_shared_session() {
    for ends in [BodyEnds::Returns, BodyEnds::Raises] {
        let fx = DurableFixture::new().await;
        let shared = transaction_mode_core_pool_for_test_url(fx.db.url(), 1);
        let run = step_on(&fx, Arc::new(shared), &WEAKENS_LATER_STATEMENTS, ends).await;
        assert_eq!(run.sent.get("of_the_body"), Some(&7), "{ends:?}");
        assert_eq!(run.after, run.before, "{ends:?}: the same server session");
        for name in ["durable_db_step_restore_engine_session", "commit"] {
            assert_eq!(run.sent.get(name), Some(&1), "{ends:?}: {name}");
        }
    }
}

/// The statements after a body that changed the user of a shared session, and the next
/// client on it, run as the user of the pool.
#[tokio::test]
async fn a_body_that_changes_the_user_of_a_shared_session_changes_it_for_itself_only() {
    const CHANGES_THE_USER: [&str; 1] = ["SET SESSION AUTHORIZATION pg_monitor"];
    let fx = DurableFixture::new().await;
    let shared = transaction_mode_core_pool_for_test_url(fx.db.url(), 1);
    let run = step_on(&fx, Arc::new(shared), &CHANGES_THE_USER, BodyEnds::Returns).await;
    assert_eq!(run.sent.get("of_the_body"), Some(&1));
    assert_eq!(run.after, run.before);
}

/// A body takes an advisory lock for the session, twice, and does not give it back. The next unit
/// of work on the connection holds none, whether the body returned or raised.
#[tokio::test]
async fn a_session_lock_that_a_body_takes_is_gone_after_its_step() {
    const TAKES_A_LOCK_TWICE: [&str; 2] = ["SELECT pg_advisory_lock(918273645)"; 2];
    for ends in [BodyEnds::Returns, BodyEnds::Raises] {
        let run = step_with(&TAKES_A_LOCK_TWICE, ends).await;
        assert_eq!(run.sent.get("of_the_body"), Some(&2), "{ends:?}");
        assert_eq!(run.after.locks, 0, "{ends:?}");
        assert_eq!(run.after, run.before, "{ends:?}: the same session");
    }
}

/// A step that rolls its whole transaction back sends no script after the body. Its rollback
/// gives back the lock that the body took for the session. A rollback alone keeps it.
#[tokio::test]
async fn the_rollback_of_a_step_gives_back_a_session_lock_of_the_body() {
    let fx = DurableFixture::new().await;
    let steps = handle_for_test_url(fx.db.url())
        .database_step_pool(NonZeroU32::MIN, false)
        .expect("the settings of a test database are accepted");
    roll_back_with_a_session_lock(&steps, SessionLocks::Kept).await;
    assert_eq!(session_of(&steps).await.locks, 1, "a rollback alone");
    roll_back_with_a_session_lock(&steps, SessionLocks::Released).await;
    assert_eq!(session_of(&steps).await.locks, 0, "the rollback of a step");
}

/// Takes an advisory lock for the session in a transaction on the one session of `steps`, and
/// rolls back: alone, or as a step does.
async fn roll_back_with_a_session_lock(steps: &CorePool, at_the_rollback: SessionLocks) {
    let deadline = steps.caller_work_deadline();
    let mut connection = steps
        .checkout(CheckoutClass::Batch)
        .await
        .expect("the only connection of the steps");
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let _locked = tx
        .execute_unnamed(
            "test_session_lock",
            "SELECT pg_advisory_lock(918273645)",
            &[],
            &[],
            deadline,
        )
        .await
        .expect("take the lock");
    let ended = match at_the_rollback {
        SessionLocks::Kept => tx.rollback(deadline).await,
        SessionLocks::Released => tx.rollback_after_sql_of_the_user(deadline).await,
    };
    assert!(matches!(ended, RollbackOutcome::RolledBack), "{ended:?}");
}

/// The mode and the list of the permit returns that a transaction owes.
static READ_OWED_RETURNS: TypedStatement = TypedStatement::new(
    "test_read_owed_returns",
    "SELECT current_setting('perennial.permit_returns') AS mode, \
            current_setting('perennial.permit_returns_owed') AS owed",
    &[],
);

/// A permit return that the transaction owes is an entry of a list, and that list is a setting. The
/// script after the body resets the settings and keeps the list, for the commit command.
#[tokio::test]
async fn the_script_after_the_body_keeps_the_permit_returns_that_the_step_owes() {
    let fx = DurableFixture::new().await;
    let steps = handle_for_test_url(fx.db.url())
        .database_step_pool(NonZeroU32::MIN, false)
        .expect("the settings of a test database are accepted");
    let deadline = steps.caller_work_deadline();
    let mut connection = steps
        .checkout(CheckoutClass::Batch)
        .await
        .expect("the only connection of the steps");
    let mut tx = connection
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let _owed = tx
        .execute_unnamed(
            "test_owe_a_return",
            "SELECT set_config('perennial.permit_returns_owed', '1:2:3,', true)",
            &[],
            &[],
            deadline,
        )
        .await
        .expect("owe a return");
    let script = engine_session_sql(tx.session_setup());
    tx.run_script_text("test_script_after_the_body", &script, deadline)
        .await
        .expect("the script after the body");
    let rows = tx
        .query(&READ_OWED_RETURNS.bind().finish(), deadline)
        .await
        .expect("read the owed returns");
    let row = rows.first().expect("one row");
    let kept: (&str, &str) = (row.get("mode"), row.get("owed"));
    assert_eq!(kept, ("owed", "1:2:3,"));
    let ended = tx.rollback(deadline).await;
    assert!(matches!(ended, RollbackOutcome::RolledBack), "{ended:?}");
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
/// script gives no setting of the core to the session. It takes back the values that a later
/// statement relies on, and leaves those that the pooler gave the session.
#[test]
fn the_script_of_a_shared_server_session_sets_no_session_setting() {
    let shared = engine_session_sql(&SessionSetup::SharedSession(CoreSettings::Present));
    assert!(!shared.contains("RESET ALL"), "{shared}");
    assert!(!shared.contains("advisory"), "{shared}");
    for statement in shared.split("; ") {
        let is_known = statement.starts_with("RESET ")
            || statement.starts_with("SET LOCAL ")
            || statement.contains("set_config('session_replication_role'");
        assert!(is_known, "{statement}");
    }
    for of_the_pooler in [
        "jit",
        "plan_cache_mode",
        "enable_seqscan",
        "enable_bitmapscan",
        "search_path",
    ] {
        let reset = format!("RESET {of_the_pooler}");
        assert!(!shared.contains(&reset), "{shared}");
    }
    let kept = engine_session_sql(&SessionSetup::Ran("SET jit = off".into()));
    let released = "END $reset$; SELECT pg_catalog.pg_advisory_unlock_all(); SET jit = off; ";
    assert!(kept.contains(released), "{kept}");
}
