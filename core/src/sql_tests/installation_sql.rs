//! The installation id of the baseline: the single-session cases
//! (`cases/installation_cases.sql`), and two resets of one id from two
//! sessions: the second waits for the first and answers `CURRENT_DIFFERS`
//! with the id that the first wrote.

use std::time::Duration;

use uuid::Uuid;

use super::harness::{describe, BaselineDatabase, Session};

const CASES_SQL: &str = include_str!("cases/installation_cases.sql");

/// The stored id.
const STORED_ID_SQL: &str = "SELECT installation_id FROM perennial.perennial_installation";

/// One reset of `$1`: the outcome and the returned id.
const RESET_SQL: &str =
    "SELECT outcome, installation_id FROM perennial.perennial_reset_installation($1)";

/// Polls of the waiting session's wait event before the test fails.
const LOCK_WAIT_POLLS: u32 = 200;

const LOCK_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Bound on the second reset after the first committed.
const CONTENDER_TIMEOUT: Duration = Duration::from_secs(10);

const WAIT_EVENT_SQL: &str = "SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1";

/// A failed case raises with its label, which fails this test with the case
/// in the error.
#[tokio::test]
async fn single_session_cases() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    session
        .run_script_rolled_back("installation_cases.sql", CASES_SQL)
        .await;
}

/// Waits until the backend `pid` waits on a lock.
///
/// # Panics
///
/// When the session does not wait within [`LOCK_WAIT_POLLS`] reads.
async fn wait_until_blocked(observer: &Session, pid: i32) {
    for _ in 0..LOCK_WAIT_POLLS {
        let row = observer
            .client()
            .query_opt(WAIT_EVENT_SQL, &[&pid])
            .await
            .unwrap_or_else(|error| panic!("read the wait event: {}", describe(&error)));
        if row.is_some_and(|row| row.get::<_, Option<&str>>(0) == Some("Lock")) {
            return;
        }
        tokio::time::sleep(LOCK_WAIT_POLL_INTERVAL).await;
    }
    panic!("session {pid} never waited on a lock");
}

/// The outcome and the id of one reset of `current` on `session`.
async fn reset(session: &Session, current: Uuid) -> (String, Option<Uuid>) {
    let row = session
        .client()
        .query_one(RESET_SQL, &[&current])
        .await
        .unwrap_or_else(|error| panic!("reset the installation: {}", describe(&error)));
    (row.get(0), row.get(1))
}

/// Two sessions reset the same stored id. The first holds the row lock in an
/// open transaction; the second waits for it, then reads the id that the
/// first committed and answers `CURRENT_DIFFERS`. One id is reset once.
#[tokio::test]
async fn the_second_of_two_resets_of_one_id_waits_and_answers_current_differs() {
    let database = BaselineDatabase::create(&[]).await;
    let (first, second, observer) = (
        database.session().await,
        database.session().await,
        database.session().await,
    );
    let stored: Uuid = observer
        .client()
        .query_one(STORED_ID_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the stored id: {}", describe(&error)))
        .get(0);

    first.run_script("BEGIN", "BEGIN").await;
    let (outcome, new_id) = reset(&first, stored).await;
    assert_eq!(outcome, "RESET");
    let new_id = new_id.expect("RESET returns the new id");
    assert_ne!(new_id, stored);

    let contender = reset(&second, stored);
    let commit_after_wait = async {
        wait_until_blocked(&observer, second.backend_pid()).await;
        first.run_script("COMMIT", "COMMIT").await;
    };
    let (answer, ()) = tokio::join!(
        async {
            tokio::time::timeout(CONTENDER_TIMEOUT, contender)
                .await
                .expect("the second reset ends after the first committed")
        },
        commit_after_wait,
    );

    assert_eq!(answer, ("CURRENT_DIFFERS".to_owned(), Some(new_id)));
    let after: Uuid = observer
        .client()
        .query_one(STORED_ID_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the stored id: {}", describe(&error)))
        .get(0);
    assert_eq!(after, new_id);
}
