//! What the listener of a test process listens to, as the server sees it,
//! for tests in which a notice must wake a wait.

use std::time::Duration;

use tokio_postgres::Client;

/// The longest wait for the `LISTEN` of a wait that a test started.
const LISTEN_WAIT: Duration = Duration::from_secs(20);

/// The pause between two reads of the server's sessions.
const POLL: Duration = Duration::from_millis(10);

/// The time for the one read that a wait makes after its `LISTEN`. The
/// server cannot show that this read ended.
const READ_AFTER_LISTEN: Duration = Duration::from_millis(150);

/// The last statement of the listener's session on the database of `client`:
/// the session whose last statement is a `LISTEN` or an `UNLISTEN`.
pub(crate) async fn last_listen_statement(client: &Client) -> Option<String> {
    client
        .query_opt(
            "SELECT query FROM pg_stat_activity \
             WHERE datname = current_database() AND (query LIKE 'LISTEN %' OR query LIKE 'UNLISTEN %') \
             ORDER BY backend_start DESC LIMIT 1",
            &[],
        )
        .await
        .expect("read the sessions of the server")
        .map(|row| row.get(0))
}

/// Waits until a wait that the test started listens on the database at `url`
/// and had the time for its read after the `LISTEN`: then only a notice or
/// its next slice wakes it.
///
/// # Panics
///
/// When no session listens within [`LISTEN_WAIT`]: a notice could not wake
/// the wait, and the test would not see that.
pub(crate) async fn until_the_wait_listens(url: &str) {
    let observer = crate::db_test_support::databases::connect(url).await;
    let listens = async {
        while !last_listen_statement(&observer)
            .await
            .is_some_and(|statement| statement.starts_with("LISTEN "))
        {
            tokio::time::sleep(POLL).await;
        }
    };
    tokio::time::timeout(LISTEN_WAIT, listens)
        .await
        .unwrap_or_else(|_elapsed| panic!("no session listens within {LISTEN_WAIT:?}"));
    tokio::time::sleep(READ_AFTER_LISTEN).await;
}
