//! How often the sessions of a scenario database called an SQL function of Perennial.
//!
//! A write that Perennial refuses changes no row, so no read of the API shows that a worker sent it. PostgreSQL counts the
//! calls of functions (`track_functions`), so a scenario can wait until the write ran before it asserts that nothing
//! changed.

use crate::ledger;

/// From now on each new session of the scenario database counts its calls. A session that is open already does not.
pub async fn count_calls_of_new_sessions(url: &str) {
    let client = ledger::connect(url)
        .await
        .expect("connect to the scenario database");
    client
        .batch_execute(
            "DO $$ BEGIN \
             EXECUTE format('ALTER DATABASE %I SET track_functions = %L', current_database(), 'pl'); \
             END $$",
        )
        .await
        .expect("count the calls of new sessions");
}

/// The counted calls of the function `name`. A session adds its calls at its end, or after some seconds idle.
pub async fn counted_calls(url: &str, name: &str) -> i64 {
    let client = ledger::connect(url)
        .await
        .expect("connect to the scenario database");
    client
        .query_one(
            "SELECT coalesce(sum(calls), 0)::bigint FROM pg_stat_user_functions \
             WHERE schemaname = 'perennial' AND funcname = $1::text",
            &[&name],
        )
        .await
        .expect("read the counted calls")
        .get(0)
}
