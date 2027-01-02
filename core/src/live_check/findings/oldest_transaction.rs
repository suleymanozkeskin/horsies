//! The oldest open transaction of the server of the Perennial database, a fact that
//! `check --live` prints. While a transaction that has written is open in any database of
//! the server, PostgreSQL does not mark the index entries of rows that ended after its
//! start, so each claim reads them again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use perennial_core_db::db::{CorePool, TypedStatement};
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, one_row, read_on, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;

/// The oldest open transaction of a client of the server, beside the one of the
/// reader. A role that is no member of `pg_read_all_stats` sees no start time of the
/// sessions of other roles, so its answer would not be the oldest one.
static OLDEST_OPEN_TRANSACTION: TypedStatement = TypedStatement::new(
    "check_live_oldest_open_transaction",
    "SELECT pg_catalog.pg_has_role(current_user, 'pg_read_all_stats', 'USAGE') AS sees_every_session, \
            o.database, \
            o.open_microseconds \
     FROM (SELECT 1) AS one \
     LEFT JOIN LATERAL ( \
         SELECT a.datname::text AS database, \
                (extract(epoch FROM greatest(clock_timestamp() - a.xact_start, interval '0')) \
                     * 1000000::numeric)::bigint AS open_microseconds \
         FROM pg_stat_activity a \
         WHERE a.backend_type = 'client backend' \
           AND a.xact_start IS NOT NULL \
           AND a.pid <> pg_backend_pid() \
         ORDER BY a.xact_start \
         LIMIT 1 \
     ) AS o ON true",
    &[],
);

/// The oldest open transaction of the server, beside the one of the check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OldestTransaction {
    /// No client of the server has a transaction open.
    NoneOpen,
    Open {
        /// The database of its session.
        database: String,
        open_for: Duration,
    },
    /// The role of the check is no member of `pg_read_all_stats`, so it does not see
    /// the transactions of other roles.
    NotVisible,
}

/// The fact that one row of [`OLDEST_OPEN_TRANSACTION`] gives. Pure.
fn oldest_transaction_of(
    sees_every_session: bool,
    oldest: Option<(String, Duration)>,
) -> OldestTransaction {
    match (sees_every_session, oldest) {
        (false, _) => OldestTransaction::NotVisible,
        (true, None) => OldestTransaction::NoneOpen,
        (true, Some((database, open_for))) => OldestTransaction::Open { database, open_for },
    }
}

/// Reads the oldest open transaction of the server.
///
/// Errors: [`BrokerError`] for a failed read or a row outside the statement.
pub(crate) async fn read_oldest_transaction(
    pool: &CorePool,
    log: StatementLog,
) -> Result<OldestTransaction, BrokerError> {
    let statement = &OLDEST_OPEN_TRANSACTION;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let rows = read_on(&mut conn, log, &statement.bind().finish(), deadline).await?;
    let row = one_row(rows, statement)?;
    let database: Option<String> = column(&row, statement, "database")?;
    let open_microseconds: Option<i64> = column(&row, statement, "open_microseconds")?;
    let oldest = database
        .zip(open_microseconds)
        .map(|(name, open)| (name, Duration::from_micros(open.unsigned_abs())));
    Ok(oldest_transaction_of(
        column(&row, statement, "sees_every_session")?,
        oldest,
    ))
}

/// The line that `check --live` prints for `oldest`, or for a read that failed with a
/// cause. Pure.
pub(crate) fn oldest_transaction_line(oldest: &Result<OldestTransaction, String>) -> String {
    let fact = match oldest {
        Ok(OldestTransaction::NoneOpen) => "no other transaction is open on the server".to_owned(),
        Ok(OldestTransaction::Open { database, open_for }) => format!(
            "the oldest open transaction of the server is open for {} s, in the database `{}`",
            open_for.as_secs(),
            database.escape_debug(),
        ),
        Ok(OldestTransaction::NotVisible) => "the oldest open transaction of the server is not \
             visible: the database role is no member of pg_read_all_stats"
            .to_owned(),
        Err(cause) => {
            format!(
                "the oldest open transaction of the server could not be read: {}",
                cause.replace('\n', " ")
            )
        }
    };
    format!("[TRANSACTION] {fact}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_store::broker::pools::session_core_pool_for_test_url;
    use perennial_core_store::test_support::TestDatabase;

    #[test]
    fn each_form_of_the_fact_has_its_line() {
        let open = OldestTransaction::Open {
            database: "shop".to_owned(),
            open_for: Duration::from_millis(312_900),
        };
        let lines = [
            Ok(open),
            Ok(OldestTransaction::NoneOpen),
            Ok(OldestTransaction::NotVisible),
            Err("the connection was lost".to_owned()),
        ]
        .map(|fact| oldest_transaction_line(&fact));
        assert_eq!(
            lines,
            [
                "[TRANSACTION] the oldest open transaction of the server is open for 312 s, in the \
                 database `shop`",
                "[TRANSACTION] no other transaction is open on the server",
                "[TRANSACTION] the oldest open transaction of the server is not visible: the \
                 database role is no member of pg_read_all_stats",
                "[TRANSACTION] the oldest open transaction of the server could not be read: the \
                 connection was lost",
            ]
        );
    }

    /// Other tests share the server, so no test can have a server with no open transaction:
    /// the form of an empty row is checked without one.
    #[test]
    fn a_row_with_no_transaction_is_none_open_only_for_a_role_that_sees_every_session() {
        assert_eq!(
            oldest_transaction_of(true, None),
            OldestTransaction::NoneOpen
        );
        assert_eq!(
            oldest_transaction_of(false, None),
            OldestTransaction::NotVisible
        );
    }

    /// The transaction of this test is open in a database of its own, not in the one of the
    /// reader. An older one of another test can be the answer, so the age is a lower bound.
    #[tokio::test]
    async fn a_transaction_in_another_database_of_the_server_is_seen() {
        let read_from = TestDatabase::create_empty().await;
        let other = TestDatabase::create_empty().await;
        let holder = other.connect().await;
        holder.batch_execute("BEGIN").await.expect("begin");
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        let pool = session_core_pool_for_test_url(read_from.url(), 1);

        let oldest = read_oldest_transaction(&pool, StatementLog::Off)
            .await
            .expect("read the oldest transaction");

        match oldest {
            OldestTransaction::Open { database, open_for } => {
                assert!(!database.is_empty());
                assert!(open_for >= Duration::from_secs(1), "{open_for:?}");
            }
            other_form @ (OldestTransaction::NoneOpen | OldestTransaction::NotVisible) => {
                panic!("a transaction is open: {other_form:?}")
            }
        }
        holder.batch_execute("ROLLBACK").await.expect("roll back");
        pool.close();
        drop(holder);
        other.drop().await;
        read_from.drop().await;
    }

    #[tokio::test]
    async fn a_role_with_no_right_to_the_statistics_does_not_see_the_transactions() {
        let database = TestDatabase::create_empty().await;
        let role = format!("{}_reader", database.name());
        let session = database.connect().await;
        session
            .batch_execute(&format!("CREATE ROLE \"{role}\"; SET ROLE \"{role}\""))
            .await
            .expect("become a role with no rights");

        let row = session
            .query_one(OLDEST_OPEN_TRANSACTION.sql(), &[])
            .await
            .expect("read as that role");

        let sees_every_session: bool = row.get("sees_every_session");
        session
            .batch_execute(&format!("RESET ROLE; DROP ROLE \"{role}\""))
            .await
            .expect("drop the role");
        assert_eq!(
            oldest_transaction_of(sees_every_session, None),
            OldestTransaction::NotVisible
        );
        drop(session);
        database.drop().await;
    }
}
