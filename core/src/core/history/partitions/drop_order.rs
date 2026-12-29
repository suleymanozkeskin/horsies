//! The order in which a statement takes the leaves of a run.
//!
//! The drop of an id range takes the leaves of the range in the order of
//! [`ALL_FACT_TABLES`], and holds each until its transaction ends. A read that takes two of
//! them in another order can hold the leaf that the drop waits for, while it waits for the
//! leaf that the drop holds: PostgreSQL then ends one of the two with `40P01`.
//!
//! The drop waits at the first leaf that somebody holds, and holds only the leaves before
//! it. So the deadlock needs a transaction that asks for a leaf before every leaf that it
//! holds. The rule is wider than that: one order for each statement is easier to keep and
//! to check than the question what the transaction holds.
//!
//! PostgreSQL locks the tables of a statement when it reads the text: those of the `WITH`
//! part first, then those of `FROM`, then those of the select list. So a statement whose
//! joins need another order names its leaves once more, in a `WITH` part that nothing uses
//! ([`leaves_in_drop_order`]). PostgreSQL leaves such a part out of the plan and never runs
//! it. PostgreSQL 16, 17 and 18 do this alike, for the simple and for the extended protocol;
//! a test of this file holds each version that it runs on to it. The test
//! `core/tests/leaf_lock_order.rs` reads every statement text for the order, and accepts a
//! statement that starts with this part.

use crate::core::history::names::ALL_FACT_TABLES;

/// The start of a text of [`leaves_in_drop_order`].
pub(crate) const LEAVES_IN_DROP_ORDER: &str = "WITH leaves_in_drop_order AS (";

/// The `WITH` part that names `leaves`, each with its fact table, in the order of the drop.
/// It stands at the start of a statement that has no `WITH` part of its own, and that runs
/// unnamed ([`crate::db::PooledConnection::query_unnamed`]): PostgreSQL reads the text of a
/// prepared statement once, and each later run takes the locks of the main part first.
/// [`crate::db::PooledConnection::query_leaf`] refuses such a text. Pure.
///
/// Panics (a defect of the caller): a table that is no fact table.
pub(crate) fn leaves_in_drop_order(leaves: &[(&'static str, &str)]) -> String {
    let mut placed: Vec<(usize, &str)> = leaves
        .iter()
        .map(|(table, leaf)| {
            let place = ALL_FACT_TABLES
                .iter()
                .position(|spec| spec.table_name == *table)
                .unwrap_or_else(|| {
                    panic!("{table} is no fact table, so no drop takes a leaf of it")
                });
            (place, *leaf)
        })
        .collect();
    placed.sort_unstable();
    let named: Vec<String> = placed
        .iter()
        .map(|(_place, leaf)| format!("perennial.{leaf}"))
        .collect();
    format!("{LEAVES_IN_DROP_ORDER}SELECT FROM {}) ", named.join(", "))
}

#[cfg(test)]
mod tests {
    use tokio_postgres::types::Type;

    use super::*;
    use crate::test_support::lock_waits::wait_for_a_lock_wait_on;
    use crate::test_support::TestDatabase;

    #[test]
    fn the_leaves_stand_in_the_order_of_the_drop_whatever_the_order_of_the_call() {
        assert_eq!(
            leaves_in_drop_order(&[
                ("perennial_workflow_run_published_values", "pv"),
                ("perennial_workflow_run_steps", "s"),
                ("perennial_workflow_runs", "r"),
                ("perennial_task_run_ends", "e"),
            ]),
            "WITH leaves_in_drop_order AS (SELECT FROM perennial.e, perennial.r, perennial.s, perennial.pv) "
        );
    }

    /// Gives what a read of two tables answers while another session holds the first and
    /// then asks for the second, as the drop of a range does.
    async fn read_beside_a_drop(database: &TestDatabase, sql: &str) -> Result<i64, String> {
        let dropper = database.connect().await;
        let reader = database.connect().await;
        let watcher = database.connect().await;
        dropper
            .batch_execute("BEGIN; LOCK TABLE first_leaf IN ACCESS EXCLUSIVE MODE")
            .await
            .expect("the drop holds the first leaf");
        let seven = 7_i32;
        // As `query_unnamed` sends it: the text goes with each run.
        let parameters: [(&(dyn tokio_postgres::types::ToSql + Sync), Type); 1] =
            [(&seven, Type::INT4)];
        let read = reader.query_typed(sql, &parameters);
        let goes_on = async {
            wait_for_a_lock_wait_on(&watcher, "first_leaf").await;
            dropper
                .batch_execute("LOCK TABLE second_leaf IN ACCESS EXCLUSIVE MODE; COMMIT")
                .await
        };
        let (read, went_on) = tokio::join!(read, goes_on);
        went_on.map_err(|error| format!("the drop: {error:?}"))?;
        read.map(|rows| rows[0].get(0))
            .map_err(|error| match error.code() {
                Some(code) => code.code().to_owned(),
                None => error.to_string(),
            })
    }

    /// PostgreSQL locks the tables of the unused `WITH` part first, and leaves the part out
    /// of the plan. On a version that does not, the statements that rely on it can deadlock.
    #[tokio::test]
    async fn an_unused_with_part_sets_the_order_of_the_locks_and_not_the_plan() {
        let database = TestDatabase::create_empty().await;
        let client = database.connect().await;
        client
            .batch_execute(
                "CREATE TABLE first_leaf (id int PRIMARY KEY); \
                 CREATE TABLE second_leaf (id int PRIMARY KEY); \
                 INSERT INTO first_leaf VALUES (7); INSERT INTO second_leaf VALUES (7)",
            )
            .await
            .expect("two tables");
        let read = "SELECT count(f.id) FROM second_leaf s LEFT JOIN first_leaf f ON f.id = s.id \
                    WHERE s.id = $1";
        let ordered =
            format!("WITH leaves_in_drop_order AS (SELECT FROM first_leaf, second_leaf) {read}");

        assert_eq!(
            read_beside_a_drop(&database, read).await,
            Err("40P01".to_owned())
        );
        assert_eq!(read_beside_a_drop(&database, &ordered).await, Ok(1));

        let mut plans = Vec::new();
        for sql in [read, &ordered] {
            let explained = format!("EXPLAIN (COSTS OFF) {}", sql.replace("$1", "7"));
            let rows = client.query(&explained, &[]).await.expect("explain");
            plans.push(rows.iter().map(|row| row.get(0)).collect::<Vec<String>>());
        }
        assert_eq!(plans[0], plans[1]);
        database.drop().await;
    }
}
