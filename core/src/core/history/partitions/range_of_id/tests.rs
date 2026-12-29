//! The read of the range of an id: the right range, at the cost of one row however many
//! older ranges the class has; and the one admission rule.

use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::range_of_id;
use crate::test_support::{connect, migrated_pool};

/// The day of a range, as the first 48 bits of its bounds.
const DAY_MILLIS: i64 = 86_400_000;
const FIRST_DAY_MILLIS: i64 = 1_699_920_000_000;
const CLASS: i16 = 1;

const RANGE_OF_ONE_ID: &str = concat!(
    "SELECT p.range_id FROM (SELECT $1::smallint AS class_id, $2::uuid AS id) u LEFT JOIN ",
    range_of_id!("u.class_id", "u.id")
);

fn id_at(day: i64, millis: i64) -> Uuid {
    let at = u128::try_from(FIRST_DAY_MILLIS + day * DAY_MILLIS + millis).expect("a time");
    Uuid::from_u128(at << 80)
}

/// A class with the days `days` as ranges: range `d + 1` holds day `d`. The last one is open,
/// each older one is dropped.
async fn class_with_days(client: &Client, days: &[i64]) {
    client
        .execute(
            "INSERT INTO perennial.perennial_retention_classes \
                 (retention_class_id, family, kind, period_days, leaf_days) VALUES ($1, 1, 1, 14, 1)",
            &[&CLASS],
        )
        .await
        .expect("a class");
    let newest = days.iter().max().copied();
    let ranges: Vec<i32> = days
        .iter()
        .map(|day| i32::try_from(day + 1).expect("a range id"))
        .collect();
    let lower: Vec<Uuid> = days.iter().map(|day| id_at(*day, 0)).collect();
    let upper: Vec<Uuid> = days.iter().map(|day| id_at(day + 1, 0)).collect();
    let open: Vec<bool> = days.iter().map(|day| Some(*day) == newest).collect();
    client
        .execute(
            "INSERT INTO perennial.perennial_partition_ranges \
                 (range_id, lower_id, upper_id, retention_class_id, state, closed_at, dropped_at) \
             SELECT u.range_id, u.lower_id, u.upper_id, $5, CASE WHEN u.open THEN 1 ELSE 4 END, \
                    CASE WHEN u.open THEN NULL ELSE now() END, CASE WHEN u.open THEN NULL ELSE now() END \
             FROM unnest($1::integer[], $2::uuid[], $3::uuid[], $4::boolean[]) \
                  AS u(range_id, lower_id, upper_id, open)",
            &[&ranges, &lower, &upper, &open, &CLASS],
        )
        .await
        .expect("the ranges");
}

async fn range_of(client: &Client, id: Uuid) -> Option<i32> {
    client
        .query_one(RANGE_OF_ONE_ID, &[&CLASS, &id])
        .await
        .expect("read the range")
        .get(0)
}

/// The rows that the scans of the range table give, the rows that they filter out included.
fn range_rows_read(node: &serde_json::Value) -> i64 {
    let of = |name: &str| node[name].as_f64().unwrap_or(0.0);
    let own = match node["Relation Name"].as_str() {
        Some("perennial_partition_ranges") => {
            (of("Actual Rows") + of("Rows Removed by Filter")) * of("Actual Loops")
        }
        Some(_) | None => 0.0,
    };
    let below = node["Plans"]
        .as_array()
        .map_or(0, |plans| plans.iter().map(range_rows_read).sum());
    #[expect(clippy::cast_possible_truncation, reason = "a small count of rows")]
    let own = own as i64;
    own + below
}

async fn rows_read_for(client: &Client, id: Uuid) -> i64 {
    client
        .batch_execute(&format!(
            "SET plan_cache_mode = force_generic_plan; SET enable_seqscan = off; \
             DEALLOCATE ALL; PREPARE range_read (smallint, uuid) AS {RANGE_OF_ONE_ID}"
        ))
        .await
        .expect("prepare the read");
    let plan: serde_json::Value = client
        .query_one(
            &format!("EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE range_read ({CLASS}, '{id}')"),
            &[],
        )
        .await
        .expect("explain the read")
        .get(0);
    range_rows_read(&plan[0]["Plan"])
}

#[tokio::test]
async fn an_id_finds_the_range_that_holds_it_and_no_other() {
    let pool = migrated_pool().await;
    let client = connect(pool.url()).await;
    // day 3 has no range
    class_with_days(&client, &[1, 2, 4]).await;
    for (id, range, case) in [
        (id_at(0, 5), None, "before the first range"),
        (id_at(1, 0), Some(2), "the first id of a range"),
        (
            id_at(1, DAY_MILLIS - 1),
            Some(2),
            "the last millisecond of a range",
        ),
        (
            id_at(2, 0),
            Some(3),
            "the upper bound belongs to the next range",
        ),
        (id_at(3, 5), None, "a day without a range"),
        (id_at(4, 5), Some(5), "the newest range"),
        (id_at(5, 0), None, "after the last range"),
    ] {
        assert_eq!(range_of(&client, id).await, range, "{case}");
    }
}

#[tokio::test]
async fn the_read_of_a_range_takes_one_row_however_many_older_ranges_the_class_has() {
    let pool = migrated_pool().await;
    let client = connect(pool.url()).await;
    let days: Vec<i64> = (0..=1_000).collect();
    class_with_days(&client, &days).await;
    for day in [0, 500, 1_000] {
        assert_eq!(rows_read_for(&client, id_at(day, 5)).await, 1, "day {day}");
    }
}

#[tokio::test]
async fn both_admission_functions_admit_an_open_range_only() {
    let pool = migrated_pool().await;
    let client = connect(pool.url()).await;
    class_with_days(&client, &[1, 2]).await;
    for (range, admitted) in [
        (Some(3), true),
        (Some(2), false),
        (Some(99), false),
        (None, false),
    ] {
        let row = client
            .query_one(
                "SELECT perennial.perennial_id_range_admit_one($1), perennial.perennial_id_range_admit(ARRAY[$1])",
                &[&range],
            )
            .await
            .expect("admit");
        assert_eq!(row.get::<_, bool>(0), admitted, "{range:?}");
        let refused: Vec<Option<i32>> = if admitted { vec![] } else { vec![range] };
        assert_eq!(row.get::<_, Vec<Option<i32>>>(1), refused, "{range:?}");
    }
    let row = client
        .query_one(
            "SELECT perennial.perennial_id_range_admit(ARRAY[99, 3, 2, 99])",
            &[],
        )
        .await
        .expect("admit a list");
    assert_eq!(
        row.get::<_, Vec<i32>>(0),
        [2, 99],
        "each closed range once, in order"
    );
}

const ADMIT_ONE: &str = "SELECT perennial.perennial_id_range_admit_one(1)";
const ADMIT_LIST: &str = "SELECT perennial.perennial_id_range_admit(ARRAY[1]) = '{}'";

/// What `admission` answers in a transaction of `level` that waits for the lock of range 1
/// while a close of the range holds it, and commits.
async fn admitted_while_the_range_closes(
    url: &str,
    level: &str,
    admission: &str,
) -> Result<bool, String> {
    let closer = connect(url).await;
    closer
        .batch_execute(
            "UPDATE perennial.perennial_partition_ranges SET state = 1, closed_at = NULL, \
                 dropped_at = NULL WHERE range_id = 1",
        )
        .await
        .expect("open the range");
    closer
        .batch_execute(
            "BEGIN; SELECT pg_advisory_xact_lock(1213354825, 1); \
             UPDATE perennial.perennial_partition_ranges SET state = 2, closed_at = now() \
             WHERE range_id = 1",
        )
        .await
        .expect("close the range");
    let creator = connect(url).await;
    creator
        .batch_execute(&format!("BEGIN ISOLATION LEVEL {level}"))
        .await
        .expect("begin");
    let commit_when_it_waits = async {
        while !creator_waits_for_the_lock(&closer).await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        closer
            .batch_execute("COMMIT")
            .await
            .expect("commit the close");
    };
    let (answer, ()) = tokio::join!(creator.query_one(admission, &[]), commit_when_it_waits);
    match answer {
        Ok(row) => Ok(row.get(0)),
        Err(error) => Err(error
            .code()
            .map_or_else(|| error.to_string(), |code| code.code().to_owned())),
    }
}

async fn creator_waits_for_the_lock(client: &Client) -> bool {
    client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_locks l \
                 WHERE l.locktype = 'advisory' AND l.classid = 1213354825 AND l.objid = 1 \
                   AND NOT l.granted \
                   AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database()))",
            &[],
        )
        .await
        .expect("read the locks")
        .get(0)
}

#[tokio::test]
async fn a_close_during_the_admission_is_seen_or_fails_the_creator_at_each_isolation_level() {
    let pool = migrated_pool().await;
    let client = connect(pool.url()).await;
    class_with_days(&client, &[0]).await;
    let conflict = || Err("40001".to_owned());
    for admission in [ADMIT_ONE, ADMIT_LIST] {
        for (level, answer) in [
            ("READ COMMITTED", Ok(false)),
            ("REPEATABLE READ", conflict()),
            ("SERIALIZABLE", conflict()),
        ] {
            assert_eq!(
                admitted_while_the_range_closes(pool.url(), level, admission).await,
                answer,
                "{level}: {admission}"
            );
        }
    }
}

#[tokio::test]
async fn the_admission_locks_the_row_of_the_range_only_above_read_committed() {
    let pool = migrated_pool().await;
    let client = connect(pool.url()).await;
    class_with_days(&client, &[0]).await;
    for (level, locks_the_row) in [
        ("READ COMMITTED", false),
        ("REPEATABLE READ", true),
        ("SERIALIZABLE", true),
    ] {
        client
            .batch_execute(&format!("BEGIN ISOLATION LEVEL {level}"))
            .await
            .expect("begin");
        let admitted: bool = client
            .query_one(ADMIT_ONE, &[])
            .await
            .expect("admit")
            .get(0);
        // a row lock writes the id of its transaction into the row
        let locked: bool = client
            .query_one(
                "SELECT xmax::text = coalesce(pg_current_xact_id_if_assigned()::text, 'none') \
                 FROM perennial.perennial_partition_ranges WHERE range_id = 1",
                &[],
            )
            .await
            .expect("read the row")
            .get(0);
        client.batch_execute("ROLLBACK").await.expect("roll back");
        assert_eq!((admitted, locked), (true, locks_the_row), "{level}");
    }
}
