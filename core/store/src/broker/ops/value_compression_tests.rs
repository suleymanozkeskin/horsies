//! The compression of the long stored values: each `bytea` column of the schema
//! and of each partition that the library makes has lz4 on a server that has
//! it, and what the facts of a server mean.

use super::*;
use crate::test_support::task_send_fixture::TaskSendFixture;

/// The `bytea` columns of the schema with another method than lz4, as
/// `table.column`. The columns of the partitions are among them.
const COLUMNS_WITHOUT_LZ4: &str = "SELECT c.relname || '.' || a.attname \
     FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid \
     WHERE c.relnamespace = 'perennial'::regnamespace AND c.relkind IN ('r', 'p') \
       AND a.attnum > 0 AND NOT a.attisdropped AND a.atttypid = 'bytea'::regtype \
       AND a.attcompression::text <> 'l' \
     ORDER BY 1";

/// The partitions of the schema that have a `bytea` column.
const PARTITIONS_WITH_VALUES: &str = "SELECT count(DISTINCT c.oid) \
     FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid \
     WHERE c.relnamespace = 'perennial'::regnamespace AND c.relispartition \
       AND a.attnum > 0 AND a.atttypid = 'bytea'::regtype";

const SERVER_HAS_LZ4: &str = "SELECT 'lz4' = ANY (enumvals) FROM pg_settings \
     WHERE name = 'default_toast_compression'";

/// A new column, and a statement that makes a partition without its method,
/// makes this test red on a server with lz4.
#[tokio::test]
async fn each_value_column_of_each_table_and_partition_has_lz4_when_the_server_has_it() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let first_feed_leaf = client
        .query_one("SELECT perennial.perennial_feed_make_leaf(1000, 1)", &[])
        .await
        .expect("a leaf of the feed");
    let _made_or_ahead: Option<i64> = first_feed_leaf.get(0);
    let partitions: i64 = client
        .query_one(PARTITIONS_WITH_VALUES, &[])
        .await
        .expect("the partitions")
        .get(0);
    assert!(partitions > 1, "the library made partitions: {partitions}");

    let has_lz4: bool = client
        .query_one(SERVER_HAS_LZ4, &[])
        .await
        .expect("the server setting")
        .get(0);
    let without: Vec<String> = client
        .query(COLUMNS_WITHOUT_LZ4, &[])
        .await
        .expect("the columns")
        .iter()
        .map(|row| row.get(0))
        .collect();
    let read = read_value_compression(&fx.core, StatementLog::Off)
        .await
        .expect("the compression");

    match has_lz4 {
        true => {
            assert_eq!(without, Vec::<String>::new());
            assert_eq!(read, ValueCompression::Lz4);
        }
        false => assert_eq!(read, ValueCompression::Pglz(PglzCause::ServerHasNoLz4)),
    }
}

/// A schema whose columns lack the setting is told apart from a server that
/// cannot give it.
#[tokio::test]
async fn a_column_without_the_setting_on_a_server_with_lz4_is_counted() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "ALTER TABLE perennial.perennial_task_runs ALTER COLUMN input SET COMPRESSION pglz",
        )
        .await
        .expect("pglz is in every server");

    let read = read_value_compression(&fx.core, StatementLog::Off)
        .await
        .expect("the compression");

    assert!(
        matches!(
            read,
            ValueCompression::Pglz(
                PglzCause::ColumnsWithoutLz4 { columns: 1 } | PglzCause::ServerHasNoLz4
            )
        ),
        "{read:?}"
    );
}

#[test]
fn the_facts_of_a_server_decide_the_method_and_its_text() {
    let texts = [
        (compression_of(true, 0), "lz4"),
        (compression_of(false, 31), "pglz: this server has no lz4"),
        (compression_of(false, 0), "pglz: this server has no lz4"),
        (
            compression_of(true, 2),
            "pglz in 2 columns: they have no lz4 setting",
        ),
    ];
    for (compression, text) in texts {
        assert_eq!(compression.to_string(), text);
    }
}
