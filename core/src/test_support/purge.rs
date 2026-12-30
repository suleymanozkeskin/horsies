//! Helpers of the tests of `history::purge`.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use crate::history::names::TASK_FACT_TABLES;
use tokio_postgres::Client;
use uuid::Uuid;

/// The rows of the plain task runs `ids` over the six task fact tables.
pub(crate) async fn plain_rows_of(client: &Client, ids: &[Uuid]) -> i64 {
    let mut total = 0_i64;
    for spec in TASK_FACT_TABLES {
        let sql = format!(
            "SELECT count(*) FROM perennial.{} WHERE {} = ANY($1)",
            spec.table_name, spec.id_column
        );
        let count: i64 = client
            .query_one(&sql, &[&ids.to_vec()])
            .await
            .expect("count the rows of plain task runs")
            .get(0);
        total += count;
    }
    total
}
