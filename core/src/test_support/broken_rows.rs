//! A stored row that breaks its contract, as a defect or a change by hand can
//! leave it: a test lifts the constraints that keep the row whole, and changes it.

use tokio_postgres::types::ToSql;
use tokio_postgres::Client;

use super::schema_rules::lift_rule;
use crate::broker::error::BrokerError;

/// Lifts `checks`, CHECKs or foreign keys of `perennial.<table>`, each where the
/// schema keeps it ([`lift_rule`]); a partitioned table lifts them from its
/// partitions too.
pub(crate) async fn lift_checks(client: &Client, table: &str, checks: &[&str]) {
    for check in checks {
        lift_rule(client, table, check).await;
    }
}

/// Runs the statement `change`, which must change one row.
pub(crate) async fn change_one_row(client: &Client, change: &str, values: &[&(dyn ToSql + Sync)]) {
    let changed = client
        .execute(change, values)
        .await
        .unwrap_or_else(|cause| panic!("{change}: {cause:?}"));
    assert_eq!(changed, 1, "{change}");
}

/// The text of the breach that a read refused a row with.
pub(crate) fn breach_text(refused: &BrokerError) -> String {
    let BrokerError::ReadContract(breach) = refused else {
        panic!("expected a broken contract, got {refused:?}");
    };
    breach.to_string()
}
