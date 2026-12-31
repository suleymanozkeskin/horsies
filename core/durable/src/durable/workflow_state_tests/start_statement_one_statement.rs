//! The tests of `workflow_engine::start_statement::one_statement` that use the layer durable.

use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use perennial_core_store::test_support::queue_plans::{
    plan_in_a_core_session, reads_index, whole_relation_reads,
};
use perennial_core_store::workflow_engine::start_statement::one_statement::START_ONE_RUN;

/// The plan of the statement for any values, under the settings of a kept session of
/// the core. It reads the workflow by its name, the version and the wake-up route by
/// their identities, and the id range by the index of the ranges. The one relation
/// that it reads as a whole is the one row of the cluster settings.
#[tokio::test]
async fn the_statement_reads_the_registry_and_the_id_range_by_their_indexes() {
    let h = GraphTestHarness::new(HarnessConfig::default()).await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;

    let plan = plan_in_a_core_session(&client, START_ONE_RUN.sql()).await;

    for index in [
        "perennial_workflows_name_key",
        "perennial_workflow_versions_identity",
        "perennial_claim_routes_wake_up_identity",
        "perennial_partition_ranges_identity",
    ] {
        assert!(reads_index(&plan, index), "{index}: {plan:#?}");
    }
    let whole = whole_relation_reads(&plan);
    assert!(
        whole
            .iter()
            .all(|line| line.contains("perennial_cluster_settings")),
        "{whole:#?}"
    );
    drop(client);
    h.teardown().await;
}
