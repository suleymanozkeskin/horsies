//! The tests of `broker::claims::tests::batch_plans` that use the layer durable.

use crate::durable_test_support::graph_harness::{GraphTestHarness, HarnessConfig};
use crate::durable_test_support::run_end::durable_spec;
use perennial_core_store::broker::claims::begin_update_steps_sql;
use perennial_core_store::test_support::queue_plans::{
    plan_in_a_core_session, whole_relation_reads,
};

/// The workflow runs that grow the leaf of the plan test of the begin of step
/// attempts.
const GROWN_RUNS: i64 = 50;

/// Checks that the plan of the begin update of step attempts on `leaf`, for any
/// values and under the settings of a kept session, reads the leaf and never
/// reads the whole of it.
async fn assert_the_begin_of_steps_reads_no_whole_leaf(
    client: &tokio_postgres::Client,
    leaf: &str,
    state: &str,
) {
    let plan = plan_in_a_core_session(client, &begin_update_steps_sql(leaf)).await;
    assert!(
        plan.iter().any(|line| line.contains(leaf)),
        "{state}: the plan does not name the leaf: {plan:#?}"
    );
    let whole: Vec<&str> = whole_relation_reads(&plan)
        .into_iter()
        .filter(|line| line.contains(leaf))
        .collect();
    assert!(
        whole.is_empty(),
        "{state}: the begin of step attempts reads a whole leaf {whole:?}: {plan:#?}"
    );
}

/// A connection holds the begin update of step attempts prepared for a leaf of
/// the workflow runs, and the server can keep the plan that it made for a new
/// leaf. The plan for any values reads no leaf as a whole: a leaf with one run
/// and no statistics, and the same leaf with more runs and statistics.
///
/// The name of the leaf is read from the row of the first run. A run that
/// starts after a change of the period goes to another leaf, and the leaf of
/// the first run is then smaller: the test holds for it too.
#[tokio::test]
async fn the_kept_plan_of_the_begin_of_step_attempts_reads_no_leaf_as_a_whole() {
    const PARENT: &str = "dur.begin_plan";
    let config = HarnessConfig::default().with_workflow(durable_spec(PARENT));
    let h = GraphTestHarness::new(config).await;
    let client = h.db.connect().await;
    let first = h.start_graph(PARENT, 1, b"{}").await;
    let leaf = h.run_leaf_of(first).await;
    let new = "a leaf with one run and no statistics";
    assert_the_begin_of_steps_reads_no_whole_leaf(&client, &leaf, new).await;

    for _run in 1..GROWN_RUNS {
        let _run_id = h.start_graph(PARENT, 1, b"{}").await;
    }
    client
        .batch_execute(&format!("ANALYZE perennial.{leaf}"))
        .await
        .expect("the statistics of the leaf");
    assert_the_begin_of_steps_reads_no_whole_leaf(&client, &leaf, "a grown leaf with statistics")
        .await;
    h.teardown().await;
}
