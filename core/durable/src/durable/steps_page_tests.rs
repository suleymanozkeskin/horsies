//! Tests of the pages of the steps of a long durable run: the pages are the whole
//! list, and one page reads the rows of its own steps only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;
use uuid::Uuid;

use super::tests::DurableFixture;
use super::{DurableBodyResult, DurableRunOptions, DurableTurnOutcome};
use crate::durable_test_support::step_attempts::turn;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::{
    build_workflow_steps_by_run_sql, read_workflow_steps_in_range, StepRange, WorkflowStepRecord,
    WorkflowStepsReadOutcome,
};

/// The recorded values of the long run.
const LONG_RUN_STEPS: usize = 300;
/// The steps of one page.
const PAGE_STEPS: usize = 10;
/// The most rows that the nodes of the plan give for one step of a page: the step and
/// its outcome pass each node on their way up.
const PLAN_ROWS_FOR_ONE_STEP: f64 = 10.0;

/// Turns autovacuum off for the leaves of the steps and of their outcomes. Its
/// `ANALYZE` in the middle of a test would change the plan: a scan of a whole leaf is
/// cheaper once the planner knows how few pages the leaf has.
const KEEP_THE_LEAVES_UNANALYZED: &str = "DO $$ DECLARE leaf regclass; BEGIN \
     FOR leaf IN SELECT t.relid \
         FROM unnest(ARRAY['perennial.perennial_workflow_run_steps', \
                           'perennial.perennial_workflow_run_step_outcomes']) AS root(name), \
              pg_partition_tree(root.name::regclass) t \
         WHERE t.isleaf \
     LOOP EXECUTE format('ALTER TABLE %s SET (autovacuum_enabled = false)', leaf); \
     END LOOP; END $$";

/// A run that recorded [`LONG_RUN_STEPS`] values. No `ANALYZE` has seen its leaves.
async fn long_run(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    fx.db
        .client()
        .batch_execute(KEEP_THE_LEAVES_UNANALYZED)
        .await
        .expect("keep the leaves unanalyzed");
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let outcome = turn(fx, &options, |ctx| {
        Box::pin(async move {
            for _ in 0..LONG_RUN_STEPS {
                let _recorded = ctx.record(|| b"1".to_vec()).await?;
            }
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await
    .expect("the wake-up runs");
    assert!(
        matches!(outcome, DurableTurnOutcome::Completed { .. }),
        "{outcome:?}"
    );
    run
}

async fn steps_of(fx: &DurableFixture, run: Uuid, range: StepRange) -> Vec<WorkflowStepRecord> {
    let read = read_workflow_steps_in_range(&fx.pool, StatementLog::Off, run, None, range, None);
    match read.await.expect("the steps read") {
        WorkflowStepsReadOutcome::Found(steps) => steps,
        other @ (WorkflowStepsReadOutcome::GraphNotBuiltYet
        | WorkflowStepsReadOutcome::Absent(_)) => panic!("the run has steps: {other:?}"),
    }
}

/// The leaf of `table` that holds the rows of `run`.
async fn leaf_of(fx: &DurableFixture, table: &str, run: Uuid) -> String {
    let name: String = fx
        .db
        .client()
        .query_one(
            &format!(
                "SELECT c.relname::text FROM perennial.{table} t \
                 JOIN pg_class c ON c.oid = t.tableoid WHERE t.workflow_run_id = $1 LIMIT 1"
            ),
            &[&run],
        )
        .await
        .expect("the leaf of the run")
        .get(0);
    name
}

/// The rows that the node `node` of a plan gave or filtered, with those of the nodes
/// below it.
fn rows_of_plan(node: &Value) -> f64 {
    let number = |name: &str| node[name].as_f64().unwrap_or(0.0);
    let own = (number("Actual Rows") + number("Rows Removed by Filter")) * number("Actual Loops");
    let below = node["Plans"].as_array().map(Vec::as_slice).unwrap_or(&[]);
    own + below.iter().map(rows_of_plan).sum::<f64>()
}

#[tokio::test]
async fn the_pages_of_the_steps_are_the_whole_list_in_order() {
    let fx = DurableFixture::new().await;
    let run = long_run(&fx).await;
    let all = steps_of(&fx, run, StepRange::All).await;
    assert_eq!(all.len(), LONG_RUN_STEPS);
    let mut paged = Vec::new();
    loop {
        let range = StepRange::After {
            after: i64::try_from(paged.len()).expect("a position"),
            at_most: PAGE_STEPS,
        };
        let page = steps_of(&fx, run, range).await;
        assert!(page.len() <= PAGE_STEPS);
        if page.is_empty() {
            break;
        }
        paged.extend(page);
    }
    assert_eq!(paged, all);
}

/// A page in the middle of the run does not read the steps or the outcomes before it.
#[tokio::test]
async fn a_page_of_the_steps_reads_the_rows_of_its_own_steps() {
    let fx = DurableFixture::new().await;
    let run = long_run(&fx).await;
    let steps_leaf = leaf_of(&fx, "perennial_workflow_run_steps", run).await;
    let outcomes_leaf = leaf_of(&fx, "perennial_workflow_run_step_outcomes", run).await;
    let page = build_workflow_steps_by_run_sql(&steps_leaf, &outcomes_leaf)
        .replace("$1", &format!("'{run}'"))
        .replace("$2", &format!("{}::smallint", fx.wf_rc_id))
        .replace("$3", "250::bigint")
        .replace("$4", &format!("{PAGE_STEPS}::bigint"));
    let explained: Value = fx
        .db
        .client()
        .query_one(&format!("EXPLAIN (ANALYZE, FORMAT JSON) {page}"), &[])
        .await
        .expect("explain the page")
        .get(0);
    let rows = rows_of_plan(&explained[0]["Plan"]);
    let steps = u32::try_from(PAGE_STEPS).expect("a small page");
    assert!(
        rows <= PLAN_ROWS_FOR_ONE_STEP * f64::from(steps),
        "{rows} rows for a page of {steps} steps: {explained:#}"
    );
}
