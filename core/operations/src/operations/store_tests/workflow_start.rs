//! The tests of `broker::workflow_start` that use the layer operations.

use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
use perennial_core_store::broker::workflow_start::tests::setup_workflow_fixture;
use perennial_core_store::history::commands::CoverageOptions;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowError,
};

/// A class that is kept for ever has no id range: it is open once each of its partitions exists. A start before
/// that is refused as not open, in the form of the engine and in the form of a caller's transaction, also when
/// only a table that a later write needs has no partition. The next coverage pass opens the class.
#[tokio::test]
async fn a_start_before_the_partitions_of_a_class_kept_for_ever_exist_is_refused_as_not_open() {
    use crate::operations::caller::test_adapter::TestCallerTransaction;
    use perennial_core_store::broker::caller_transaction::runner::CallerRun;
    use perennial_core_store::workflow_engine::start_statement::inline::{
        apply_start_inline_in_caller, InlineStartError,
    };
    use perennial_core_store::workflow_engine::start_statement::StartLineage;

    let fx = setup_workflow_fixture().await;
    let class = fx.forever_class_id;
    let not_open = |error: &StartWorkflowError| {
        matches!(
            error,
            StartWorkflowError::IdRangeNotOpen {
                item_index: 0,
                retention_class_id,
                range_id: None,
            } if *retention_class_id == class
        )
    };
    let item = WorkflowStartItem::new("wf.graph", Some(1), class, b"{}".to_vec());
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).unwrap();
    for table in ["perennial_workflow_run_events", "perennial_workflow_runs"] {
        fx.db
            .client()
            .batch_execute(&format!("DROP TABLE perennial.{table}_c{class}"))
            .await
            .expect("drop a partition of the class");

        let refused = start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            StartMode::Fresh,
        )
        .await;
        assert!(
            refused.as_ref().is_err_and(not_open),
            "the class has no partition of {table}: {refused:?}"
        );

        let mut caller = TestCallerTransaction::begin(fx.db.url()).await;
        let refused = apply_start_inline_in_caller(
            &mut CallerRun::new(&mut caller),
            &prepared,
            StartLineage::Caller,
        )
        .await
        .map(|_written| ());
        caller.rollback().await;
        assert!(
            matches!(&refused, Err(InlineStartError::Start(error)) if not_open(error)),
            "the class has no partition of {table}: {refused:?}"
        );
    }

    let _covered =
        ensure_partition_coverage(&fx.pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a coverage pass");
    let started = start_workflow(
        &fx.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await;
    assert!(started.is_ok(), "the class is open: {started:?}");
    fx.pool.close();
    fx.db.drop().await;
}
