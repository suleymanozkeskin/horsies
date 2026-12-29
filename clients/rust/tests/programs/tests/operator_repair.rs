//! operator_repair: the repair of a quarantined run on the test runtime, and the listing of an app that has no
//! quarantined run on a live worker.
//!
//! The run that the program repairs is made by a workflow of this test whose body fails until the "fix" is deployed.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use perennial::{
    Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError, Queue, RunStop,
    StartOutcome, TestRuntime, TestSettings, WaitAnswer, WorkflowContext,
};
use perennial_program_test_support::database::ScratchDatabase;
use standard_programs::operator_repair::domain::RepairAction;
use standard_programs::operator_repair::main::repair_quarantined_runs;
use standard_programs::quick_start::main::definitions as quick_start_definitions;

use common::{TestResult, start_program};

/// The longest wait of a test on the test runtime for the end of a run.
const WAIT: Duration = Duration::from_secs(5);

const REPAIR_QUEUE: Queue = Queue::new("repair_q", 1);

/// Whether the body of the workflow still has its defect.
static BODY_HAS_DEFECT: AtomicBool = AtomicBool::new(true);

struct FlakyWorkflow;

#[perennial::workflow]
impl DurableFunction for FlakyWorkflow {
    const NAME: &'static str = "flaky_repair_workflow";
    const VERSION: u16 = 1;
    type Input = u32;
    type Output = u32;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(3_600)).queue(REPAIR_QUEUE)
    }

    async fn run(_ctx: WorkflowContext, input: u32) -> Result<u32, RunStop<NoError>> {
        assert!(
            !BODY_HAS_DEFECT.load(Ordering::SeqCst),
            "the body of the workflow has a defect"
        );
        Ok(input + 1)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_quarantined_for_raised_code_is_unblocked_and_then_completes() -> TestResult {
    BODY_HAS_DEFECT.store(true, Ordering::SeqCst);
    let database = ScratchDatabase::create("repair_rt").await?;
    let definitions = Definitions::new().durable_function::<FlakyWorkflow>();
    TestRuntime::run(
        definitions,
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let run = match rt.app().start(FlakyWorkflow::call(41)).await {
                StartOutcome::Started(started) => started.run,
                other => return Err(format!("expected Started, got {other:?}").into()),
            };
            // The first pass raises, and the run is quarantined.
            rt.run_until_idle(100).await?;
            BODY_HAS_DEFECT.store(false, Ordering::SeqCst);
            let records = repair_quarantined_runs(rt.app(), FlakyWorkflow::NAME).await?;
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].run_id, run.id().to_string());
            assert!(
                matches!(records[0].action, RepairAction::Unblocked),
                "got {:?}",
                records[0].action
            );
            rt.run_until_idle(100).await?;
            let WaitAnswer::Completed(answer) = rt.app().wait(&run, WAIT).await? else {
                return Err("the run is still open after the repair".into());
            };
            assert_eq!(answer, 42);
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_app_with_no_quarantined_run_lists_nothing_to_repair_on_a_live_worker() -> TestResult {
    // The operator tool has no worker of its own: it reads the database of a running app.
    let live = start_program("quick_start", "repair_live", quick_start_definitions()).await?;
    let records = repair_quarantined_runs(&live.app, FlakyWorkflow::NAME).await?;
    assert!(records.is_empty(), "got {records:?}");
    live.stop().await?;
    Ok(())
}
